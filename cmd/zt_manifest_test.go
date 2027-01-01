package cmd

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	blobservice "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	fileservice "github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/service"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/minio/minio-go"
	"github.com/stretchr/testify/require"
)

func TestManifestParallelStatCancellationDrainsCrawl(t *testing.T) {
	if root := os.Getenv("AZCOPY_MANIFEST_CANCEL_ROOT"); root != "" {
		EnumerationParallelism, EnumerationParallelStatFiles = 1, true
		for range 5 {
			ctx, cancel := context.WithCancel(context.Background())
			canceled := false
			require.ErrorIs(t, WalkWithSymlinks(ctx, root, func(name string, _ os.FileInfo, err error) error {
				if err == nil && name != root {
					require.False(t, canceled, "processing continued after cancellation")
					canceled = true
					cancel()
				}
				return nil
			}, WalkWithSymlinksOptions{Recursive: true, manifest: &manifestTraversalState{kind: ManifestSubtree}}), context.Canceled)
			require.True(t, canceled)
			cancel()
		}
		return
	}
	root := t.TempDir()
	for i := range 25000 {
		require.NoError(t, os.WriteFile(filepath.Join(root, fmt.Sprintf("file-%05d", i)), nil, 0600))
	}
	command := exec.Command(os.Args[0], "-test.run=^TestManifestParallelStatCancellationDrainsCrawl$", "-test.timeout=45s")
	command.Env = append(os.Environ(), "AZCOPY_MANIFEST_CANCEL_ROOT="+root)
	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

func TestManifestLocalExactAndSubtree(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "sub", "nested"), 0700))
	for _, name := range []string{"one.txt", "sub/two.txt", "sub/nested/three.txt", "outside.txt"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, filepath.FromSlash(name)), []byte("data"), 0600))
	}
	resolver, err := NewManifestResolver(context.Background(), common.ResourceString{Value: root}, common.ELocation.Local(), InitResourceTraverserOptions{})
	require.NoError(t, err)
	var paths []string
	emit := func(object StoredObject) error {
		paths = append(paths, object.relativePath)
		return nil
	}
	for i := 0; i < 2; i++ {
		require.NoError(t, resolver.Resolve(context.Background(), ManifestEntry{"one.txt", ManifestExact}, emit))
	}
	require.Equal(t, []string{"one.txt", "one.txt"}, paths, "repeated entries must not be deduplicated")
	paths = nil
	require.NoError(t, resolver.Resolve(context.Background(), ManifestEntry{"sub/", ManifestSubtree}, emit))
	slices.Sort(paths)
	require.Equal(t, []string{"sub", "sub/nested", "sub/nested/three.txt", "sub/two.txt"}, paths)
	require.ErrorIs(t, resolver.Resolve(context.Background(), ManifestEntry{"sub", ManifestExact}, emit), ErrManifestEntryType)
	require.ErrorIs(t, resolver.Resolve(context.Background(), ManifestEntry{"one.txt/", ManifestSubtree}, emit), ErrManifestEntryType)
	require.Error(t, resolver.Resolve(context.Background(), ManifestEntry{"missing", ManifestExact}, emit))
	for _, entry := range []ManifestEntry{{"../outside", ManifestExact}, {"/outside", ManifestExact}, {"sub/", ManifestExact}, {"sub", ManifestSubtree}} {
		require.Error(t, resolver.Resolve(context.Background(), entry, emit))
	}
}

func TestManifestLocalLiteralWildcardAndCancellation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("literal wildcard filenames require a Unix filesystem")
	}
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "literal*.txt"), []byte("data"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "literal-other.txt"), []byte("data"), 0600))
	resolver, err := NewManifestResolver(context.Background(), common.ResourceString{Value: root}, common.ELocation.Local(), InitResourceTraverserOptions{})
	require.NoError(t, err)
	var paths []string
	require.NoError(t, resolver.Resolve(context.Background(), ManifestEntry{"literal*.txt", ManifestExact}, func(object StoredObject) error {
		paths = append(paths, object.relativePath)
		return nil
	}))
	require.Equal(t, []string{"literal*.txt"}, paths)
	consumerErr := errors.New("plan write failed")
	require.ErrorIs(t, resolver.Resolve(context.Background(), ManifestEntry{"literal*.txt", ManifestExact},
		func(StoredObject) error { return consumerErr }), consumerErr)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, resolver.Resolve(ctx, ManifestEntry{"literal*.txt", ManifestExact},
		func(StoredObject) error { t.Fatal("consumer called after cancellation"); return nil }), context.Canceled)
}

func TestManifestLocalComparisonHash(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "one.txt"), []byte("data"), 0600))
	resolver, err := NewManifestResolver(context.Background(), common.ResourceString{Value: root}, common.ELocation.Local(),
		InitResourceTraverserOptions{SyncHashType: common.ESyncHashType.MD5(), GetPropertiesInFrontend: true})
	require.NoError(t, err)
	expected := md5.Sum([]byte("data"))
	require.NoError(t, resolver.Resolve(context.Background(), ManifestEntry{"one.txt", ManifestExact}, func(object StoredObject) error {
		require.Equal(t, expected[:], object.md5)
		require.Equal(t, "one.txt", object.relativePath)
		if runtime.GOOS == "linux" && UseSyncOrchestrator {
			require.False(t, object.lastWriteTime.IsZero())
			require.False(t, object.changeTime.IsZero())
		}
		return nil
	}))
}

func manifestBlobResolver(t *testing.T, handler http.Handler) *ManifestResolver {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	// IP endpoints use the SDK's emulator-style /account/container addressing.
	endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	client, err := blobservice.NewClientWithNoCredential(endpoint, &blobservice.ClientOptions{
		ClientOptions: azcore.ClientOptions{Retry: policy.RetryOptions{MaxRetries: -1}},
	})
	require.NoError(t, err)
	root := common.ResourceString{Value: endpoint + "/container/root"}
	return &ManifestResolver{
		root: root, location: common.ELocation.Blob(),
		template: newBlobTraverser(root.Value, client, context.Background(), InitResourceTraverserOptions{Recursive: true}),
	}
}

func TestManifestBlobExactDoesNotListAfterLookupFailure(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusForbidden, http.StatusInternalServerError} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var requests []string
			resolver := manifestBlobResolver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests = append(requests, r.Method+" "+r.URL.Path)
				w.Header().Set("x-ms-error-code", map[int]string{404: "BlobNotFound", 403: "AuthorizationPermissionMismatch", 500: "InternalError"}[status])
				w.WriteHeader(status)
			}))
			require.Error(t, resolver.Resolve(context.Background(), ManifestEntry{"missing", ManifestExact}, func(StoredObject) error {
				t.Fatal("an exact miss must not emit descendants")
				return nil
			}))
			require.Equal(t, []string{"HEAD /container/root/missing"}, requests)
		})
	}
}

func TestManifestBlobSubtreeIsLiteralAndKeepsJobRelativePaths(t *testing.T) {
	var prefixes []string
	resolver := manifestBlobResolver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
			return
		}

		if r.Method != http.MethodGet || r.URL.Query().Get("comp") != "list" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		prefixes = append(prefixes, r.URL.Query().Get("prefix"))
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<EnumerationResults><Blobs><Blob><Name>root/sub/file.txt</Name><Properties><Last-Modified>Wed, 21 Oct 2015 07:28:00 GMT</Last-Modified><Etag>etag</Etag><Content-Length>4</Content-Length><BlobType>BlockBlob</BlobType></Properties></Blob></Blobs><NextMarker/></EnumerationResults>`)
	}))
	var got []string
	require.NoError(t, resolver.Resolve(context.Background(), ManifestEntry{"sub/", ManifestSubtree}, func(object StoredObject) error {
		got = append(got, object.relativePath)
		return nil
	}))
	require.Equal(t, []string{"root/sub/"}, prefixes)
	require.Equal(t, []string{"sub/file.txt"}, got)
}

func TestManifestFilesSnapshotAndExactLookup(t *testing.T) {
	const snapshot = "2026-10-27T09:30:47.0000000Z"
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		if r.URL.Query().Get("sharesnapshot") != snapshot || r.Method != http.MethodHead {
			t.Errorf("wrong snapshot or request type: %s %s", r.Method, r.URL)
		}
		w.Header().Set("x-ms-error-code", "ResourceNotFound")
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	client, err := fileservice.NewClientWithNoCredential(endpoint, &fileservice.ClientOptions{
		ClientOptions: azcore.ClientOptions{Retry: policy.RetryOptions{MaxRetries: -1}},
	})
	require.NoError(t, err)
	root := common.ResourceString{Value: endpoint + "/share/root", ExtraQuery: "sharesnapshot=" + snapshot}
	full, err := root.String()
	require.NoError(t, err)
	resolver := &ManifestResolver{root: root, location: common.ELocation.File(),
		template: newFileTraverser(full, client, context.Background(), InitResourceTraverserOptions{})}
	require.Error(t, resolver.Resolve(context.Background(), ManifestEntry{"name%2F#?.txt", ManifestExact}, func(StoredObject) error {
		t.Fatal("missing file emitted")
		return nil
	}))
	require.Equal(t, []string{"/share/root/name%2F#?.txt"}, paths)
}

func TestManifestPathsPreserveLiteralNamesAndDestinationMapping(t *testing.T) {
	root := common.ResourceString{Value: "https://account.file.core.windows.net/share/root%20%23%25", ExtraQuery: "sharesnapshot=snapshot"}
	source, err := manifestChildResource(root, common.ELocation.File(), "sub/name%2F#?.txt")
	require.NoError(t, err)
	u, err := source.FullURL()
	require.NoError(t, err)
	require.Equal(t, "/share/root #%/sub/name%2F#?.txt", u.Path)
	require.Empty(t, u.Fragment)
	require.Equal(t, "snapshot", u.Query().Get("sharesnapshot"))

	destination, err := manifestDestinationResource(root, common.EFromTo.LocalFile(), "sub/what?.txt")
	require.NoError(t, err)
	u, err = destination.FullURL()
	require.NoError(t, err)
	require.Equal(t, "/share/root #%/sub/what%3F.txt", u.Path, "lookup must match the transfer engine's target name")
}

func TestManifestDestinationLookupDoesNotHideAuthorizationFailure(t *testing.T) {
	for _, code := range []string{"BlobNotFound", "AuthorizationPermissionMismatch", "ContainerNotFound"} {
		t.Run(code, func(t *testing.T) {
			resolver := manifestBlobResolver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("x-ms-error-code", code)
				status := http.StatusNotFound
				if code == "AuthorizationPermissionMismatch" {
					status = http.StatusForbidden
				}

				w.WriteHeader(status)
			}))
			object, err := resolver.LookupDestination(context.Background(), "one.txt", common.EFromTo.BlobBlob())
			require.Nil(t, object)
			if code == "BlobNotFound" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestManifestComparisonReusesMetadataAndPropagatesSchedulerFailure(t *testing.T) {
	saved := UseSyncOrchestrator
	UseSyncOrchestrator = true
	t.Cleanup(func() { UseSyncOrchestrator = saved })
	now := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	source := newStoredObject(nil, "one.txt", "sub/one.txt", common.EEntityType.File(), now, 4, noContentProps, noBlobProps, nil, "")
	source.updateTimestamps(now.Add(-time.Hour), now)
	destination := source
	destination.changeTime = now.Add(-time.Hour)
	options := NewSyncOrchestratorOptions(100, true, now.Add(-time.Minute), false, 1)
	compare := ManifestComparisonOptions{
		FromTo: common.EFromTo.LocalFile(), DeleteDestination: common.EDeleteDestination.False(), SyncOrchOptions: &options,
	}
	var scheduled StoredObject
	require.NoError(t, CompareManifestObjects(ManifestObjectPair{source, &destination}, compare, func(object StoredObject) error {
		scheduled = object
		return nil
	}))
	require.Equal(t, common.EEntityType.FileProperties(), scheduled.entityType)
	require.Zero(t, scheduled.size)

	schedulerErr := errors.New("failed to persist plan")
	require.ErrorIs(t, CompareManifestObjects(ManifestObjectPair{source, &destination}, compare,
		func(StoredObject) error { return schedulerErr }), schedulerErr)
	compare.DeleteDestination = common.EDeleteDestination.True()
	require.ErrorIs(t, CompareManifestObjects(ManifestObjectPair{source, &destination}, compare,
		func(StoredObject) error { t.Fatal("Mirror must not schedule"); return nil }), ErrManifestMirror)
}

func TestManifestComparisonKeepsRepeatedEntriesAndUnchangedObjects(t *testing.T) {
	now := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	source := newStoredObject(nil, "one", "one", common.EEntityType.File(), now, 4, noContentProps, noBlobProps, nil, "")
	destination := source
	transfers, skipped := 0, 0
	options := ManifestComparisonOptions{FromTo: common.EFromTo.BlobBlob(), DeleteDestination: common.EDeleteDestination.False(),
		IncrementNotTransferred: func(common.EntityType) { skipped++ }}
	schedule := func(StoredObject) error { transfers++; return nil }
	require.NoError(t, CompareManifestObjects(ManifestObjectPair{source, &destination}, options, schedule))
	require.Equal(t, 0, transfers)
	require.Equal(t, 1, skipped)
	for i := 0; i < 2; i++ {
		require.NoError(t, CompareManifestObjects(ManifestObjectPair{Source: source}, options, schedule))
	}
	require.Equal(t, 2, transfers)
	destination.relativePath = "unselected"
	require.Error(t, CompareManifestObjects(ManifestObjectPair{source, &destination}, options, schedule))
}

func TestManifestErrorsPreventFinalization(t *testing.T) {
	sourceErr := errors.New("required entry failed")
	finalized := false
	e := &syncEnumerator{
		manifestEnumerate: func(context.Context) error { return sourceErr },
		finalize:          func() error { finalized = true; return nil },
	}

	require.ErrorIs(t, e.Enumerate(), sourceErr)
	require.False(t, finalized)
	traverser, err := NewManifestTraverser(context.Background(), func(ctx context.Context, emit func(StoredObject) error) error {
		_ = emit(StoredObject{relativePath: "one"})
		return nil
	})
	require.NoError(t, err)
	require.ErrorIs(t, traverser.Traverse(nil, func(StoredObject) error { return sourceErr }, nil), sourceErr)
}

func TestManifestConcurrentResolverReusesIsolatedChildState(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "one"), []byte("data"), 0600))
	resolver, err := NewManifestResolver(context.Background(), common.ResourceString{Value: root}, common.ELocation.Local(), InitResourceTraverserOptions{})
	require.NoError(t, err)
	var wg sync.WaitGroup
	failures := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			failures <- resolver.Resolve(context.Background(), ManifestEntry{"one", ManifestExact}, func(object StoredObject) error {
				if object.relativePath != "one" {
					return fmt.Errorf("wrong path %q", object.relativePath)
				}
				return nil
			})
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
}

func TestManifestS3ChildKeepsProviderAndLiteralKey(t *testing.T) {
	raw, err := url.Parse("https://bucket.s3.us-east-1.amazonaws.com/root")
	require.NoError(t, err)
	parts, err := common.NewS3URLParts(*raw)
	require.NoError(t, err)
	template := &s3Traverser{rawURL: raw, s3URLParts: s3URLPartsExtension{parts}}
	resolver := &ManifestResolver{root: common.ResourceString{Value: raw.String()}, location: common.ELocation.S3(), template: template}
	entry := ManifestEntry{"a%2F#?.txt", ManifestExact}
	child, err := manifestChildResource(resolver.root, resolver.location, entry.Path)
	require.NoError(t, err)
	traverser, err := resolver.childTraverser(context.Background(), child, &manifestTraversalState{path: entry.Path, kind: entry.Kind})
	require.NoError(t, err)
	got := traverser.(*s3Traverser)
	require.Equal(t, "root/"+entry.Path, got.s3URLParts.ObjectKey)
	require.Equal(t, template.s3URLParts.BucketName, got.s3URLParts.BucketName)
	require.Equal(t, "root", template.s3URLParts.ObjectKey)
	require.False(t, strings.HasSuffix(got.s3URLParts.ObjectKey, "/"))
}

func TestManifestS3ExactFailureDoesNotListPrefix(t *testing.T) {
	var methods []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		methods = append(methods, r.Method)
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)
	client, err := minio.NewWithRegion(endpoint.Host, "test-access", "test-secret", false, "us-east-1")
	require.NoError(t, err)
	raw, err := url.Parse("https://bucket.s3.us-east-1.amazonaws.com/root")
	require.NoError(t, err)
	parts, err := common.NewS3URLParts(*raw)
	require.NoError(t, err)
	resolver := &ManifestResolver{
		root: common.ResourceString{Value: raw.String()}, location: common.ELocation.S3(),
		template: &s3Traverser{rawURL: raw, s3URLParts: s3URLPartsExtension{parts}, s3Client: client},
	}
	require.Error(t, resolver.Resolve(context.Background(), ManifestEntry{"missing", ManifestExact},
		func(StoredObject) error { t.Fatal("missing object emitted"); return nil }))
	require.Equal(t, []string{http.MethodHead}, methods)
}

func TestManifestBlobEmptyDirectoryVersusMissingPrefix(t *testing.T) {
	for _, exists := range []bool{false, true} {
		t.Run(fmt.Sprint(exists), func(t *testing.T) {
			resolver := manifestBlobResolver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodHead {
					if !exists {
						w.Header().Set("x-ms-error-code", "BlobNotFound")
						w.WriteHeader(http.StatusNotFound)
						return
					}
					w.Header().Set("Content-Length", "0")
					w.Header().Set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
					w.Header().Set("x-ms-blob-type", "BlockBlob")
					w.Header().Set("x-ms-meta-hdi_isfolder", "true")
					return
				}
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprint(w, `<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>`)
			}))
			err := resolver.Resolve(context.Background(), ManifestEntry{"empty/", ManifestSubtree},
				func(StoredObject) error { return nil })
			if exists {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrManifestEntryNotFound)
			}
		})
	}
}

func TestManifestDestinationBlobLookupKeepsLiteralDescendantNames(t *testing.T) {
	for _, name := range []string{"sub/a//b", "sub/file/", "sub/name%2F#?.txt"} {
		t.Run(name, func(t *testing.T) {
			var paths []string
			resolver := manifestBlobResolver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				paths = append(paths, r.URL.Path)
				w.Header().Set("x-ms-error-code", "BlobNotFound")
				w.WriteHeader(http.StatusNotFound)
			}))
			object, err := resolver.LookupDestination(context.Background(), name, common.EFromTo.BlobBlob())
			require.NoError(t, err)
			require.Nil(t, object)
			require.Equal(t, []string{"/container/root/" + name}, paths, "lookup must not normalize or retry a different name")
		})
	}
}

func TestManifestSyncAdmissionPrecedesResourceAccess(t *testing.T) {
	options := NewSyncDefaultEnumeratorOptions()
	options.Manifest = &ManifestSyncOptions{Enumerate: func(context.Context, *ManifestResolver, *ManifestResolver, func(ManifestObjectPair) error) error {
		t.Fatal("invalid manifest sync must not enumerate")
		return nil
	}}
	cca := &cookedSyncCmdArgs{deleteDestination: common.EDeleteDestination.True()}
	_, err := cca.InitEnumerator(context.Background(), options)
	require.ErrorIs(t, err, ErrManifestMirror)
	cca.deleteDestination = common.EDeleteDestination.False()
	cca.excludePatterns = []string{"*.tmp"}
	_, err = cca.InitEnumerator(context.Background(), options)
	require.ErrorContains(t, err, "cannot be combined")
	cca.excludePatterns = nil
	options.Selection, err = NewSelectionFilter(func(string) bool { return true })
	require.NoError(t, err)
	_, err = cca.InitEnumerator(context.Background(), options)
	require.ErrorContains(t, err, "cannot be combined")
}

func TestManifestSkippedEntitiesDoNotBecomeRequiredFailures(t *testing.T) {
	state := &manifestTraversalState{kind: ManifestSubtree}
	events := make(chan TraverserErrorItemInfo, 2)
	options := WalkWithSymlinksOptions{manifest: state, ErrorChannel: events}
	options.reportError(ErrorFileInfo{ErrorMsg: GetUnsupportedFileErrorMessage(common.EEntityType.Other(), nil)})
	require.NoError(t, state.failure())
	require.Len(t, events, 1)
	failure := errors.New("permission denied")
	options.reportError(ErrorFileInfo{ErrorMsg: failure})
	require.ErrorIs(t, state.failure(), failure)
	require.Len(t, events, 1, "required failure is retained, not double-accounted through the lossy channel")
}
