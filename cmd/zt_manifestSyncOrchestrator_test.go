//go:build smslidingwindow && linux

package cmd

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/require"
)

func runManifestWindow(t *testing.T, ctx context.Context, root, selected string, fromTo common.FromTo,
	check func(StoredObject) error, handler http.HandlerFunc) ([]common.CopyTransfer, int, *common.ManifestStats, error) {
	t.Helper()
	server := httptest.NewServer(handler)
	defer server.Close()
	isNFS := common.IsNFSCopy()
	common.SetNFSFlag(fromTo == common.EFromTo.LocalFileNFS())
	defer common.SetNFSFlag(isNFS)
	cca := &cookedSyncCmdArgs{
		source: common.ResourceString{Value: root}, fromTo: fromTo,
		destination:       common.ResourceString{Value: strings.Replace(server.URL, "127.0.0.1", "localhost", 1) + "/container/root"},
		deleteDestination: common.EDeleteDestination.False(),
	}
	opts := NewSyncOrchestratorOptions(100, false, time.Now().Add(time.Hour), true, 4)
	opts.fromTo = fromTo
	syncOptions := &SyncEnumeratorOptions{SyncOrchOptions: &opts, Manifest: &ManifestSyncOptions{
		Stats: &common.ManifestStats{Started: time.Now()},
		Enumerate: func(ctx context.Context, source, target *ManifestResolver, consume func(ManifestObjectPair) error) error {
			return source.ResolveWithDestination(ctx, ManifestEntry{selected, ManifestSubtree}, target, consume)
		},
	}}
	syncOptions.Manifest.EnableDirectorySync(check)
	traversal := InitResourceTraverserOptions{
		Credential:              &common.CredentialInfo{CredentialType: common.ECredentialType.Anonymous()},
		GetPropertiesInFrontend: true, IncludeDirectoryStubs: true, TrailingDotOption: common.ETrailingDotOption.Enable(),
	}
	plan := &common.CopyJobPartOrderRequest{SourceRoot: cca.source, DestinationRoot: cca.destination,
		FromTo: fromTo, Fpo: common.EFolderPropertiesOption.AllFoldersExceptRoot()}
	e, err := cca.newManifestSyncEnumerator(ctx, syncOptions, traversal, traversal, plan.Fpo, plan)
	require.NoError(t, err)
	finals := 0
	e.finalize = func() error { finals++; return nil }
	err = CustomSyncHandler(cca, e, ctx)
	require.Zero(t, syncOptions.Manifest.Stats.ActiveDirs.Load())
	return plan.Transfers.List, finals, syncOptions.Manifest.Stats, err
}

func TestManifestWindowPreservesLocalPropertiesOnMatch(t *testing.T) {
	mtime := time.Unix(1700000000, 123)
	for _, kind := range []common.EntityType{common.EEntityType.File(), common.EEntityType.Folder(), common.EEntityType.Hardlink(), common.EEntityType.Symlink()} {
		source := newStoredObject(nil, "A %2F", "selected/sub/A %2F", kind, mtime, 8192, noContentProps, noBlobProps, noMetadata, "")
		source.updateTimestamps(mtime.Add(time.Second), mtime.Add(2*time.Second))
		if kind == common.EEntityType.File() {
			source.md5 = []byte{1, 2, 3, 4}
		}
		index := newManifestWindowIndexer()
		require.NoError(t, index.store(source))
		var transfers []StoredObject
		comparator := newSyncDestinationComparator(index, func(obj StoredObject) error {
			transfers = append(transfers, obj)
			return nil
		}, func(StoredObject) error { return nil }, common.ESyncHashType.None(), false, true,
			common.EDeleteDestination.False(), nil, nil)
		target := StoredObject{relativePath: source.relativePath, entityType: kind}
		require.NoError(t, comparator.processIfNecessary(target))
		require.NoError(t, comparator.processIfNecessary(target))
		require.Equal(t, []StoredObject{source}, transfers, "a repeated target name must not schedule the source twice")
	}
}

func TestManifestWindowCanceledBeforeSourceBatch(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "file"), nil, 0600))
	ctx, cancel := context.WithCancel(context.Background())
	traverser, err := newLocalTraverser(root, ctx, InitResourceTraverserOptions{})
	require.NoError(t, err)
	traverser.manifest = &manifestTraversalState{kind: ManifestSubtree, window: true}
	cancel()
	err = traverser.Traverse(nil, func(StoredObject) error {
		t.Fatal("canceled window processed a child")
		return nil
	}, nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestManifestWindowDestinationParity(t *testing.T) {
	for _, fromTo := range []common.FromTo{common.EFromTo.LocalBlob(), common.EFromTo.LocalBlobFS(), common.EFromTo.LocalFileSMB(), common.EFromTo.LocalFileNFS()} {
		t.Run(fromTo.String(), func(t *testing.T) {
			root := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(root, "selected"), 0700))
			same, stored := "current.txt", "current.txt"
			if fromTo == common.EFromTo.LocalFileSMB() {
				same, stored = "Current?.txt", "current%3F.txt"
			}
			stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			for _, leaf := range []string{same, "new.txt"} {
				name := filepath.Join(root, "selected", leaf)
				require.NoError(t, os.WriteFile(name, []byte("data"), 0600))
				require.NoError(t, os.Chtimes(name, stamp, stamp))
			}
			var pages, fileHeads, heads atomic.Int32
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			orders, finals, stats, err := runManifestWindow(t, ctx, root, "selected/", fromTo, func(StoredObject) error { return nil },
				func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodHead {
						heads.Add(1)
					}
					q := r.URL.Query()
					if q.Get("comp") != "list" {
						if r.URL.Path == "/container/root/selected" {
							code := "BlobNotFound"
							if fromTo.To().IsFile() {
								code = "ResourceNotFound"
							}
							w.Header().Set("x-ms-error-code", code)
							w.WriteHeader(http.StatusNotFound)
							return
						}
						fileHeads.Add(1)
						if r.Method != "HEAD" || fromTo != common.EFromTo.LocalFileNFS() || r.URL.Path != "/container/root/selected/"+stored {
							t.Errorf("unexpected %s %s", r.Method, r.URL)
						}
						w.Header().Set("Content-Length", "4")
						w.Header().Set("x-ms-file-file-type", "Regular")
						w.Header().Set("x-ms-file-id", "7")
						w.Header().Set("x-ms-file-last-write-time", "2026-01-02T03:04:05.0000000Z")
						return
					}
					pages.Add(1)
					w.Header().Set("Content-Type", "application/xml")
					var entries, tag string
					if fromTo.To().IsFile() {
						if r.URL.Path != "/container/root/selected" {
							t.Errorf("unselected path: %s", r.URL.Path)
						}
						tag = "Entries"
						entries = fmt.Sprintf(`<File><Name>%s</Name><Properties><Content-Length>4</Content-Length><LastWriteTime>2026-01-02T03:04:05.0000000Z</LastWriteTime></Properties></File>`, stored)
					} else {
						if q.Get("prefix") != "root/selected/" || q.Get("delimiter") != "/" || !strings.Contains(q.Get("include"), "metadata") {
							t.Errorf("unexpected prefix or listing options: %s", r.URL)
						}
						tag = "Blobs"
						entries = fmt.Sprintf(`<Blob><Name>root/selected/%s</Name><Properties><Content-Length>4</Content-Length><BlobType>BlockBlob</BlobType></Properties><Metadata><modtime>%d</modtime></Metadata></Blob>`, stored, stamp.UnixNano())
					}
					marker := ""
					if q.Get("marker") == "" {
						entries, marker = "", "next"
					}
					fmt.Fprintf(w, `<EnumerationResults><%s>%s</%s><NextMarker>%s</NextMarker></EnumerationResults>`, tag, entries, tag, marker)
				})
			require.NoError(t, err)
			require.Equal(t, 1, finals)
			require.Equal(t, int32(2), pages.Load())
			require.EqualValues(t, pages.Load(), stats.Lists.Load())
			require.EqualValues(t, heads.Load(), stats.Heads.Load())
			require.EqualValues(t, 1, stats.Lookups.Load(), "one selected-root lookup, not one per file")
			require.EqualValues(t, 1, stats.RootsSubmitted.Load())
			require.EqualValues(t, 2, stats.SourceFiles.Load())
			require.EqualValues(t, 1, stats.Unchanged.Load())
			require.EqualValues(t, 1, stats.PlannedFiles.Load())
			require.Positive(t, stats.TargetListNS.Load())
			require.Positive(t, stats.ComparePlanNS.Load())
			if fromTo == common.EFromTo.LocalFileNFS() {
				require.Equal(t, int32(1), fileHeads.Load())
			} else {
				require.Zero(t, fileHeads.Load())
			}
			var paths []string
			for _, order := range orders {
				paths = append(paths, order.Source)
			}
			require.ElementsMatch(t, []string{"/selected", "/selected/new.txt"}, paths)
		})
	}
}

func TestManifestWindowFailureDoesNotScheduleUnmatchedChildren(t *testing.T) {
	for _, scenario := range []string{"denied", "partial", "partial-files", "cancel", "missing-literal", "wrong-kind"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			root, selected := t.TempDir(), "selected/"
			require.NoError(t, os.Mkdir(filepath.Join(root, "selected"), 0700))
			require.NoError(t, os.WriteFile(filepath.Join(root, "selected", "new"), nil, 0600))
			fromTo := common.EFromTo.LocalBlob()
			switch scenario {
			case "missing-literal":
				selected = "select*/"
			case "wrong-kind":
				selected = "selected/new/"
			case "partial-files":
				fromTo = common.EFromTo.LocalFileSMB()
			}
			orders, finals, _, err := runManifestWindow(t, ctx, root, selected, fromTo, func(StoredObject) error { return nil },
				func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Query().Get("comp") != "list" {
						if r.URL.Path != "/container/root/selected" || selected != "selected/" {
							t.Errorf("unexpected probe: %s", r.URL)
						}
						if fromTo.To().IsFile() {
							w.Header().Set("x-ms-error-code", "ResourceNotFound")
						} else {
							w.Header().Set("x-ms-error-code", "BlobNotFound")
						}
						w.WriteHeader(http.StatusNotFound)
						return
					}
					switch scenario {
					case "cancel":
						cancel()
					case "partial", "partial-files":
						if r.URL.Query().Get("marker") == "" {
							w.Header().Set("Content-Type", "application/xml")
							fmt.Fprint(w, "<EnumerationResults><Entries/><Blobs/><NextMarker>next</NextMarker></EnumerationResults>")
							return
						}
						if fromTo.To().IsFile() {
							w.Header().Set("x-ms-error-code", "ResourceNotFound")
						} else {
							w.Header().Set("x-ms-error-code", "BlobNotFound")
						}
						w.WriteHeader(http.StatusNotFound)
					default:
						w.Header().Set("x-ms-error-code", "AuthorizationPermissionMismatch")
						http.Error(w, "not a BlobNotFound error", http.StatusForbidden)
					}
				})
			require.Error(t, err)
			require.Zero(t, finals)
			if scenario == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, ctx.Err())
			}
			for _, order := range orders {
				require.Equal(t, "/selected", order.Source, "failed listing treated an unmatched child as absent")
			}
		})
	}
}

func TestManifestWindowSingleRowProcessesSiblingDirectoriesConcurrently(t *testing.T) {
	root := t.TempDir()
	for _, sub := range []string{"a", "b"} {
		dir := filepath.Join(root, "selected", sub)
		require.NoError(t, os.MkdirAll(dir, 0700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "file"), []byte("test"), 0600))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var arrivals atomic.Int32
	both := make(chan struct{})
	check := func(obj StoredObject) error {
		if obj.entityType != common.EEntityType.File() {
			return nil
		}
		if arrivals.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	orders, finals, _, err := runManifestWindow(t, ctx, root, "selected/", common.EFromTo.LocalBlob(), check,
		func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "HEAD" {
				w.Header().Set("x-ms-error-code", "BlobNotFound")
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, "<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>")
		})
	require.NoError(t, err)
	require.Equal(t, 1, finals)
	require.Len(t, orders, 5)
}
