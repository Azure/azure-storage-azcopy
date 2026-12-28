package cmd

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/jobsAdmin"
	"github.com/stretchr/testify/require"
)

func selectionRegressionLogger(t *testing.T) {
	t.Helper()
	oldLog, oldLCM := azcopyScanningLogger, glcm
	azcopyScanningLogger = common.NewJobLogger(common.JobID{}, common.LogError, t.TempDir(), "-selection")
	azcopyScanningLogger.OpenLog()
	glcm = &mockedLifecycleManager{dryrunLog: make(chan string, 64)}
	t.Cleanup(func() {
		azcopyScanningLogger.CloseLog()
		azcopyScanningLogger, glcm = oldLog, oldLCM
	})
}

func TestSelectionParallelStatCancellation(t *testing.T) {
	if root := os.Getenv("AZCOPY_SELECTION_CANCEL_ROOT"); root != "" {
		selectionRegressionLogger(t)
		EnumerationParallelism, EnumerationParallelStatFiles = 1, true
		for _, mode := range []string{"rules", "time"} {
			ctx, cancel := context.WithCancel(context.Background())
			opts := InitResourceTraverserOptions{Recursive: true}
			if mode == "time" {
				timeFilter, err := ParseLastModifiedTimeFilter("2020-01-01T00:00:00Z", "")
				require.NoError(t, err)
				opts.SourceSelection = NewSourceSelection(timeFilter, root)
			}
			filter, err := NewSelectionFilter(func(string) bool { return true })
			require.NoError(t, err)
			traverser, err := InitResourceTraverser(common.ResourceString{Value: root}, common.ELocation.Local(), ctx, opts)
			require.NoError(t, err)
			source, err := NewSelectionSource(root, func(StoredObject) error { return nil })
			require.NoError(t, err)
			count := 0
			err = traverser.Traverse(nil, source.WrapCopyProcessor(ctx, func(object StoredObject) error {
				if object.entityType == common.EEntityType.File() {
					count++
					cancel()
				}
				return nil
			}), ScopeSelectionFilters([]ObjectFilter{filter}, "", true))
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, 1, count)
			cancel()
		}
		return
	}
	root := t.TempDir()
	for i := range 25000 {
		require.NoError(t, os.WriteFile(filepath.Join(root, fmt.Sprintf("file-%05d", i)), nil, 0600))
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSelectionParallelStatCancellation$", "-test.timeout=45s")
	command.Env = append(os.Environ(), "AZCOPY_SELECTION_CANCEL_ROOT="+root)
	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

func TestSelectionUnfilteredRemoteQuery(t *testing.T) {
	selectionRegressionLogger(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-ms-error-code", "BlobNotFound")
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	for _, extra := range []string{"", "snapshot=2026-01-01T00:00:00Z"} {
		cca := &cookedSyncCmdArgs{
			source: common.ResourceString{Value: strings.Replace(server.URL, "127.0.0.1", "localhost", 1) + "/container",
				SAS: "sig=fixture", ExtraQuery: extra},
			destination: common.ResourceString{Value: t.TempDir()}, fromTo: common.EFromTo.BlobLocal(), recursive: true,
		}
		enumerator, err := cca.InitEnumerator(context.Background(), NewSyncDefaultEnumeratorOptions())
		require.NoError(t, err)
		require.NotNil(t, enumerator)
		require.Nil(t, cca.sourceSelection)
		require.Equal(t, "sig=fixture", cca.source.SAS)
		require.Equal(t, extra, cca.source.ExtraQuery)
	}
}

func TestSelectionHNSDefaultAccountsForRejectedFiles(t *testing.T) {
	if UseSyncOrchestrator {
		t.Skip("default enumerator regression")
	}
	selectionRegressionLogger(t)
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "unrelated-empty"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "excluded.txt"), []byte("data"), 0600))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Get("comp") == "list" {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, "<EnumerationResults><Blobs/><NextMarker/></EnumerationResults>")
		} else {
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	filter, err := NewSelectionFilter(func(string) bool { return false })
	require.NoError(t, err)
	cca := &cookedSyncCmdArgs{
		source: common.ResourceString{Value: root},
		destination: common.ResourceString{
			Value: strings.Replace(server.URL, "127.0.0.1", "localhost", 1) + "/container", SAS: "sig=fixture"},
		fromTo: common.EFromTo.LocalBlobFS(), recursive: true, includeDirectoryStubs: true,
		deleteDestination: common.EDeleteDestination.False(),
	}
	options := NewSyncDefaultEnumeratorOptions()
	options.Selection = filter
	oldDispatch := jobsAdmin.ExecuteNewCopyJobPartOrder
	var transfers []common.CopyTransfer
	jobsAdmin.ExecuteNewCopyJobPartOrder = func(order common.CopyJobPartOrderRequest) common.CopyJobPartOrderResponse {
		transfers = append(transfers, order.Transfers.List...)
		return common.CopyJobPartOrderResponse{JobStarted: true}
	}
	defer func() { jobsAdmin.ExecuteNewCopyJobPartOrder = oldDispatch }()
	enumerator, err := cca.InitEnumerator(context.Background(), options)
	require.NoError(t, err)
	require.NotNil(t, enumerator.selection)
	require.NoError(t, enumerator.Enumerate())
	require.Empty(t, transfers)
	selected, excluded := filter.Counts()
	require.Zero(t, selected)
	require.EqualValues(t, 1, excluded)
}

func TestManifestNestedBlobDirectoryStub(t *testing.T) {
	selectionRegressionLogger(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("x-ms-error-code", "BlobNotFound")
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<EnumerationResults><Blobs><Blob><Name>root/reports/empty/</Name><Properties><Content-Length>0</Content-Length><Last-Modified>Wed, 21 Oct 2015 07:28:00 GMT</Last-Modified><BlobType>BlockBlob</BlobType></Properties><Metadata><hdi_isfolder>true</hdi_isfolder></Metadata></Blob></Blobs><NextMarker/></EnumerationResults>`)
	}))
	defer server.Close()
	endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	client, err := service.NewClientWithNoCredential(endpoint, nil)
	require.NoError(t, err)
	resource := common.ResourceString{Value: endpoint + "/container/root"}
	options := InitResourceTraverserOptions{Recursive: true, IncludeDirectoryStubs: true}
	resolver := &ManifestResolver{root: resource, location: common.ELocation.Blob(), options: options,
		template: newBlobTraverser(resource.Value, client, context.Background(), options)}
	var found []StoredObject
	require.NoError(t, resolver.Resolve(context.Background(), ManifestEntry{Path: "reports/", Kind: ManifestSubtree},
		func(object StoredObject) error { found = append(found, object); return nil }))
	require.Len(t, found, 1)
	require.Equal(t, "reports/empty/", found[0].relativePath)
	require.Equal(t, common.EEntityType.Folder(), found[0].entityType)
}
