//go:build smslidingwindow

package traverser

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azfile/fileerror"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/require"
)

// A directory whose name the destination rejects must have its whole subtree reported as failed,
// with no transfers scheduled and no further destination listings.
func TestSyncOrchestratorReportsSubtreeOfDirectoryInvalidAtDestination(t *testing.T) {
	const src, dst = "https://acct.blob.core.windows.net/src", "https://acct.blob.core.windows.net/dst"
	invalidName := fmt.Errorf("cannot list files due to reason %w",
		&azcore.ResponseError{StatusCode: 400, ErrorCode: string(fileerror.InvalidResourceName)})

	traversers := map[string]*fakeMergeJoinTraverser{
		src + "/":         {objects: []StoredObject{mjTestFile("ok.txt"), mjTestFolder("bad")}},
		src + "/bad/":     {objects: []StoredObject{mjTestFile("f1.txt"), mjTestFolder("sub")}},
		src + "/bad/sub/": {objects: []StoredObject{mjTestFile("f2.txt")}},
		dst + "/bad/":     {finalErr: invalidName},
		dst + "/bad/sub/": {finalErr: fmt.Errorf("destination must not be listed below an invalid directory")},
	}
	var mu sync.Mutex
	newTraverser := func(resource common.ResourceString, _ common.Location, _ context.Context, _ InitResourceTraverserOptions) (ResourceTraverser, error) {
		if traverser, ok := traversers[resource.Value]; ok {
			return traverser, nil
		}
		return &fakeMergeJoinTraverser{}, nil
	}

	var folderFailures, fileFailures int
	job := &SyncJob{
		FromTo:                common.EFromTo.BlobBlob(),
		Source:                common.ResourceString{Value: src},
		Destination:           common.ResourceString{Value: dst},
		NewTraverser:          newTraverser,
		EncodeSourcePath:      func(path string) string { return path },
		EncodeDestinationPath: func(path string) string { return path },
		Log:                   func(common.LogLevel, string, bool) {},
		IncrementDestinationFolderEnumerationFailed: func() {
			mu.Lock()
			folderFailures++
			mu.Unlock()
		},
		IncrementDestinationFileEnumerationFailed: func() {
			mu.Lock()
			fileFailures++
			mu.Unlock()
		},
	}
	errorChannel := make(chan TraverserErrorItemInfo, 16)
	options := InitResourceTraverserOptions{ErrorChannel: errorChannel}
	var scheduled []string
	orchestratorOptions := &SyncOrchestratorOptions{fromTo: job.FromTo}
	enumerator := &SyncEnumerator{
		primaryTraverser:           &fakeMergeJoinTraverser{},
		primaryTraverserTemplate:   ResourceTraverserTemplate{Location: common.ELocation.Blob(), Options: options},
		secondaryTraverserTemplate: ResourceTraverserTemplate{Location: common.ELocation.Blob(), Options: options},
		ObjectIndexer:              NewObjectIndexer(),
		objectComparator:           func(StoredObject) error { return nil },
		orchestratorOptions:        orchestratorOptions,
		scheduleTransfer: func(object StoredObject) error {
			mu.Lock()
			scheduled = append(scheduled, object.RelativePath)
			mu.Unlock()
			return nil
		},
		finalize: func() error { return nil },
	}
	run := &syncRun{job: *job, orchestratorOptions: orchestratorOptions, crawlParallelism: 2}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, run.runSyncOrchestrator(&run.job, enumerator, ctx))
	close(errorChannel)

	require.ElementsMatch(t, []string{"ok.txt", "bad/"}, scheduled, "only the parent's listing schedules the invalid directory itself")

	reported := map[string]bool{}
	for item := range errorChannel {
		require.Equal(t, common.ELocation.Blob(), item.Location())
		reported[item.FullPath()] = item.IsDir()
	}
	require.Equal(t, map[string]bool{
		dst + "/bad/":           true,
		dst + "/bad/f1.txt":     false,
		dst + "/bad/sub/":       true,
		dst + "/bad/sub/f2.txt": false,
	}, reported)
	require.Equal(t, 2, folderFailures, "the invalid directory's listing and its subdirectory")
	require.Equal(t, 2, fileFailures)
}

// Both sync paths must count a failed destination listing exactly once.
func TestSyncOrchestratorCountsDestinationListingFailure(t *testing.T) {
	const src, dst = "https://acct.blob.core.windows.net/src", "https://acct.blob.core.windows.net/dst"
	for _, mergeJoin := range []bool{false, true} {
		t.Run(fmt.Sprintf("mergeJoin=%t", mergeJoin), func(t *testing.T) {
			var folderFailures atomic.Int32
			job := &SyncJob{
				FromTo:                common.EFromTo.BlobBlob(),
				Source:                common.ResourceString{Value: src},
				Destination:           common.ResourceString{Value: dst},
				UseStreamingMergeJoin: mergeJoin,
				NewTraverser: func(resource common.ResourceString, _ common.Location, _ context.Context, _ InitResourceTraverserOptions) (ResourceTraverser, error) {
					if resource.Value == dst+"/" {
						return &fakeMergeJoinTraverser{finalErr: errors.New("500 InternalError")}, nil
					}
					return &fakeMergeJoinTraverser{objects: []StoredObject{mjTestFile("a.txt")}}, nil
				},
				EncodeSourcePath:      func(path string) string { return path },
				EncodeDestinationPath: func(path string) string { return path },
				Log:                   func(common.LogLevel, string, bool) {},
				IncrementDestinationFolderEnumerationFailed: func() { folderFailures.Add(1) },
			}
			options := InitResourceTraverserOptions{ErrorChannel: make(chan TraverserErrorItemInfo, 16)}
			orchestratorOptions := &SyncOrchestratorOptions{fromTo: job.FromTo}
			enumerator := &SyncEnumerator{
				primaryTraverser:           &fakeMergeJoinTraverser{},
				primaryTraverserTemplate:   ResourceTraverserTemplate{Location: common.ELocation.Blob(), Options: options},
				secondaryTraverserTemplate: ResourceTraverserTemplate{Location: common.ELocation.Blob(), Options: options},
				ObjectIndexer:              NewObjectIndexer(),
				objectComparator:           func(StoredObject) error { return nil },
				orchestratorOptions:        orchestratorOptions,
				scheduleTransfer:           func(StoredObject) error { return nil },
				finalize:                   func() error { return nil },
			}
			run := &syncRun{job: *job, orchestratorOptions: orchestratorOptions, crawlParallelism: 2}

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			require.NoError(t, run.runSyncOrchestrator(&run.job, enumerator, ctx))
			require.Equal(t, int32(1), folderFailures.Load())
		})
	}
}
