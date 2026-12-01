//go:build smslidingwindow

package cmd

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

func TestSyncOrchestratorContinuesAfterMoreThanBufferCapacityErrors(t *testing.T) {
	for _, parallelism := range []int32{4, 48} {
		t.Run(fmt.Sprintf("workers-%d", parallelism), func(t *testing.T) {
			testSyncOrchestratorContinuesAfterMoreThanBufferCapacityErrors(t, parallelism)
		})
	}
}

func testSyncOrchestratorContinuesAfterMoreThanBufferCapacityErrors(t *testing.T, parallelism int32) {
	t.Helper()
	const directoryCount = 1100
	source, destination := t.TempDir(), t.TempDir()
	for i := 0; i < directoryCount; i++ {
		name := fmt.Sprintf("dir-%04d", i)
		for _, root := range []string{source, destination} {
			if err := os.Mkdir(filepath.Join(root, name), 0755); err != nil {
				t.Fatal(err)
			}
		}
	}

	oldThrottling, oldParallelism, oldOptions := enableThrottling, crawlParallelism, orchestratorOptions
	oldLogger := azcopyScanningLogger
	enableThrottling, crawlParallelism = false, parallelism
	orchestratorOptions = &SyncOrchestratorOptions{}
	logger := common.NewJobLogger(common.NewJobID(), common.LogError, t.TempDir(), "-scanning")
	logger.OpenLog()
	azcopyScanningLogger = logger
	defer func() {
		logger.CloseLog()
		azcopyScanningLogger = oldLogger
		enableThrottling, crawlParallelism, orchestratorOptions = oldThrottling, oldParallelism, oldOptions
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	opts := InitResourceTraverserOptions{}
	traverser, err := InitResourceTraverser(common.ResourceString{Value: source}, common.ELocation.Local(), ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	indexer := newObjectIndexer()
	finalized := false
	errorReports := make(chan TraverserErrorItemInfo, 2*directoryCount)
	enumerator := &syncEnumerator{
		primaryTraverser: traverser,
		objectIndexer:    indexer,
		primaryTraverserTemplate: ResourceTraverserTemplate{
			location: common.ELocation.Local(),
			options:  InitResourceTraverserOptions{ErrorChannel: errorReports},
		},
		secondaryTraverserTemplate: ResourceTraverserTemplate{location: common.ELocation.Local()},
		objectComparator: func(object StoredObject) error {
			indexer.rwMutex.Lock()
			delete(indexer.indexMap, object.relativePath)
			indexer.rwMutex.Unlock()
			if object.relativePath == "" {
				return nil
			}
			// Remove each source directory after discovery, before the crawler visits it.
			return os.Remove(filepath.Join(source, object.relativePath))
		},
		finalize: func() error {
			finalized = true
			return nil
		},
	}
	cca := &cookedSyncCmdArgs{
		source:      common.ResourceString{Value: source},
		destination: common.ResourceString{Value: destination},
		fromTo:      common.FromToValue(common.ELocation.Local(), common.ELocation.Local()),
	}
	if err := cca.runSyncOrchestrator(enumerator, ctx); err != nil {
		t.Fatalf("orchestrator failed: %v", err)
	}
	if ctx.Err() != nil {
		t.Errorf("orchestrator stalled until cancellation: %v", ctx.Err())
	}
	if got := cca.GetSourceFolderEnumerationFailed(); got != directoryCount {
		t.Errorf("processed %d directory failures; want %d", got, directoryCount)
	}
	if !finalized {
		t.Error("orchestrator did not finalize after processing directory failures")
	}
	if len(errorReports) < directoryCount {
		t.Errorf("received %d error reports; want at least %d", len(errorReports), directoryCount)
	}
}
