//go:build smslidingwindow

package cmd

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/jobsAdmin"
)

func TestMoverTimeFilterScaleSyncWorkflow(t *testing.T) {
	old := UseSyncOrchestrator
	UseSyncOrchestrator = true
	t.Cleanup(func() { UseSyncOrchestrator = old })
	runLMTFilesystemWorkflow(t, false, func(cca *cookedSyncCmdArgs, e *syncEnumerator, ctx context.Context) error {
		return CustomSyncHandler(cca, e, ctx)
	})
}

func TestMoverTimeFilterScaleDisablesCTimeSkip(t *testing.T) {
	previous := orchestratorOptions
	options := NewSyncOrchestratorOptions(100, true, time.Now(), true, 1)
	orchestratorOptions = &options
	t.Cleanup(func() { orchestratorOptions = previous })
	traverser := &SyncTraverser{enumerator: &syncEnumerator{}}
	parentChange := time.Now().Add(-time.Hour)
	if !traverser.shouldTrySkippingTargetTraversal(parentChange, common.EDeleteDestination.False()) {
		t.Fatal("unfiltered optimization behavior changed")
	}

	filter, err := ParseLastModifiedTimeFilter("2025-01-01T00:00:00Z", "")
	if err != nil {
		t.Fatal(err)
	}
	traverser.enumerator.primaryTraverserTemplate.options.SourceSelection = NewSourceSelection(filter, t.TempDir())
	if traverser.shouldTrySkippingTargetTraversal(parentChange, common.EDeleteDestination.False()) {
		t.Fatal("a filtered run must not inherit previous-run membership from ctime")
	}
}

func TestMoverTimeFilterScaleRetainsTargetTraversalFailure(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("requires non-root POSIX directory permissions")
	}
	old := UseSyncOrchestrator
	UseSyncOrchestrator = true
	t.Cleanup(func() { UseSyncOrchestrator = old })
	src, dst := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "a.txt"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cca, e, _ := newLMTFilesystemEnumerator(t, ctx, src, dst, "2025-01-01T00:00:00Z", false, nil)
	if err := os.Chmod(dst, 0000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(dst, 0700); err != nil {
			t.Error(err)
		}
	})
	oldDispatch := jobsAdmin.ExecuteNewCopyJobPartOrder
	finalized := false
	jobsAdmin.ExecuteNewCopyJobPartOrder = func(order common.CopyJobPartOrderRequest) common.CopyJobPartOrderResponse {
		finalized = finalized || order.IsFinalPart
		return common.CopyJobPartOrderResponse{JobStarted: true}
	}
	t.Cleanup(func() { jobsAdmin.ExecuteNewCopyJobPartOrder = oldDispatch })
	if err := CustomSyncHandler(cca, e, ctx); err == nil || finalized {
		t.Fatalf("target failure was replaced by successful cleanup: %v, finalized=%v", err, finalized)
	}
}
