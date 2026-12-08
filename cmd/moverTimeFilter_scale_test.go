//go:build smslidingwindow

package cmd

import (
	"context"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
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
