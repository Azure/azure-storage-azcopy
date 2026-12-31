//go:build smslidingwindow

package cmd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/require"
)

func TestManifestOrchestratorFailureDoesNotFinalize(t *testing.T) {
	sourceErr := errors.New("required manifest entry failed")
	finalized := false
	enumerator := &syncEnumerator{
		manifestEnumerate: func(context.Context) error { return sourceErr },
		finalize:          func() error { finalized = true; return nil },
	}
	require.ErrorIs(t, syncOrchestratorHandler(&cookedSyncCmdArgs{}, enumerator, context.Background()), sourceErr)
	require.False(t, finalized)
}

func TestSelectionDestinationOnlyDirectoriesRequireDeletion(t *testing.T) {
	filter, err := NewSelectionFilter(func(string) bool { return true })
	require.NoError(t, err)
	indexer := newObjectIndexer()
	state := &selectionSyncState{filter: filter}
	enumerator := &syncEnumerator{selection: state, objectIndexer: indexer}
	stra := newSyncTraverser(enumerator, "parent", func(StoredObject) error { return nil })
	require.NoError(t, stra.customComparator(StoredObject{name: "extra", relativePath: "extra", entityType: common.EEntityType.Folder()}))
	require.Empty(t, stra.sub_dirs)
	state.deletes, err = os.CreateTemp(t.TempDir(), "delete-journal")
	require.NoError(t, err)
	defer state.deletes.Close()
	require.NoError(t, stra.customComparator(StoredObject{name: "extra", relativePath: "extra", entityType: common.EEntityType.Folder()}))
	require.Len(t, stra.sub_dirs, 1)
	require.Equal(t, "parent/extra", stra.sub_dirs[0].relativePath)
	require.True(t, stra.sub_dirs[0].sourceAbsent)
	require.True(t, stra.sub_dirs[0].isPresentAtDestination)
	for _, directory := range []string{"", "parent"} {
		root := newSyncTraverser(enumerator, directory, func(StoredObject) error { return nil })
		require.NoError(t, root.customComparator(StoredObject{entityType: common.EEntityType.Folder()}))
		require.Empty(t, root.sub_dirs, "a destination root must not requeue itself")
	}
	require.NoError(t, indexer.store(StoredObject{relativePath: "conflict", entityType: common.EEntityType.File()}))
	compare := state.wrapComparator(indexer, func(StoredObject) error { return nil })
	require.Error(t, compare(StoredObject{relativePath: "conflict", entityType: common.EEntityType.Folder()}))
}

func TestSelectionFullOrchestratorLifecycle(t *testing.T) {
	for _, scenario := range []string{"success", "zero-selected", "ancestor-error", "directory-conflict", "cancel"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			sourceRoot, targetRoot := t.TempDir(), t.TempDir()
			sourceFiles := []string{"parent/keep.csv", "parent/excluded.txt"}
			if scenario == "zero-selected" {
				sourceFiles = []string{"parent/excluded.txt"}
			}
			for root, files := range map[string][]string{
				sourceRoot: sourceFiles,
				targetRoot: {"parent/keep.csv", "parent/excluded.txt", "target-only/old.csv", "target-only/keep.txt"},
			} {
				for _, name := range files {
					full := filepath.Join(root, filepath.FromSlash(name))
					require.NoError(t, os.MkdirAll(filepath.Dir(full), 0700))
					require.NoError(t, os.WriteFile(full, []byte("data"), 0600))
				}
				require.NoError(t, os.Mkdir(filepath.Join(root, "unrelated-empty"), 0700))
			}
			if scenario == "directory-conflict" {
				require.NoError(t, os.Remove(filepath.Join(targetRoot, "parent", "keep.csv")))
				require.NoError(t, os.Mkdir(filepath.Join(targetRoot, "parent", "keep.csv"), 0700))
			}
			filter, err := NewSelectionFilter(func(name string) bool {
				if scenario == "cancel" && strings.HasSuffix(name, ".csv") {
					cancel()
				}
				return strings.HasSuffix(name, ".csv")
			})
			require.NoError(t, err)
			lcm := &mockedLifecycleManager{dryrunLog: make(chan string, 64)}
			oldLCM := glcm
			glcm = lcm
			t.Cleanup(func() { glcm = oldLCM })
			source := common.ResourceString{Value: sourceRoot}
			target := common.ResourceString{Value: targetRoot}
			options := NewSyncOrchestratorOptions(100, false, time.Time{}, false, 2)
			options.fromTo = common.EFromTo.LocalBlob()
			cca := &cookedSyncCmdArgs{
				source: source, destination: target, fromTo: options.fromTo,
				deleteDestination: common.EDeleteDestination.True(),
			}
			template := &common.CopyJobPartOrderRequest{
				SourceRoot: source, DestinationRoot: target, FromTo: options.fromTo,
				Fpo: common.EFolderPropertiesOption.AllFoldersExceptRoot(),
			}
			scheduler := newCopyTransferProcessor(template, 1000, source, target, nil, nil, false, true)
			scheduler.selectionFilesOnly = true
			var mu sync.Mutex
			var ancestors, deleted []string
			state, err := newSelectionSyncState(ctx, filter, sourceRoot, func(object StoredObject) error {
				if scenario == "ancestor-error" {
					return errors.New("fixture source ancestor metadata failure")
				}
				mu.Lock()
				ancestors = append(ancestors, object.relativePath)
				mu.Unlock()
				return scheduler.scheduleTransfer(object)
			}, func(object StoredObject) error {
				mu.Lock()
				deleted = append(deleted, object.relativePath)
				mu.Unlock()
				return nil
			}, true)
			require.NoError(t, err)
			// Local source and target fixtures exercise real traversal and the full
			// orchestrator; the plan sink is dry-run and deletion is intercepted.
			traverseOptions := InitResourceTraverserOptions{Recursive: false}
			src, err := InitResourceTraverser(source, common.ELocation.Local(), ctx, traverseOptions)
			require.NoError(t, err)
			dst, err := InitResourceTraverser(target, common.ELocation.Local(), ctx, traverseOptions)
			require.NoError(t, err)
			indexer := newObjectIndexer()
			indexer.accessUnderLock = true
			comp := newSyncDestinationComparator(indexer, scheduler.scheduleCopyTransfer, state.deferDeletion,
				common.ESyncHashType.None(), false, false, common.EDeleteDestination.True(), nil, &options)
			comp.strictSelection = true
			finalized := false
			enumerator := &syncEnumerator{
				selection: state, primaryTraverser: src, secondaryTraverser: dst, objectIndexer: indexer,
				filters: []ObjectFilter{filter}, objectComparator: state.wrapComparator(indexer, comp.processIfNecessary),
				primaryTraverserTemplate:   ResourceTraverserTemplate{location: common.ELocation.Local(), options: traverseOptions},
				secondaryTraverserTemplate: ResourceTraverserTemplate{location: common.ELocation.Local(), options: traverseOptions},
				ctp:                        scheduler, orchestratorOptions: &options,
				finalize: func() error {
					finalized = true
					return state.flushDeletions()
				},
			}
			err = CustomSyncHandler(cca, enumerator, ctx)
			if scenario != "success" && scenario != "zero-selected" {
				require.Error(t, err)
				require.False(t, finalized)
				require.Empty(t, deleted)
				return
			}
			require.NoError(t, err)
			require.True(t, finalized)
			require.Contains(t, deleted, "target-only/old.csv")
			require.NotContains(t, deleted, "target-only/keep.txt")
			require.NotContains(t, deleted, "parent/excluded.txt")
			require.NotContains(t, ancestors, "unrelated-empty")
			if scenario == "zero-selected" {
				require.Contains(t, deleted, "parent/keep.csv")
				require.Empty(t, ancestors)
			} else {
				require.Equal(t, []string{"", "parent"}, ancestors)
				require.NotContains(t, deleted, "parent/keep.csv")
			}
			selected, rejected := filter.Counts()
			require.Equal(t, uint64(1), rejected)
			if scenario == "zero-selected" {
				require.Zero(t, selected)
			} else {
				require.Equal(t, uint64(1), selected)
			}
		})
	}
}
