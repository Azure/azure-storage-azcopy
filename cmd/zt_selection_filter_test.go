package cmd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/require"
)

func TestSelectionScopedTraversalAndAncestors(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "parent", "nested"), 0700))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "empty"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "parent", "nested", "keep.csv"), []byte("data"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "parent", "nested", "drop.txt"), []byte("data"), 0600))
	selected, err := NewSelectionFilter(func(name string) bool { return name == "parent/nested/keep.csv" })
	require.NoError(t, err)
	var ancestors, files []string
	source, err := NewSelectionSource(root, func(object StoredObject) error {
		require.Equal(t, common.EEntityType.Folder(), object.entityType)
		ancestors = append(ancestors, object.relativePath)
		return nil
	})
	require.NoError(t, err)
	for _, directory := range []string{"", "parent/nested"} {
		traverser, err := InitResourceTraverser(common.ResourceString{Value: filepath.Join(root, filepath.FromSlash(directory))},
			common.ELocation.Local(), context.Background(), InitResourceTraverserOptions{Recursive: true})
		require.NoError(t, err)
		err = traverser.Traverse(nil, source.WrapCopyProcessor(context.Background(), func(object StoredObject) error {
			files = append(files, object.name)
			return nil
		}), ScopeSelectionFilters([]ObjectFilter{selected}, directory, true))
		require.NoError(t, err)
	}
	require.Equal(t, []string{"keep.csv", "keep.csv"}, files)
	require.Equal(t, []string{"", "parent", "parent/nested"}, ancestors)
	require.Empty(t, selected.prefix)
	selectedCount, rejected := selected.Counts()
	require.Equal(t, uint64(2), selectedCount)
	require.Equal(t, uint64(2), rejected)
}

func TestSelectionMirrorDefersFilesAndProtectsDirectories(t *testing.T) {
	filter, err := NewSelectionFilter(func(name string) bool { return strings.HasSuffix(name, ".csv") })
	require.NoError(t, err)
	var deleted []string
	state, err := newSelectionSyncState(context.Background(), filter, t.TempDir(),
		func(StoredObject) error { return nil }, func(object StoredObject) error {
			deleted = append(deleted, object.relativePath)
			return nil
		}, true)
	require.NoError(t, err)
	defer func() { require.NoError(t, state.close()) }()
	for _, object := range []StoredObject{
		{relativePath: "old.csv", entityType: common.EEntityType.File()},
		{relativePath: "photos.jpg", entityType: common.EEntityType.File()},
		{relativePath: "folder.csv", entityType: common.EEntityType.Folder()},
	} {
		require.NoError(t, state.deferDeletion(object))
	}
	require.Empty(t, deleted)
	// No selected source files is an authoritative empty selected domain.
	require.NoError(t, state.flushDeletions())
	require.Equal(t, []string{"old.csv"}, deleted)
}

func TestSelectionIncompleteScanAndCancellationPreventDeletes(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(map[bool]string{false: "scan-failure", true: "canceled"}[cancel], func(t *testing.T) {
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			filter, err := NewSelectionFilter(func(string) bool { return true })
			require.NoError(t, err)
			state, err := newSelectionSyncState(ctx, filter, t.TempDir(),
				func(StoredObject) error { return nil }, func(StoredObject) error {
					t.Fatal("unsafe deletion")
					return nil
				}, true)
			require.NoError(t, err)
			defer func() { require.NoError(t, state.close()) }()
			require.NoError(t, state.deferDeletion(StoredObject{relativePath: "old.csv", entityType: common.EEntityType.File()}))
			if cancel {
				stop()
			} else {
				filter.RecordEnumerationFailure()
			}
			require.Error(t, state.flushDeletions())
		})
	}
}

func TestSelectionAncestorFailureAndNativeFilterIsolation(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "parent"), 0700))
	sinkError := errors.New("plan storage failed")
	source, err := NewSelectionSource(root, func(StoredObject) error { return sinkError })
	require.NoError(t, err)
	require.ErrorIs(t, source.PrepareAncestors(context.Background(), "parent/a.csv"), sinkError)
	require.Error(t, source.PrepareAncestors(context.Background(), "../outside/a.csv"))
	require.Error(t, source.PrepareAncestors(context.Background(), "/a.csv"))
	native := &regexFilter{patterns: []string{`^keep\.csv$`}, isIncluded: true}
	filter, err := NewSelectionFilter(func(name string) bool { return name == "parent/keep.csv" })
	require.NoError(t, err)
	scoped := ScopeSelectionFilters([]ObjectFilter{native, filter}, "parent", false)
	require.Same(t, native, scoped[0])
	require.True(t, passedFilters(scoped, StoredObject{name: "keep.csv", relativePath: "keep.csv", entityType: common.EEntityType.File()}))
	selectedCount, rejected := filter.Counts()
	require.Zero(t, selectedCount)
	require.Zero(t, rejected)
}

func TestSelectionRootProperties(t *testing.T) {
	for _, scenario := range []string{"directory", "single-file", "canceled", "root-error"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			file := filepath.Join(root, "keep.csv")
			require.NoError(t, os.WriteFile(file, []byte("data"), 0600))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sourcePath := root
			if scenario == "single-file" {
				sourcePath = file
			}
			var roots []StoredObject
			sinkErr := errors.New("root property plan failed")
			source, err := NewSelectionSource(sourcePath, func(object StoredObject) error {
				if scenario == "root-error" {
					return sinkErr
				}
				roots = append(roots, object)
				return nil
			})
			require.NoError(t, err)
			require.Empty(t, roots, "an empty selection must not change the destination root")
			if scenario == "canceled" {
				cancel()
				require.ErrorIs(t, source.PrepareRoot(ctx), context.Canceled)
				require.Empty(t, roots)
				return
			}
			if scenario == "root-error" {
				require.ErrorIs(t, source.PrepareAncestors(ctx, "keep.csv"), sinkErr)
				return
			}
			var workers sync.WaitGroup
			failures := make(chan error, 8)
			for range 8 {
				workers.Add(1)
				go func() {
					defer workers.Done()
					failures <- source.PrepareAncestors(ctx, "keep.csv")
				}()
			}
			workers.Wait()
			close(failures)
			for err := range failures {
				require.NoError(t, err)
			}
			if scenario == "single-file" {
				require.Empty(t, roots, "a single-file job must not copy its containing directory ACL")
				return
			}
			require.Len(t, roots, 1, "concurrent direct-child matches must schedule the root once")
			require.True(t, roots[0].isSourceRootFolder())
			_, included := roots[0].ToNewCopyTransfer(false, "", "", false,
				common.EFolderPropertiesOption.AllFolders(), common.ESymlinkHandlingType.Skip(), common.EHardlinkHandlingType.Follow())
			require.True(t, included)
			_, included = roots[0].ToNewCopyTransfer(false, "", "", false,
				common.EFolderPropertiesOption.AllFoldersExceptRoot(), common.ESymlinkHandlingType.Skip(), common.EHardlinkHandlingType.Follow())
			require.False(t, included, "explicit contents-only jobs must still exclude the root")
		})
	}
}

func TestSelectionSyncUsesSameDomainAndPreservesCurrentFileAncestors(t *testing.T) {
	ctx := context.Background()
	src, dst := t.TempDir(), t.TempDir()
	modified := time.Now().Add(-time.Hour)
	for root, files := range map[string][]string{
		src: {"parent/keep.csv", "parent/excluded.txt"},
		dst: {"parent/keep.csv", "parent/excluded.txt", "target-only/extra.csv", "target-only/keep.txt"},
	} {
		for _, name := range files {
			full := filepath.Join(root, filepath.FromSlash(name))
			require.NoError(t, os.MkdirAll(filepath.Dir(full), 0700))
			require.NoError(t, os.WriteFile(full, []byte("data"), 0600))
			require.NoError(t, os.Chtimes(full, modified, modified))
		}
		require.NoError(t, os.Mkdir(filepath.Join(root, "unrelated-empty"), 0700))
	}
	filter, err := NewSelectionFilter(func(name string) bool { return strings.HasSuffix(name, ".csv") })
	require.NoError(t, err)
	var ancestors, deletes, copies []string
	state, err := newSelectionSyncState(ctx, filter, src, func(object StoredObject) error {
		ancestors = append(ancestors, object.relativePath)
		return nil
	}, func(object StoredObject) error {
		deletes = append(deletes, object.relativePath)
		return nil
	}, true)
	require.NoError(t, err)
	source, err := InitResourceTraverser(common.ResourceString{Value: src}, common.ELocation.Local(), ctx,
		InitResourceTraverserOptions{Recursive: true})
	require.NoError(t, err)
	target, err := InitResourceTraverser(common.ResourceString{Value: dst}, common.ELocation.Local(), ctx,
		InitResourceTraverserOptions{Recursive: true})
	require.NoError(t, err)
	indexer := newObjectIndexer()
	comparator := newSyncDestinationComparator(indexer, func(object StoredObject) error {
		copies = append(copies, object.relativePath)
		return nil
	}, state.deferDeletion, common.ESyncHashType.None(), false, false,
		common.EDeleteDestination.True(), nil, nil)
	comparator.strictSelection = true
	enumerator := &syncEnumerator{
		selection: state, primaryTraverser: source, secondaryTraverser: target,
		objectIndexer: indexer, filters: []ObjectFilter{filter},
		objectComparator: state.wrapComparator(indexer, comparator.processIfNecessary),
		finalize:         state.flushDeletions,
	}
	require.NoError(t, enumerator.Enumerate())
	require.Equal(t, []string{"", "parent"}, ancestors, "preserve root and required ancestor even though file is current")
	require.Equal(t, []string{"target-only/extra.csv"}, deletes)
	require.Empty(t, copies)
	selected, rejected := filter.Counts()
	require.Equal(t, uint64(1), selected, "destination traversal and index replay must not inflate counts")
	require.Equal(t, uint64(1), rejected)
}

func TestSelectionUnreadableSourceIsNotAnEmptyMirror(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("requires non-root POSIX directory permissions")
	}
	root := t.TempDir()
	blocked := filepath.Join(root, "blocked")
	require.NoError(t, os.Mkdir(blocked, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(blocked, "keep.csv"), []byte("data"), 0600))
	require.NoError(t, os.Chmod(blocked, 0000))
	defer func() { require.NoError(t, os.Chmod(blocked, 0700)) }()
	filter, err := NewSelectionFilter(func(name string) bool { return strings.HasSuffix(name, ".csv") })
	require.NoError(t, err)
	traverser, err := InitResourceTraverser(common.ResourceString{Value: root}, common.ELocation.Local(),
		context.Background(), InitResourceTraverserOptions{Recursive: true})
	require.NoError(t, err)
	_ = traverser.Traverse(nil, func(StoredObject) error { return nil },
		ScopeSelectionFilters([]ObjectFilter{filter}, "", true))
	require.Error(t, filter.CheckEnumeration(context.Background()))
}
