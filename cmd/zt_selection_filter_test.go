package cmd

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/require"
)

func TestSelectionFilterUsesJobRelativePathsWithoutPruningParents(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "unmatched", "nested"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "unmatched", "nested", "keep.csv"), []byte("data"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "unmatched", "nested", "drop.txt"), []byte("data"), 0600))
	selected, err := NewSelectionFilter(func(name string) bool { return name == "unmatched/nested/keep.csv" })
	require.NoError(t, err)
	for _, directory := range []string{"", "unmatched/nested"} {
		traverser, err := InitResourceTraverser(common.ResourceString{Value: filepath.Join(root, filepath.FromSlash(directory))},
			common.ELocation.Local(), context.Background(), InitResourceTraverserOptions{Recursive: true})
		require.NoError(t, err)
		var files []string
		err = traverser.Traverse(nil, func(object StoredObject) error {
			if object.entityType == common.EEntityType.File() {
				files = append(files, object.name)
			}
			return nil
		}, scopeSelectionFilters([]ObjectFilter{selected}, directory))
		require.NoError(t, err)
		require.Equal(t, []string{"keep.csv"}, files)
	}
	require.Empty(t, selected.prefix, "per-directory scopes must not mutate the shared filter")
	require.False(t, selected.DoesPass(StoredObject{relativePath: "drop.txt", entityType: common.EEntityType.Symlink()}))
	fpo, _ := NewFolderPropertyOption(common.EFromTo.LocalFile(), true, false,
		[]ObjectFilter{selected}, true, true, false, false, true)
	require.Equal(t, common.EFolderPropertiesOption.NoFolders(), fpo)
}

func TestSelectionFilterDoesNotChangeNativeFilterScope(t *testing.T) {
	native := &regexFilter{patterns: []string{`^keep\.csv$`}, isIncluded: true}
	selected, err := NewSelectionFilter(func(name string) bool { return name == "nested/keep.csv" })
	require.NoError(t, err)
	scoped := scopeSelectionFilters([]ObjectFilter{native, selected}, "nested")
	require.Same(t, native, scoped[0])
	require.True(t, passedFilters(scoped, StoredObject{name: "keep.csv", relativePath: "keep.csv", entityType: common.EEntityType.File()}))
	require.False(t, selected.DoesPass(StoredObject{relativePath: "keep.csv", entityType: common.EEntityType.File()}))
}

func TestSelectionSyncRejectsUnsafeCombinationsBeforeResourceAccess(t *testing.T) {
	selected, err := NewSelectionFilter(func(string) bool { return true })
	require.NoError(t, err)
	options := NewSyncDefaultEnumeratorOptions()
	options.Selection = selected
	cca := &cookedSyncCmdArgs{deleteDestination: common.EDeleteDestination.True()}
	_, err = cca.InitEnumerator(context.Background(), options)
	require.ErrorContains(t, err, "Mirror")
	cca.deleteDestination = common.EDeleteDestination.False()
	options.Manifest = &ManifestSyncOptions{}
	_, err = cca.InitEnumerator(context.Background(), options)
	require.ErrorContains(t, err, "cannot be combined")
	options.Manifest = nil
	options.Selection = &SelectionFilter{}
	_, err = cca.InitEnumerator(context.Background(), options)
	require.ErrorContains(t, err, "compiled path matcher")
}
