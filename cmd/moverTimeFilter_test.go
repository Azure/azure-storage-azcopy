package cmd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/jobsAdmin"
	"github.com/stretchr/testify/require"
)

func TestMoverTimeFilterCombinedMembershipPrecedesAncestors(t *testing.T) {
	root := t.TempDir()
	cutoff := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, stamp := range map[string]time.Time{
		"parent/keep.csv": cutoff, "parent/drop.txt": cutoff, "old-only/old.csv": cutoff.Add(-time.Hour),
	} {
		full := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0700))
		require.NoError(t, os.WriteFile(full, []byte("data"), 0600))
		require.NoError(t, os.Chtimes(full, stamp, stamp))
	}
	for _, recursive := range []bool{true, false} {
		t.Run(map[bool]string{true: "recursive", false: "directory-scoped"}[recursive], func(t *testing.T) {
			filter, err := ParseLastModifiedTimeFilter(cutoff.Format(time.RFC3339), "")
			require.NoError(t, err)
			timeSelection := NewSourceSelection(filter, root)
			rules, err := NewSelectionFilter(func(name string) bool {
				return name == "parent/keep.csv" || name == "old-only/old.csv"
			})
			require.NoError(t, err)
			var parents, files []string
			ancestors, err := NewSelectionSource(root, func(object StoredObject) error {
				parents = append(parents, object.relativePath)
				return nil
			})
			require.NoError(t, err)
			sink := ancestors.WrapCopyProcessor(context.Background(), func(object StoredObject) error {
				files = append(files, object.relativePath)
				return nil
			})
			directories := []string{""}
			if !recursive {
				directories = []string{"parent", "old-only"}
			}
			for _, directory := range directories {
				traverser, err := InitResourceTraverser(common.ResourceString{Value: filepath.Join(root, directory)},
					common.ELocation.Local(), context.Background(), InitResourceTraverserOptions{Recursive: recursive, SourceSelection: timeSelection})
				require.NoError(t, err)
				require.NoError(t, traverser.Traverse(nil, func(object StoredObject) error {
					if directory != "" {
						object.relativePath = directory + "/" + object.relativePath
					}
					return sink(object)
				}, ScopeSelectionFilters([]ObjectFilter{rules}, directory, true)))
			}
			require.Equal(t, []string{"parent/keep.csv"}, files)
			require.Equal(t, []string{"", "parent"}, parents)
			require.Equal(t, SourceSelectionStats{SelectedFiles: 1, ExcludedByPattern: 1, ExcludedByTime: 1}, timeSelection.Stats())
			selected, excluded := rules.Counts()
			require.Equal(t, uint64(1), selected)
			require.Equal(t, uint64(2), excluded)
		})
	}
}

func TestMoverTimeFilterParsing(t *testing.T) {
	for _, tc := range []struct {
		name, after, before string
		wantErr             bool
	}{
		{"absent", "", "", false},
		{"lower bound", "2025-01-01T00:00:00Z", "", false},
		{"upper bound", "", "2025-01-01T00:00:00Z", false},
		{"equal instants", "2025-01-01T02:00:00.123456789+02:00", "2025-01-01T00:00:00.123456789Z", false},
		{"reversed", "2025-01-02T00:00:00Z", "2025-01-01T00:00:00Z", true},
		{"no timezone", "2025-01-01T00:00:00", "", true},
		{"date only", "", "2025-01-01", true},
		{"malformed", "yesterday", "", true},
		{"zero", "0001-01-01T00:00:00Z", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseLastModifiedTimeFilter(tc.after, tc.before)
			if (err != nil) != tc.wantErr {
				t.Fatalf("unexpected parsing error: %v", err)
			}
		})
	}
}

func TestMoverTimeFilterBoundaries(t *testing.T) {
	cutoff := time.Date(2025, 1, 1, 0, 0, 0, 123456789, time.UTC)
	for _, bounds := range []struct {
		name, after, before string
		want                []bool
	}{
		{"after", cutoff.Format(time.RFC3339Nano), "", []bool{false, true, true}},
		{"before", "", cutoff.Format(time.RFC3339Nano), []bool{true, true, false}},
		{"exact", cutoff.Format(time.RFC3339Nano), cutoff.Format(time.RFC3339Nano), []bool{false, true, false}},
		{"unfiltered", "", "", []bool{true, true, true}},
	} {
		t.Run(bounds.name, func(t *testing.T) {
			filter, err := ParseLastModifiedTimeFilter(bounds.after, bounds.before)
			if err != nil {
				t.Fatal(err)
			}
			for i, delta := range []time.Duration{-time.Nanosecond, 0, time.Nanosecond} {
				got, err := filter.Matches(StoredObject{entityType: common.EEntityType.File(), lastModifiedTime: cutoff.Add(delta)})
				if err != nil || got != bounds.want[i] {
					t.Fatalf("delta %v: got %v, %v", delta, got, err)
				}
			}
			if got, err := filter.Matches(StoredObject{entityType: common.EEntityType.Folder()}); !got || err != nil {
				t.Fatalf("directory must not be time-filtered: %v", err)
			}
			_, err = filter.Matches(StoredObject{entityType: common.EEntityType.File(), relativePath: "missing-lmt"})
			if (err != nil) != (filter != nil) {
				t.Fatalf("unexpected missing-LMT result: %v", err)
			}
		})
	}
}

func TestMoverTimeFilterLocalTraversal(t *testing.T) {
	root := t.TempDir()
	cutoff := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := os.Mkdir(filepath.Join(root, "old-directory"), 0700); err != nil {
		t.Fatal(err)
	}
	for name, stamp := range map[string]time.Time{
		"old.txt":                  cutoff.Add(-time.Hour),
		"at-cutoff.txt":            cutoff,
		"old-directory/recent.txt": cutoff.Add(time.Hour),
	} {
		path := filepath.Join(root, name)
		if err := os.WriteFile(path, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	old := cutoff.Add(-24 * time.Hour)
	if err := os.Chtimes(filepath.Join(root, "old-directory"), old, old); err != nil {
		t.Fatal(err)
	}
	filter, err := ParseLastModifiedTimeFilter(cutoff.Format(time.RFC3339Nano), "")
	if err != nil {
		t.Fatal(err)
	}
	traverser, err := newLocalTraverser(root, context.Background(), InitResourceTraverserOptions{Recursive: true})
	if err != nil {
		t.Fatal(err)
	}
	var selected []string
	err = traverser.Traverse(nil, func(object StoredObject) error {
		match, err := filter.Matches(object)
		if match && object.entityType == common.EEntityType.File() {
			selected = append(selected, filepath.ToSlash(object.relativePath))
		}
		return err
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(selected)
	if want := []string{"at-cutoff.txt", "old-directory/recent.txt"}; !reflect.DeepEqual(selected, want) {
		t.Fatalf("selected %v, want %v", selected, want)
	}
}

func TestMoverTimeFilterSyncValidation(t *testing.T) {
	for _, tc := range []struct {
		name, deleteDestination, fromTo string
		wantErr                         bool
	}{
		{"upload", "false", "LocalBlob", false},
		{"SMB target", "false", "LocalFile", false},
		{"Mirror", "true", "LocalBlob", true},
		{"prompt", "prompt", "LocalBlob", true},
		{"remote source", "false", "BlobBlob", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := CookRawSyncCmdArgs(RawMoverSyncCmdArgs{
				Src: t.TempDir(), Dst: "https://example.blob.core.windows.net/container",
				FromTo: tc.fromTo, DeleteDestination: tc.deleteDestination,
				IncludeAfter:         "2025-01-01T00:00:00Z",
				CompareHash:          common.ESyncHashType.None().String(),
				LocalHashStorageMode: common.EHashStorageMode.Default().String(),
				Md5ValidationOption:  common.DefaultHashValidationOption.String(),
			})
			if (err != nil) != tc.wantErr {
				t.Fatalf("unexpected cook result: %v", err)
			}
		})
	}
}

type lmtObjectTraverser struct{ objects []StoredObject }

func (t lmtObjectTraverser) IsDirectory(bool) (bool, error) { return true, nil }
func (t lmtObjectTraverser) Traverse(_ objectMorpher, process objectProcessor, _ []ObjectFilter) error {
	for _, object := range t.objects {
		_ = process(object) // Emulate traversers which report an item failure and continue.
	}
	return nil
}

func TestMoverTimeFilterMissingAndPatternComposition(t *testing.T) {
	filter, err := ParseLastModifiedTimeFilter("2025-01-01T00:00:00Z", "")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	selection := NewSourceSelection(filter, root)
	traverser, err := selection.wrap(context.Background(), common.ResourceString{Value: root}, lmtObjectTraverser{[]StoredObject{
		{name: "excluded.tmp", relativePath: "excluded.tmp", entityType: common.EEntityType.File()},
		{name: "missing.txt", relativePath: "missing.txt", entityType: common.EEntityType.File()},
	}})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = traverser.Traverse(nil, func(StoredObject) error { calls++; return nil }, buildIncludeFilters([]string{"*.txt"}))
	if err == nil || calls != 0 {
		t.Fatalf("missing source LMT did not fail before comparison: %v, calls=%d", err, calls)
	}
	if got := selection.Stats(); got.ExcludedByPattern != 1 || got.MissingLMT != 1 || got.SelectedFiles != 0 {
		t.Fatalf("incorrect combined selection accounting: %+v", got)
	}
}

func newLMTFilesystemEnumerator(t *testing.T, ctx context.Context, src, dst, after string, recursive bool, cancelOnFile context.CancelFunc) (*cookedSyncCmdArgs, *syncEnumerator, *common.CopyJobPartOrderRequest) {
	t.Helper()
	filter, err := ParseLastModifiedTimeFilter(after, "")
	if err != nil {
		t.Fatal(err)
	}
	cca := &cookedSyncCmdArgs{
		source: common.ResourceString{Value: src}, destination: common.ResourceString{Value: dst},
		fromTo: common.EFromTo.LocalBlob(), recursive: recursive, deleteDestination: common.EDeleteDestination.False(),
		lastModifiedTimeFilter: filter, sourceSelection: NewSourceSelection(filter, src),
	}
	srcOptions := InitResourceTraverserOptions{Recursive: recursive, SourceSelection: cca.sourceSelection, IncrementEnumeration: func(kind common.EntityType) {
		if kind == common.EEntityType.File() && cancelOnFile != nil {
			cancelOnFile()
		}
	}}
	dstOptions := InitResourceTraverserOptions{Recursive: recursive}
	srcTraverser, err := InitResourceTraverser(cca.source, common.ELocation.Local(), ctx, srcOptions)
	if err != nil {
		t.Fatal(err)
	}
	dstTraverser, err := InitResourceTraverser(cca.destination, common.ELocation.Local(), ctx, dstOptions)
	if err != nil {
		t.Fatal(err)
	}
	order := &common.CopyJobPartOrderRequest{FromTo: cca.fromTo, Fpo: common.EFolderPropertiesOption.AllFolders()}
	scheduler := newSyncTransferProcessor(cca, 1000, order.Fpo, order)
	indexer := newObjectIndexer()
	indexer.accessUnderLock = !recursive
	options := NewSyncOrchestratorOptions(100, true, time.Time{}, false, 2)
	options.fromTo = cca.fromTo
	filters := buildIncludeFilters([]string{"*.txt"})
	comparator := newSyncDestinationComparator(indexer, scheduler.scheduleCopyTransfer, func(StoredObject) error { return nil },
		common.ESyncHashType.None(), false, false, common.EDeleteDestination.False(), nil, &options)
	finalize := func() error {
		if recursive {
			if err := indexer.traverse(scheduler.scheduleCopyTransfer, nil); err != nil {
				return err
			}
		}
		_, err := scheduler.dispatchFinalPart()
		return err
	}
	enumerator := newSyncEnumerator(srcTraverser, dstTraverser, indexer, filters, comparator.processIfNecessary, finalize,
		ResourceTraverserTemplate{location: common.ELocation.Local(), options: srcOptions},
		ResourceTraverserTemplate{location: common.ELocation.Local(), options: dstOptions}, scheduler, &options)
	enumerator.ctx = ctx
	return cca, enumerator, order
}

func runLMTFilesystemWorkflow(t *testing.T, recursive bool, run func(*cookedSyncCmdArgs, *syncEnumerator, context.Context) error) {
	t.Helper()
	oldLogger := azcopyScanningLogger
	azcopyScanningLogger = common.NewJobLogger(common.JobID{}, common.LogError, t.TempDir(), "-lmt-test")
	azcopyScanningLogger.OpenLog()
	t.Cleanup(func() { azcopyScanningLogger.CloseLog(); azcopyScanningLogger = oldLogger })
	src, dst := t.TempDir(), t.TempDir()
	for _, dir := range []string{"nested", "empty"} {
		if err := os.Mkdir(filepath.Join(src, dir), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(dst, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	cutoff := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, stamp := range map[string]time.Time{"old.txt": cutoff.Add(-time.Hour), "same.txt": cutoff, "nested/new.txt": cutoff.Add(time.Hour), "nested/excluded.tmp": cutoff.Add(time.Hour)} {
		file := filepath.Join(src, name)
		if err := os.WriteFile(file, []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(file, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dst, "same.txt"), []byte("same.txt"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(filepath.Join(dst, "same.txt"), cutoff, cutoff); err != nil {
		t.Fatal(err)
	}
	// The production comparator tolerates sub-second timestamp differences.
	// Make a metadata-only change across that boundary without changing mtime.
	time.Sleep(1100 * time.Millisecond)
	if err := os.Chmod(filepath.Join(src, "same.txt"), 0640); err != nil {
		t.Fatal(err)
	}
	oldRPC := jobsAdmin.ExecuteNewCopyJobPartOrder
	finalParts := 0
	jobsAdmin.ExecuteNewCopyJobPartOrder = func(order common.CopyJobPartOrderRequest) common.CopyJobPartOrderResponse {
		if order.IsFinalPart {
			finalParts++
		}
		return common.CopyJobPartOrderResponse{JobStarted: true}
	}
	t.Cleanup(func() { jobsAdmin.ExecuteNewCopyJobPartOrder = oldRPC })
	// Each fresh enumerator models incomplete-planning restart; bounds are persisted inputs, not wall-clock recalculations.
	for _, tc := range []struct {
		name, after        string
		cancel             bool
		want               []string
		selected, excluded uint64
	}{
		{"cancel", cutoff.Format(time.RFC3339), true, nil, 0, 0},
		{"restart", cutoff.Format(time.RFC3339), false, []string{"/nested/new.txt"}, 2, 1},
		{"new run widened", cutoff.Add(-2 * time.Hour).Format(time.RFC3339), false, []string{"/nested/new.txt", "/old.txt"}, 3, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var cancelOnFile context.CancelFunc
			if tc.cancel {
				cancelOnFile = cancel
			}
			beforeFinal := finalParts
			cca, e, order := newLMTFilesystemEnumerator(t, ctx, src, dst, tc.after, recursive, cancelOnFile)
			err := run(cca, e, ctx)
			if tc.cancel {
				if !errors.Is(err, context.Canceled) || finalParts != beforeFinal {
					t.Fatalf("canceled enumeration finalized: %v, final=%d", err, finalParts)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var paths []string
			for _, transfer := range order.Transfers.List {
				if transfer.EntityType == common.EEntityType.File() || transfer.EntityType == common.EEntityType.FileProperties() {
					paths = append(paths, transfer.Source)
				}
			}
			sort.Strings(paths)
			want := append([]string(nil), tc.want...)
			if !recursive {
				// Separate local files have distinct ctimes. The scale comparator
				// can legitimately schedule a selected file's metadata update.
				want = append(want, "/same.txt")
				sort.Strings(want)
			}
			if !reflect.DeepEqual(paths, want) {
				t.Fatalf("scheduled %v, want %v", paths, want)
			}
			stats := cca.GetSourceSelectionStats()
			if stats.SelectedFiles != tc.selected || stats.ExcludedByTime != tc.excluded || stats.ExcludedByPattern != 1 {
				t.Fatalf("selection stats: %+v", stats)
			}
			if finalParts != beforeFinal+1 {
				t.Fatal("successful enumeration did not finalize once")
			}
		})
	}
}

func TestMoverTimeFilterDefaultSyncWorkflow(t *testing.T) {
	old := UseSyncOrchestrator
	UseSyncOrchestrator = false
	t.Cleanup(func() { UseSyncOrchestrator = old })
	runLMTFilesystemWorkflow(t, true, func(_ *cookedSyncCmdArgs, e *syncEnumerator, _ context.Context) error { return e.Enumerate() })
}

func TestMoverTimeFilterLostSourceDoesNotFinalize(t *testing.T) {
	old := UseSyncOrchestrator
	UseSyncOrchestrator = false
	t.Cleanup(func() { UseSyncOrchestrator = old })
	filter, err := ParseLastModifiedTimeFilter("2025-01-01T00:00:00Z", "")
	if err != nil {
		t.Fatal(err)
	}
	selection := NewSourceSelection(filter, t.TempDir())
	finalized := false
	e := &syncEnumerator{
		primaryTraverser:         lmtErrorTraverser{err: os.ErrNotExist},
		primaryTraverserTemplate: ResourceTraverserTemplate{options: InitResourceTraverserOptions{SourceSelection: selection}},
		objectIndexer:            newObjectIndexer(),
		finalize:                 func() error { finalized = true; return nil },
	}
	if err := e.Enumerate(); !errors.Is(err, os.ErrNotExist) || finalized {
		t.Fatalf("lost source was treated as successful selection: %v", err)
	}
}

type lmtErrorTraverser struct{ err error }

func (t lmtErrorTraverser) IsDirectory(bool) (bool, error) { return true, nil }
func (t lmtErrorTraverser) Traverse(objectMorpher, objectProcessor, []ObjectFilter) error {
	return t.err
}

func TestMoverTimeFilterSourceFailuresBeforeSelectionDoNotFinalize(t *testing.T) {
	for _, failure := range []string{"child-stat", "extended-properties"} {
		t.Run(failure, func(t *testing.T) {
			root := t.TempDir()
			for _, name := range []string{"a.txt", "b.txt"} {
				if err := os.WriteFile(filepath.Join(root, name), []byte("data"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			filter, err := ParseLastModifiedTimeFilter("2025-01-01T00:00:00Z", "")
			if err != nil {
				t.Fatal(err)
			}
			selection := NewSourceSelection(filter, root)
			var once sync.Once
			options := InitResourceTraverserOptions{SourceSelection: selection, IncrementEnumeration: func(common.EntityType) {
				once.Do(func() {
					name := "b.txt"
					if failure == "extended-properties" {
						name = "a.txt"
					}
					if err := os.Remove(filepath.Join(root, name)); err != nil {
						t.Error(err)
					}
				})
			}}
			local, err := newLocalTraverser(root, context.Background(), options)
			if err != nil {
				t.Fatal(err)
			}
			local.getExtendedProperties = failure == "extended-properties"
			wrapped, err := selection.wrap(context.Background(), common.ResourceString{Value: root}, local)
			if err != nil {
				t.Fatal(err)
			}
			finalized := false
			e := &syncEnumerator{primaryTraverser: wrapped, objectIndexer: newObjectIndexer(),
				primaryTraverserTemplate: ResourceTraverserTemplate{options: options},
				finalize:                 func() error { finalized = true; return nil }}
			if err := e.Enumerate(); err == nil || finalized {
				t.Fatalf("incomplete source selection finalized: %v", err)
			}
		})
	}
}
