package cmd

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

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

func TestMoverTimeFilterSyncScheduling(t *testing.T) {
	cutoff := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	filter, err := ParseLastModifiedTimeFilter(cutoff.Format(time.RFC3339Nano), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, orchestrated := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "orchestrator"}[orchestrated], func(t *testing.T) {
			previous := UseSyncOrchestrator
			UseSyncOrchestrator = orchestrated
			t.Cleanup(func() { UseSyncOrchestrator = previous })
			template := &common.CopyJobPartOrderRequest{FromTo: common.EFromTo.LocalBlob(), Fpo: common.EFolderPropertiesOption.AllFolders()}
			cca := &cookedSyncCmdArgs{lastModifiedTimeFilter: filter}
			processor := newSyncTransferProcessor(cca, 100, template.Fpo, template)
			indexer := newObjectIndexer()
			source := func(name string, stamp time.Time) StoredObject {
				return StoredObject{name: name, relativePath: name, entityType: common.EEntityType.File(), lastModifiedTime: stamp, size: 2}
			}
			for _, object := range []StoredObject{source("selected", cutoff), source("excluded", cutoff.Add(-time.Hour))} {
				if err := indexer.store(object); err != nil {
					t.Fatal(err)
				}
			}
			var options *SyncOrchestratorOptions
			if orchestrated {
				value := NewSyncOrchestratorOptions(100, true, time.Time{}, false, 1)
				value.fromTo = common.EFromTo.LocalBlob()
				options = &value
			}
			comparator := newSyncDestinationComparator(indexer, processor.scheduleCopyTransfer,
				func(StoredObject) error { t.Fatal("unexpected deletion"); return nil },
				common.ESyncHashType.None(), false, false, common.EDeleteDestination.False(), nil, options)
			// A destination outside the window must not prevent a selected source update.
			for _, name := range []string{"selected", "excluded"} {
				dest := source(name, cutoff.Add(-2*time.Hour))
				dest.size = 1
				if err := comparator.processIfNecessary(dest); err != nil {
					t.Fatal(err)
				}
			}
			// Missing target objects use the same scheduler, as does a metadata-only update.
			if err := processor.scheduleCopyTransfer(source("missing-target", cutoff)); err != nil {
				t.Fatal(err)
			}
			metadataOnly := source("excluded-metadata", cutoff.Add(-time.Hour))
			metadataOnly.entityType = common.EEntityType.FileProperties()
			if err := processor.scheduleCopyTransfer(metadataOnly); err != nil {
				t.Fatal(err)
			}
			if got := template.Transfers.List; len(got) != 2 || got[0].Source != "/selected" || got[1].Source != "/missing-target" {
				t.Fatalf("unexpected transfers: %+v", got)
			}
			if cca.atomicSourceFilesTransferNotRequired != 2 {
				t.Fatalf("excluded files were not accounted for: %d", cca.atomicSourceFilesTransferNotRequired)
			}
			if err := indexer.store(source("missing-lmt", time.Time{})); err != nil {
				t.Fatal(err)
			}
			if err := comparator.processIfNecessary(source("missing-lmt", cutoff.Add(-time.Hour))); err == nil && orchestrated {
				t.Fatal("orchestrator swallowed missing-LMT error")
			}
		})
	}
}
