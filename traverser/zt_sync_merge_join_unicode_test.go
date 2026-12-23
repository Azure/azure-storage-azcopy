//go:build smslidingwindow

package traverser

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/require"
)

func sortUnicodeTestObjects(objects []StoredObject, compare func(string, string) int) {
	sort.SliceStable(objects, func(i, j int) bool {
		return compare(objects[i].RelativePath, objects[j].RelativePath) < 0
	})
}

func TestTwoWaySyncDirUnicodeAzurePairs(t *testing.T) {
	for _, pair := range []common.FromTo{
		common.EFromTo.BlobBlob(), common.EFromTo.BlobFSBlobFS(),
	} {
		for _, mirror := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/mirror=%t", pair, mirror), func(t *testing.T) {
				compare := referenceBlobNameCompare
				if pair == common.EFromTo.BlobFSBlobFS() {
					compare = referenceHNSNameCompare
				}
				var source, destination []StoredObject
				for _, name := range []string{
					"ascii.txt", "leaf/x\ud7ffy.txt", "leaf/x\uff21y.txt",
					"leaf/x\ufeffy.txt", "leaf/x\U0001f600y.txt",
					"chars/#\ufeff/#\ufeff/f.txt", "chars/#\U0001f600/f.txt",
					"\u00e9.txt", "e\u0301.txt",
				} {
					source = append(source, mjTestFile(name))
					destination = append(destination, mjTestFile(name))
				}
				sourceOnly := "leaf/x\U00010000-new.txt"
				changed := "leaf/x\U0001f601-changed.txt"
				extra := "leaf/x\ufeff-extra.txt"
				source = append(source, mjTestFile(sourceOnly), mjTestFile(changed))
				old := mjTestFile(changed)
				old.LastModifiedTime = old.LastModifiedTime.Add(-time.Hour)
				destination = append(destination, old, mjTestFile(extra))
				folders := []string{"h2", "h2 ", "h2!", "h2%41", "h2-4.2", "h2\ufeff", "h2\U0001f600", "h2\U0001f600-1", "h2\U0001f600\ufeff"}
				for _, name := range folders {
					source = append(source, mjTestVirtualFolder(name))
					destination = append(destination, mjTestVirtualFolder(name))
				}
				source = append(source, mjTestVirtualFolder("only\U0001f600"))
				destination = append(destination, mjTestVirtualFolder("only\ufeff"))
				sortUnicodeTestObjects(source, compare)
				sortUnicodeTestObjects(destination, compare)

				var deleted []string
				var mu sync.Mutex
				enumerator, scheduledTransferSources := newMergeJoinRecordingEnumerator(&deleted, &mu)
				args := &SyncJob{FromTo: pair, DeleteDestination: common.EDeleteDestination.False()}
				if mirror {
					args.DeleteDestination = common.EDeleteDestination.True()
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				subDirs, err := (&syncRun{}).mergeJoinTwoWaySyncDir(ctx, cancel, enumerator, args, "",
					&fakeMergeJoinTraverser{objects: source}, &fakeMergeJoinTraverser{objects: destination}, true)
				require.NoError(t, err)
				require.ElementsMatch(t, []string{sourceOnly, changed}, scheduledTransferSources())
				if mirror {
					require.ElementsMatch(t, []string{extra, "only\ufeff/"}, deleted)
				} else {
					require.Empty(t, deleted)
				}
				require.Len(t, subDirs, len(folders)+1)
				for i, dir := range subDirs {
					require.Equal(t, dir.RelativePath != "/only\U0001f600/", dir.isPresentAtDestination)
					if i > 0 {
						require.Less(t, compare(subDirs[i-1].RelativePath, dir.RelativePath), 0)
					}
				}

				deleted = nil
				enumerator, scheduledTransferSources = newMergeJoinRecordingEnumerator(&deleted, &mu)
				destination = append([]StoredObject(nil), source...)
				sortUnicodeTestObjects(destination, compare)
				ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, err = (&syncRun{}).mergeJoinTwoWaySyncDir(ctx, cancel, enumerator, args, "",
					&fakeMergeJoinTraverser{objects: source}, &fakeMergeJoinTraverser{objects: destination}, true)
				require.NoError(t, err)
				require.Empty(t, scheduledTransferSources(), "rerunning a completed sync must be a no-op")
				require.Empty(t, deleted)
			})
		}
	}
}

func TestStreamingMergeJoinSameNamespaceGate(t *testing.T) {
	for _, pair := range []common.FromTo{
		common.EFromTo.BlobBlob(), common.EFromTo.BlobFSBlobFS(),
		common.EFromTo.BlobBlobFS(), common.EFromTo.BlobFSBlob(),
		common.EFromTo.S3Blob(), common.EFromTo.FileFile(), common.EFromTo.LocalBlob(),
	} {
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/enabled=%t", pair, enabled), func(t *testing.T) {
				args := &SyncJob{FromTo: pair, UseStreamingMergeJoin: enabled}
				want := enabled && (pair == common.EFromTo.BlobBlob() || pair == common.EFromTo.BlobFSBlobFS())
				require.Equal(t, want, useStreamingMergeJoin(args))
			})
		}
	}
}

// Preserve the legacy S3 byte-comparison path; this does not resolve its
// known mismatch with multi-item Azure listings in UTF-16 order.
func TestTwoWaySyncDirS3ComparisonUnchanged(t *testing.T) {
	var deleted []string
	var mu sync.Mutex
	enumerator, scheduledTransferSources := newMergeJoinRecordingEnumerator(&deleted, &mu)
	args := mirrorSyncArgs()
	args.FromTo = common.EFromTo.S3Blob()
	source := &fakeMergeJoinTraverser{objects: []StoredObject{
		mjTestFile("x\ufeff"), mjTestFile("x\U0001f600"),
		mjTestVirtualFolder("d\ufeff"), mjTestVirtualFolder("d\U0001f600"),
	}}
	destination := &fakeMergeJoinTraverser{objects: []StoredObject{
		mjTestFile("x\U0001f600"), mjTestVirtualFolder("d\U0001f600"),
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dirs, err := (&syncRun{}).mergeJoinTwoWaySyncDir(ctx, cancel, enumerator, args, "", source, destination, true)
	require.NoError(t, err)
	require.Empty(t, deleted)
	require.Equal(t, []string{"x\ufeff"}, scheduledTransferSources())
	require.Len(t, dirs, 2)
	require.Equal(t, "/d\ufeff/", dirs[0].RelativePath)
	require.False(t, dirs[0].isPresentAtDestination)
	require.Equal(t, "/d\U0001f600/", dirs[1].RelativePath)
	require.True(t, dirs[1].isPresentAtDestination)
}

func TestStaticFlatRangeUnicodePageEdgesAndProducer(t *testing.T) {
	for _, pages := range [][][]string{
		{{"leaf/x\U0001f600y.txt", "leaf/x\ufeffy.txt"}},
		{{"leaf/x\U0001f600y.txt"}, {}, {"leaf/x\ufeffy.txt"}},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		listing, _ := newFlatTestListing(t, ctx, pages, "root/", nil)
		traverser := &flatRangeTraverser{blob: listing.traverser, bounds: flatListRange{"l", "m"}}
		sideErr := &twoWaySideErr{}
		folders, files := (&syncRun{}).traverserToTypedChannels(ctx, traverser, nil, "SRC[]", sideErr, false, compareFNSNames)
		gotFolders, gotFiles := drainTypedChannelsForTest(folders, files)
		cancel()
		require.NoError(t, sideErr.get())
		require.Empty(t, gotFolders)
		require.Equal(t, []string{"leaf/x\U0001f600y.txt", "leaf/x\ufeffy.txt"}, gotFiles)
	}
}
