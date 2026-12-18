package azcopy

import (
	"context"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/traverser"
	"github.com/stretchr/testify/assert"
)

func TestValidateProtocolCompatibility(t *testing.T) {
	a := assert.New(t)
	t.Skip("Bug 38823843: All of these test cases fail with \"panic: runtime error: invalid memory address or nil pointer dereference [recovered, repanicked]\"")
	ctx := context.Background()

	testCases := []struct {
		name           string
		fromTo         common.FromTo
		shouldValidate bool
		description    string
	}{
		{
			name:           "S3ToBlob",
			fromTo:         common.EFromTo.S3Blob(),
			shouldValidate: false,
			description:    "S3 to Blob should not validate (neither side is File)",
		},
		{
			name:           "GCPToBlob",
			fromTo:         common.EFromTo.GCPBlob(),
			shouldValidate: false,
			description:    "GCP to Blob should not validate (neither side is File)",
		},
		{
			name:           "LocalToBlob",
			fromTo:         common.EFromTo.LocalBlob(),
			shouldValidate: false,
			description:    "Local to Blob should not validate (neither side is File)",
		},
		{
			name:           "BlobToLocal",
			fromTo:         common.EFromTo.BlobLocal(),
			shouldValidate: false,
			description:    "Blob to Local should not validate (neither side is File)",
		},
		{
			name:           "BlobToBlob",
			fromTo:         common.EFromTo.BlobBlob(),
			shouldValidate: false,
			description:    "Blob to Blob should not validate (neither side is File)",
		},
		{
			name:           "LocalToBlobFS",
			fromTo:         common.EFromTo.LocalBlobFS(),
			shouldValidate: false,
			description:    "Local to BlobFS should not validate (neither side is File)",
		},
		{
			name:           "LocalToFile",
			fromTo:         common.EFromTo.LocalFile(),
			shouldValidate: true,
			description:    "Local to File should validate (destination is File)",
		},
		{
			name:           "FileToLocal",
			fromTo:         common.EFromTo.FileLocal(),
			shouldValidate: true,
			description:    "File to Local should validate (source is File)",
		},
		{
			name:           "LocalToFileNFS",
			fromTo:         common.EFromTo.LocalFileNFS(),
			shouldValidate: true,
			description:    "Local to FileNFS should validate (destination is FileNFS)",
		},
		{
			name:           "FileNFSToLocal",
			fromTo:         common.EFromTo.FileNFSLocal(),
			shouldValidate: true,
			description:    "FileNFS to Local should validate (source is FileNFS)",
		},
		{
			name:           "FileToFile",
			fromTo:         common.EFromTo.FileFile(),
			shouldValidate: true,
			description:    "File to File should validate (both sides are File)",
		},
		{
			name:           "FileNFSToFileNFS",
			fromTo:         common.EFromTo.FileNFSFileNFS(),
			shouldValidate: true,
			description:    "FileNFS to FileNFS should validate (both sides are FileNFS)",
		},
		{
			name:           "FileToBlob",
			fromTo:         common.EFromTo.FileBlob(),
			shouldValidate: true,
			description:    "File to Blob should validate (source is File)",
		},
		{
			name:           "BlobToFile",
			fromTo:         common.EFromTo.BlobFile(),
			shouldValidate: true,
			description:    "Blob to File should validate (destination is File)",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Create dummy resource strings
			src := common.ResourceString{Value: "https://source.example.com/path"}
			dst := common.ResourceString{Value: "https://dest.example.com/path"}

			// For non-File transfers, we can pass nil service clients since validation should be skipped
			// For File transfers, we would need proper service clients, but we're testing the conditional logic
			var srcClient, dstClient *common.ServiceClient

			if !tc.shouldValidate {
				// Test that validation is skipped when no File locations are involved
				// This should not panic even with nil service clients
				err := ValidateProtocolCompatibility(ctx, tc.fromTo, src, dst, srcClient, dstClient)
				a.NoError(err, "validateProtocolCompatibility should not fail for %s: %s", tc.name, tc.description)
			} else {
				// For File transfers, we expect the function to attempt validation
				// Since we're passing nil service clients, we expect it to fail gracefully
				// This tests that the conditional logic correctly identifies File transfers
				err := ValidateProtocolCompatibility(ctx, tc.fromTo, src, dst, srcClient, dstClient)
				// We expect an error here because we're passing nil service clients for File transfers
				// The important thing is that it doesn't panic and attempts validation
				if tc.fromTo.From().IsFile() || tc.fromTo.To().IsFile() {
					a.Error(err, "validateProtocolCompatibility should attempt validation for %s and fail with nil clients: %s", tc.name, tc.description)
				}
			}
		})
	}
}

func TestValidateProtocolCompatibility_ConditionalLogic(t *testing.T) {
	a := assert.New(t)
	t.Skip("Bug 38823843: All of these test cases fail with \"panic: runtime error: invalid memory address or nil pointer dereference [recovered, repanicked]\"")
	ctx := context.Background()

	// Test the specific conditional logic
	src := common.ResourceString{Value: "https://source.example.com/path"}
	dst := common.ResourceString{Value: "https://dest.example.com/path"}

	// Test that S3->Blob doesn't call validation (should not panic with nil clients)
	err := ValidateProtocolCompatibility(ctx, common.EFromTo.S3Blob(), src, dst, nil, nil)
	a.NoError(err, "S3->Blob should skip validation and not panic with nil service clients")

	// Test that GCP->Blob doesn't call validation (should not panic with nil clients)
	err = ValidateProtocolCompatibility(ctx, common.EFromTo.GCPBlob(), src, dst, nil, nil)
	a.NoError(err, "GCP->Blob should skip validation and not panic with nil service clients")

	// Test that Local->Blob doesn't call validation (should not panic with nil clients)
	err = ValidateProtocolCompatibility(ctx, common.EFromTo.LocalBlob(), src, dst, nil, nil)
	a.NoError(err, "Local->Blob should skip validation and not panic with nil service clients")
}

func TestValidateBlobTierFilters(t *testing.T) {
	a := assert.New(t)
	archive := []blob.AccessTier{blob.AccessTierArchive}
	hot := []blob.AccessTier{blob.AccessTierHot}

	a.NoError(ValidateBlobTierFilters(nil, nil, common.EFromTo.LocalBlob()))
	for _, fromTo := range []common.FromTo{common.EFromTo.BlobLocal(), common.EFromTo.BlobBlob(), common.EFromTo.BlobFSBlobFS()} {
		a.NoError(ValidateBlobTierFilters(hot, archive, fromTo), fromTo.String())
	}
	for _, fromTo := range []common.FromTo{common.EFromTo.LocalBlob(), common.EFromTo.FileBlob(), common.EFromTo.S3Blob()} {
		a.ErrorContains(ValidateBlobTierFilters(nil, archive, fromTo), "--exclude-blob-tier only applies", fromTo.String())
		a.ErrorContains(ValidateBlobTierFilters(hot, nil, fromTo), "--include-blob-tier only applies", fromTo.String())
		a.ErrorContains(ValidateBlobTierFilters(hot, archive, fromTo), "--include-blob-tier and --exclude-blob-tier only apply", fromTo.String())
	}
}

func TestArchivedSourceWarner(t *testing.T) {
	a := assert.New(t)
	var warnings []string
	hooks := common.NewJobUIHooks()
	hooks.Warn = func(msg string) { warnings = append(warnings, msg) }
	previous := common.GetLifecycleMgr()
	common.SetUIHooks(hooks)
	t.Cleanup(func() { common.SetUIHooks(previous) })

	(&archivedSourceWarner{}).report()
	a.Empty(warnings, "no archived blobs, no warning")

	warner := &archivedSourceWarner{}
	processed := 0
	process := warner.wrap(func(traverser.StoredObject) error { processed++; return nil })
	for _, object := range []traverser.StoredObject{
		{EntityType: common.EEntityType.File(), BlobAccessTier: blob.AccessTierHot},
		{EntityType: common.EEntityType.File(), BlobAccessTier: blob.AccessTierArchive},
		{EntityType: common.EEntityType.File(), BlobAccessTier: "archive"},
		{EntityType: common.EEntityType.Folder(), BlobAccessTier: blob.AccessTierArchive},
	} {
		a.NoError(process(object))
	}

	a.Equal(4, processed, "every object is still scheduled")
	a.Equal([]string{archivedSourceWarning}, warnings, "warns once, on the first archived blob")
	warner.report()
	a.Len(warnings, 2)
	a.Contains(warnings[1], "2 scheduled source blob(s) are in the Archive tier")

	// --include-blob-tier with Archive warns up front, and not again with the --exclude-blob-tier suggestion.
	warnings = nil
	newArchivedSourceWarner([]blob.AccessTier{blob.AccessTierHot})
	a.Empty(warnings, "no warning until an archived blob is seen")
	warner = newArchivedSourceWarner([]blob.AccessTier{blob.AccessTierHot, "archive"})
	a.Equal([]string{archiveIncludedWarning}, warnings)
	a.NoError(warner.wrap(func(traverser.StoredObject) error { return nil })(
		traverser.StoredObject{EntityType: common.EEntityType.File(), BlobAccessTier: blob.AccessTierArchive}))
	a.Len(warnings, 1)
}

func TestKeepDestinationOfFilteredTiers(t *testing.T) {
	a := assert.New(t)
	file := func(path string, tier blob.AccessTier) traverser.StoredObject {
		return traverser.StoredObject{RelativePath: path, EntityType: common.EEntityType.File(), BlobAccessTier: tier}
	}

	for _, tierFilter := range []*traverser.BlobTierFilter{
		traverser.NewBlobTierFilter(nil, []blob.AccessTier{blob.AccessTierArchive}),
		traverser.NewBlobTierFilter([]blob.AccessTier{blob.AccessTierHot}, nil),
	} {
		for _, caseInsensitive := range []bool{false, true} {
			// The destination has an earlier copy of a now-archived blob (a local file, so no tier) and a real extra.
			index := traverser.NewObjectIndexer()
			index.IsDestinationCaseInsensitive = caseInsensitive
			a.NoError(index.Store(file("dir/archived.txt", "")))
			a.NoError(index.Store(file("extra.txt", "")))

			var compared []string
			process := keepDestinationOfFilteredTiers(tierFilter, index, func(object traverser.StoredObject) error {
				compared = append(compared, object.RelativePath)
				return nil
			})

			a.NoError(process(file(common.Iff(caseInsensitive, "DIR/Archived.txt", "dir/archived.txt"), blob.AccessTierArchive)))
			a.NoError(process(file("hot.txt", blob.AccessTierHot)))

			a.Equal([]string{"hot.txt"}, compared)
			// Whatever is left in the index is deleted by --delete-destination.
			a.NotContains(index.IndexMap, "dir/archived.txt")
			a.Contains(index.IndexMap, "extra.txt")
		}
	}
}
