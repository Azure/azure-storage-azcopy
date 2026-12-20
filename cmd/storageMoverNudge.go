// Copyright © Microsoft <wastore@microsoft.com>
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

package cmd

import (
	"fmt"
	"strings"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// storageMoverNudge tells users who move a lot of data in a scenario Azure Storage Mover also covers that Storage
// Mover offers a fully managed migration experience. It mirrors the Storage Mover note on the AzCopy Learn page,
// which recommends Storage Mover for migrations of more than 1 TB.
//
// The note is shown after the job summary only when all of these hold:
//   - the source/destination pair is one Storage Mover supports (storageMoverCoverage);
//   - every flag the user set is one Storage Mover can honour, or doesn't change what is moved
//     (storageMoverCompatibleFlags), so we never suggest a tool that can't reproduce the command;
//   - the job moved more than storageMoverNudgeMinBytes;
//   - output is text at the default output level;
//   - AZCOPY_STORAGE_MOVER_NUDGE isn't set to false.
type storageMoverNudge struct {
	eligible bool
}

const (
	storageMoverNudgeLink = "https://aka.ms/migratemydata"

	// storageMoverNudgeMinBytes is 1 TB, the size above which the Learn page recommends Storage Mover.
	storageMoverNudgeMinBytes = 1_000_000_000_000
)

// storageMoverCoverage lists the AzCopy source/destination pairs whose Storage Mover equivalent is generally
// available (https://learn.microsoft.com/azure/storage-mover/service-overview#supported-sources-and-targets).
// Preview-only paths (Google Cloud Storage, Azure Files to Azure Files) are left out.
//
// AzCopy represents any local path as Local, including a mounted SMB or NFS share, which is what a Storage Mover
// agent migrates, so local uploads to Blob Storage and Azure Files count as covered.
var storageMoverCoverage = map[common.FromTo]bool{
	common.EFromTo.LocalBlob():    true, // SMB or NFS share to a blob container
	common.EFromTo.LocalBlobFS():  true, // SMB or NFS share to an HNS (ADLS Gen2) container
	common.EFromTo.LocalFile():    true, // SMB share to an SMB Azure file share
	common.EFromTo.LocalFileNFS(): true, // NFS share to an NFS Azure file share
	common.EFromTo.S3Blob():       true, // Amazon S3 to a blob container
	common.EFromTo.BlobBlob():     true, // blob container to blob container, across accounts, subscriptions or tenants
	common.EFromTo.BlobFSBlobFS(): true,
	common.EFromTo.BlobBlobFS():   true,
	common.EFromTo.BlobFSBlob():   true,
}

// storageMoverCompatibleFlags are the flags whose intent Storage Mover can reproduce, plus flags that only affect
// output, logging or performance rather than which data lands at the destination. Any other flag suppresses the
// nudge: missing an opportunity is better than suggesting a tool that can't honour the command.
var storageMoverCompatibleFlags = map[string]bool{
	// Migration semantics Storage Mover supports.
	"recursive":                true, // Storage Mover always migrates the whole folder tree
	"from-to":                  true, // only disambiguates the pair, which is already checked
	"overwrite":                true, // Storage Mover has merge and mirror copy modes
	"delete-destination":       true, // sync: the mirror copy mode
	"put-md5":                  true,
	"check-md5":                true,
	"preserve-info":            true, // timestamps and attributes
	"preserve-smb-info":        true,
	"preserve-permissions":     true, // ACLs
	"preserve-smb-permissions": true,

	// Output, logging and performance only.
	"output-type":                true,
	"output-level":               true,
	"log-level":                  true,
	"cap-mbps":                   true,
	"block-size-mb":              true,
	"put-blob-size-mb":           true,
	"skip-version-check":         true,
	"check-version":              true,
	"disable-telemetry":          true,
	"trusted-microsoft-suffixes": true,
}

// newStorageMoverNudge decides, before the job starts, whether the job is a candidate for the nudge. Dry runs aren't.
func newStorageMoverNudge(cmd *cobra.Command, fromTo common.FromTo, dryRun bool) storageMoverNudge {
	if dryRun || !storageMoverNudgeEnabled() {
		return storageMoverNudge{}
	}
	eligible, reason := evaluateStorageMoverOpportunity(cmd, fromTo)
	if !eligible && common.AzcopyCurrentJobLogger != nil {
		common.AzcopyCurrentJobLogger.Log(common.LogDebug, "Storage Mover note not applicable: "+reason)
	}
	return storageMoverNudge{eligible: eligible}
}

// summarySuffix returns the note to append to the text job summary, or "" when it doesn't apply.
func (n storageMoverNudge) summarySuffix(bytesTransferred uint64, level OutputVerbosity) string {
	if !n.eligible || bytesTransferred <= storageMoverNudgeMinBytes || level != EOutputVerbosity.Default() {
		return ""
	}
	return "\n" + storageMoverNudgeMessage(bytesTransferred) + "\n"
}

func evaluateStorageMoverOpportunity(cmd *cobra.Command, fromTo common.FromTo) (eligible bool, reason string) {
	if !storageMoverCoverage[fromTo] {
		return false, "pair-not-covered:" + fromTo.String()
	}
	if incompatible := incompatibleFlagsUsed(cmd); len(incompatible) > 0 {
		return false, "incompatible-flags:" + strings.Join(incompatible, ",")
	}
	return true, ""
}

func incompatibleFlagsUsed(cmd *cobra.Command) []string {
	var incompatible []string
	cmd.Flags().Visit(func(f *pflag.Flag) {
		if !storageMoverCompatibleFlags[f.Name] {
			incompatible = append(incompatible, f.Name)
		}
	})
	return incompatible
}

func storageMoverNudgeEnabled() bool {
	v := strings.TrimSpace(common.GetEnvironmentVariable(common.EEnvironmentVariable.StorageMoverNudge()))
	return !(strings.EqualFold(v, "false") || v == "0")
}

func storageMoverNudgeMessage(bytesTransferred uint64) string {
	return fmt.Sprintf("INFO: This job moved %.1f TB. For migrations of more than 1 TB, Azure Storage Mover provides a "+
		"fully managed experience with planning, scheduling, incremental copies and monitoring: %s\n"+
		"INFO: To hide this note, set %s=false.",
		float64(bytesTransferred)/storageMoverNudgeMinBytes, storageMoverNudgeLink, common.EEnvironmentVariable.StorageMoverNudge().Name)
}
