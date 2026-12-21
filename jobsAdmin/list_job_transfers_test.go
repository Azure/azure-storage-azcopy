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

package jobsAdmin

import (
	"fmt"
	"os"
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/ste"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Listing a saved job should not register a job manager that retains every mapped part.
type listingAdmin struct {
	jobsAdmin
	t *testing.T
}

func (a *listingAdmin) ResurrectJob(common.JobID, *common.ServiceClient, *common.ServiceClient, bool, common.JobErrorHandler) bool {
	a.t.Fatal("listing saved transfers should not resurrect the entire job")
	return false
}

func setupListing(t *testing.T) (*listingAdmin, common.JobID) {
	t.Helper()
	oldAdmin, oldFolder := JobsAdmin, common.AzcopyJobPlanFolder
	t.Cleanup(func() { JobsAdmin, common.AzcopyJobPlanFolder = oldAdmin, oldFolder })
	admin := &listingAdmin{jobsAdmin: jobsAdmin{jobIDToJobMgr: newJobIDToJobMgr()}, t: t}
	JobsAdmin, common.AzcopyJobPlanFolder = admin, t.TempDir()
	return admin, common.NewJobID()
}

func writeListingPart(t *testing.T, id common.JobID, part common.PartNumber, transfers ...plannedTransfer) ste.JobPartPlanFileName {
	t.Helper()
	order := common.CopyJobPartOrderRequest{JobID: id, PartNum: part, FromTo: common.EFromTo.LocalBlob()}
	for i, tr := range transfers {
		name := fmt.Sprintf("part%d-%d", part, i)
		order.Transfers.List = append(order.Transfers.List, common.CopyTransfer{
			Source: name, Destination: "copy-" + name, EntityType: tr.entityType,
		})
	}
	file := JobsAdmin.NewJobPartPlanFileName(id, part)
	file.Create(order)
	mmf := file.Map()
	defer mmf.Unmap()
	for i, tr := range transfers {
		entry := mmf.Plan().Transfer(uint32(i))
		entry.SetTransferStatus(tr.status, true)
		entry.SetErrorCode(tr.errorCode, true)
	}
	return file
}

func TestListJobTransfersFromDisk(t *testing.T) {
	_, id := setupListing(t)
	status := common.ETransferStatus
	writeListingPart(t, id, 1,
		plannedTransfer{status: status.Cancelled()},
		plannedTransfer{status: status.Failed(), errorCode: 409})
	writeListingPart(t, id, 0,
		plannedTransfer{status: status.Success()},
		plannedTransfer{status: status.BlobTierFailure(), entityType: common.EEntityType.Folder(), errorCode: 403},
		plannedTransfer{status: status.SkippedEntityAlreadyExists()})

	list := func(filter common.TransferStatus) []common.TransferDetail {
		resp := ListJobTransfers(common.ListJobTransfersRequest{JobID: id, OfStatus: filter})
		require.Empty(t, resp.ErrorMsg)
		assert.Equal(t, id, resp.JobID)
		return resp.Details
	}

	// With no roots, both paths can refer directly to bytes in a mapped plan.
	all := []common.TransferDetail{
		{Src: "part0-0", Dst: "copy-part0-0", TransferStatus: status.Success()},
		{Src: "part0-1", Dst: "copy-part0-1", TransferStatus: status.BlobTierFailure(), IsFolderProperties: true, ErrorCode: 403},
		{Src: "part0-2", Dst: "copy-part0-2", TransferStatus: status.SkippedEntityAlreadyExists()},
		{Src: "part1-0", Dst: "copy-part1-0", TransferStatus: status.Cancelled()},
		{Src: "part1-1", Dst: "copy-part1-1", TransferStatus: status.Failed(), ErrorCode: 409},
	}
	assert.Equal(t, all, list(status.All()))
	assert.Equal(t, all[1:], list(status.Failed()))
	assert.Equal(t, all[3:4], list(status.Cancelled()))
	assert.Equal(t, []common.TransferDetail{}, list(status.Started()))
}

func TestListJobTransfersStopsAtMissingPart(t *testing.T) {
	_, id := setupListing(t)
	req := common.ListJobTransfersRequest{JobID: id, OfStatus: common.ETransferStatus.All()}
	tr := plannedTransfer{status: common.ETransferStatus.Success()}
	// The requested job has only an old schema. A different job has a current plan.
	first := writeListingPart(t, id, 0, tr)
	stale := ste.JobPartPlanFileName(fmt.Sprintf(ste.JobPartPlanFileNameFormat, id.String(), 0, ste.DataSchemaVersion-1))
	require.NoError(t, os.Rename(first.GetJobPartPlanPath(), stale.GetJobPartPlanPath()))
	writeListingPart(t, common.NewJobID(), 0, tr)
	assert.Equal(t, fmt.Sprintf("no job with JobId %v exists", id), ListJobTransfers(req).ErrorMsg)

	writeListingPart(t, id, 0, tr)
	writeListingPart(t, id, 2, tr)
	checkFirstPartOnly := func() {
		t.Helper()
		resp := ListJobTransfers(req)
		require.Empty(t, resp.ErrorMsg)
		require.Len(t, resp.Details, 1)
		assert.Equal(t, "part0-0", resp.Details[0].Src)
	}
	checkFirstPartOnly()
	file := JobsAdmin.NewJobPartPlanFileName(id, 1)
	require.NoError(t, os.WriteFile(file.GetJobPartPlanPath(), nil, 0o600))
	checkFirstPartOnly()
}

type activeListingJob struct {
	ste.IJobMgr
	plan *ste.JobPartPlanHeader
}

func (j activeListingJob) JobPartMgr(n ste.PartNumber) (ste.IJobPartMgr, bool) {
	return planOnlyPartMgr{plan: j.plan}, n == 0
}

func TestListJobTransfersUsesActiveJob(t *testing.T) {
	admin, id := setupListing(t)
	file := writeListingPart(t, common.NewJobID(), 0, plannedTransfer{status: common.ETransferStatus.Started()})
	mmf := file.Map()
	defer mmf.Unmap()
	admin.jobIDToJobMgr.Set(id, activeListingJob{plan: mmf.Plan()})
	req := common.ListJobTransfersRequest{JobID: id, OfStatus: common.ETransferStatus.Started()}
	resp := ListJobTransfers(req)
	require.Empty(t, resp.ErrorMsg)
	require.Len(t, resp.Details, 1)
	mmf.Plan().Transfer(0).SetTransferStatus(common.ETransferStatus.Success(), true)
	assert.Empty(t, ListJobTransfers(req).Details)
}
