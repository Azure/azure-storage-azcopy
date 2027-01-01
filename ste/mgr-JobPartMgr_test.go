// Copyright © 2017 Microsoft <wastore@microsoft.com>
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

package ste

import (
	"context"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type selectionCompletionJobMgr struct {
	IJobMgr
	entered chan struct{}
	release chan struct{}
}

type manifestCompletionPart struct{ IJobPartMgr }

func (manifestCompletionPart) SendXferDoneMsg(xferDoneMsg)                     {}
func (manifestCompletionPart) ReportTransferDone(common.TransferStatus) uint32 { return 1 }

func TestManifestCompletionCountsOnlySuccessfulData(t *testing.T) {
	s := &common.ManifestStats{Started: time.Now()}
	for _, item := range []struct {
		kind   common.EntityType
		size   int64
		status common.TransferStatus
	}{
		{common.EEntityType.File(), 1024, common.ETransferStatus.Success()},
		{common.EEntityType.File(), 0, common.ETransferStatus.Success()},
		{common.EEntityType.FileProperties(), 200, common.ETransferStatus.Success()},
		{common.EEntityType.Folder(), 4096, common.ETransferStatus.Success()},
		{common.EEntityType.File(), 1024, common.ETransferStatus.Failed()},
		{common.EEntityType.File(), 1024, common.ETransferStatus.SkippedEntityAlreadyExists()},
	} {
		part := &JobPartPlanTransfer{}
		part.SetTransferStatus(item.status, true)
		tm := jobPartTransferMgr{jobPartMgr: manifestCompletionPart{}, manifestStats: s, jobPartPlanTransfer: part,
			transferInfo: &TransferInfo{EntityType: item.kind, SourceSize: item.size}, cancel: func() {}}
		tm.ReportTransferDone()
	}
	require.EqualValues(t, 2, s.FilesDone.Load())
	require.EqualValues(t, 1024, s.BytesDone.Load())
	require.EqualValues(t, 1, s.MetadataDone.Load())
	require.EqualValues(t, 1, s.DirsDone.Load())
}

func (m *selectionCompletionJobMgr) ReportJobPartDone(jobPartProgressInfo) {
	close(m.entered)
	<-m.release
}

func (*selectionCompletionJobMgr) Log(common.LogLevel, string) {}

func TestSelectionTransferCompletionWaitsForRuntimeEpilog(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "part")
	require.NoError(t, err)
	defer file.Close()
	size := int64(unsafe.Sizeof(JobPartPlanHeader{}))
	require.NoError(t, file.Truncate(size))
	mapped, err := common.NewMMF(file, true, 0, size)
	require.NoError(t, err)
	defer mapped.Unmap()
	manager := &selectionCompletionJobMgr{entered: make(chan struct{}), release: make(chan struct{})}
	part := &jobPartMgr{jobMgr: manager, planMMF: (*JobPartPlanMMF)(mapped)}
	part.Plan().NumTransfers = 1
	part.Plan().SetJobPartStatus(common.EJobStatus.Completed())
	atomic.StoreUint32(&part.atomicSchedulingDone, 1)
	require.False(t, part.TransfersComplete(), "persisted completion is not runtime completion")

	done := make(chan struct{})
	var release sync.Once
	defer func() {
		release.Do(func() { close(manager.release) })
		<-done
	}()
	go func() {
		defer close(done)
		part.ReportTransferDone(common.ETransferStatus.Success())
	}()
	<-manager.entered
	require.False(t, part.TransfersComplete(), "the last epilog is still using the plan")
	release.Do(func() { close(manager.release) })
	<-done
	require.True(t, part.TransfersComplete())
	atomic.StoreUint32(&part.atomicSchedulingDone, 0)
	require.False(t, part.TransfersComplete(), "scheduling must also have returned")
}

type selectionQuietLogger struct{ common.ILoggerResetable }

func (selectionQuietLogger) ShouldLog(common.LogLevel) bool { return false }
func (selectionQuietLogger) Log(common.LogLevel, string)    {}

type selectionQuietChunkLogger struct{ common.ChunkStatusLoggerCloser }

func (selectionQuietChunkLogger) FlushLog() {}

func TestSelectionCancellationDoesNotCompleteAPartOrCloseTransferReports(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "part")
	require.NoError(t, err)
	defer file.Close()
	size := int64(unsafe.Sizeof(JobPartPlanHeader{}))
	require.NoError(t, file.Truncate(size))
	mapped, err := common.NewMMF(file, true, 0, size)
	require.NoError(t, err)
	defer mapped.Unmap()
	part := &jobPartMgr{planMMF: (*JobPartPlanMMF)(mapped)}
	part.Plan().SetJobStatus(common.EJobStatus.Cancelling())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := &jobMgr{
		ctx: ctx, cancel: cancel, jobPartMgrs: newJobPartToJobPartMgr(),
		jobPartProgress: make(chan jobPartProgressInfo), reportCancelCh: make(chan struct{}, 1), partReporterDone: make(chan struct{}),
		logger: selectionQuietLogger{}, chunkStatusLogger: selectionQuietChunkLogger{},
		jstm: &jobStatusManager{
			xferDone: make(chan xferDoneMsg, 1), xferDoneDrained: make(chan struct{}),
			statusMgrDone: make(chan struct{}), listReq: make(chan struct{}), respChan: make(chan common.ListJobSummaryResponse),
		},
	}
	manager.jobPartMgrs.Set(0, part)
	manager.jobPartMgrs.Set(1, part)
	go manager.handleStatusUpdateMessage()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		manager.reportJobPartDoneHandler()
	}()
	defer func() {
		manager.reportCancelCh <- struct{}{}
		select {
		case <-stopped:
			require.True(t, manager.statusMgrClosed(), "cleanup left the incomplete job's status reporter running")
		case <-time.After(time.Second):
			t.Error("part reporter did not stop")
		}
	}()
	manager.Cancel()
	reported := make(chan struct{})
	manager.ReportJobPartDone(jobPartProgressInfo{completionChan: reported})
	select {
	case <-reported:
	case <-time.After(time.Second):
		t.Fatal("cancellation prevented the remaining part from reporting")
	}
	require.Equal(t, uint32(1), atomic.LoadUint32(&manager.partsDone), "cancellation is not a completed part")
	manager.SendXferDoneMsg(xferDoneMsg{TransferStatus: common.ETransferStatus.Success()})
	require.Eventually(t, func() bool {
		return manager.ListJobSummary().TransfersCompleted == 1
	}, time.Second, time.Millisecond, "incomplete enumeration must still accept transfer epilogs")
}

type selectionFlushedLogger struct {
	selectionQuietChunkLogger
	done chan struct{}
	once sync.Once
}

func (l *selectionFlushedLogger) FlushLog() { l.once.Do(func() { close(l.done) }) }

func TestSelectionDrainedFinalCancellationAndReporterRetirement(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "part")
	require.NoError(t, err)
	defer file.Close()
	size := int64(unsafe.Sizeof(JobPartPlanHeader{}))
	require.NoError(t, file.Truncate(size))
	mapped, err := common.NewMMF(file, true, 0, size)
	require.NoError(t, err)
	defer mapped.Unmap()
	part := &jobPartMgr{planMMF: (*JobPartPlanMMF)(mapped)}
	part.Plan().SetJobStatus(common.EJobStatus.Paused())
	atomic.StoreUint32(&part.atomicSchedulingDone, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	flushed := &selectionFlushedLogger{done: make(chan struct{})}
	manager := &jobMgr{ctx: ctx, cancel: cancel, jobPartMgrs: newJobPartToJobPartMgr(),
		jobPartProgress: make(chan jobPartProgressInfo), reportCancelCh: make(chan struct{}, 1), partReporterDone: make(chan struct{}),
		logger: selectionQuietLogger{}, chunkStatusLogger: flushed,
		jstm: &jobStatusManager{xferDone: make(chan xferDoneMsg, 1), xferDoneDrained: make(chan struct{}),
			statusMgrDone: make(chan struct{}), listReq: make(chan struct{}), respChan: make(chan common.ListJobSummaryResponse)},
	}
	manager.jobPartMgrs.Set(0, part)
	atomic.StoreInt32(&manager.atomicFinalPartOrderedIndicator, 1)
	go manager.handleStatusUpdateMessage()
	go manager.reportJobPartDoneHandler()
	manager.ReportJobPartDone(jobPartProgressInfo{})
	<-flushed.done
	part.Plan().SetJobStatus(common.EJobStatus.Cancelling())
	manager.Cancel()
	require.Eventually(t, func() bool { return part.Plan().JobStatus() == common.EJobStatus.Cancelled() },
		time.Second, time.Millisecond)
	interrupted, stop := context.WithCancel(context.Background())
	stop()
	require.ErrorIs(t, manager.StopTransferReporting(interrupted), context.Canceled)
	require.NoError(t, manager.StopTransferReporting(context.Background()))
	finished := make(chan struct{})
	go func() { manager.Cancel(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("cancel sent to a stopped reporter")
	}
}

func TestInferContentType(t *testing.T) {
	a := assert.New(t)
	// Arrange
	partMgr := jobPartMgr{}

	// the goal is to make sure content type detection at least works for static websites
	testCases := map[string]string{
		"/usr/foo/bla.txt":             "text/plain",
		"/usr/foo/bla.html":            "text/html",
		"/usr/foo/bla.css":             "text/css",
		"/usr/foo/bla.js":              "application/javascript",
		"/usr/foo/bla.json":            "application/json",
		"/usr/foo/bla.jpeg":            "image/jpeg",
		"/usr/foo/bla.png":             "image/png",
		"/usr/foo/bla.multiple.dot.js": "application/javascript",
		"/usr/foo/no/extension":        "application/octet-stream",
		"/usr/foo/bla.HTML":            "text/html",
	}

	// Action & Assert
	for testPath, expectedType := range testCases {
		contentType := partMgr.inferContentType(testPath, make([]byte, 5))

		// make sure the inferred type is correct
		// we use Contains to check because charset is also in contentType
		a.True(strings.Contains(contentType, expectedType))
	}
}
