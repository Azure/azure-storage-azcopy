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

package ste

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-storage-azcopy/v10/common"
)

func TestDualPacer_IopsBurstCapacity(t *testing.T) {
	const target int64 = 5000

	azureFilesPacer := newRateLimitTokenBucketPacer(0, target, azureFilesIopsBurstSeconds)
	defer func() { _ = azureFilesPacer.Close() }()
	if got := azureFilesPacer.iopsBucket.maxTokenCapacity(target); got != target {
		t.Fatalf("Azure Files IOPS capacity: want %d, got %d", target, got)
	}

	defaultPacer := NewRateLimitTokenBucketPacer(0, target)
	defer func() { _ = defaultPacer.Close() }()
	if got, want := defaultPacer.iopsBucket.maxTokenCapacity(target), int64(float32(target)*maxSecondsToOverpopulateBucket); got != want {
		t.Fatalf("default IOPS capacity: want %d, got %d", want, got)
	}
}

// TestDualPacer_AcquireIO_RollsBackIopsOnBandwidthFailure verifies the
// "reserve both or reserve none" guarantee: when the IOPS reservation succeeds
// but the bandwidth reservation fails, the IOP token is returned so the two
// dimensions never drift.
func TestDualPacer_AcquireIO_RollsBackIopsOnBandwidthFailure(t *testing.T) {
	// Bandwidth target is smaller than the requested byte count, so the
	// bandwidth reservation fails immediately (request size > pacer target).
	// The IOPS target is generous, so its reservation succeeds first.
	p := NewRateLimitTokenBucketPacer(1000, 1000)
	defer func() { _ = p.Close() }()

	err := p.AcquireIO(context.Background(), 5000 /* bytes */, 1 /* ops */)
	if err == nil {
		t.Fatal("expected an error when bandwidth reservation exceeds the pacer target")
	}

	// The IOP token that was reserved before the bandwidth failure must have
	// been returned via UndoRequest, leaving the IOPS dimension at zero issued.
	if issued := p.iopsBucket.GetTotalTraffic(); issued != 0 {
		t.Fatalf("expected IOPS reservation to be rolled back (0 issued), got %d", issued)
	}
}

// TestDualPacer_AcquireIO_BothDimensionsCharged verifies that a successful
// AcquireIO charges both the bandwidth and IOPS buckets.
func TestDualPacer_AcquireIO_BothDimensionsCharged(t *testing.T) {
	p := NewRateLimitTokenBucketPacer(1024*1024, 1000)
	defer func() { _ = p.Close() }()

	if err := p.AcquireIO(context.Background(), 100 /* bytes */, 1 /* ops */); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := p.GetTotalTraffic(); got != 100 {
		t.Fatalf("bandwidth dimension: want 100 bytes issued, got %d", got)
	}
	if got := p.iopsBucket.GetTotalTraffic(); got != 1 {
		t.Fatalf("IOPS dimension: want 1 op issued, got %d", got)
	}
}

// TestDualPacer_AcquireIO_UnlimitedIopsWhenZero verifies that a zero IOPS rate
// makes the IOPS dimension unlimited (a plain bandwidth cap), matching the
// null-pacer semantics.
func TestDualPacer_AcquireIO_UnlimitedIopsWhenZero(t *testing.T) {
	p := NewRateLimitTokenBucketPacer(1024*1024, 0 /* unlimited IOPS */)
	defer func() { _ = p.Close() }()

	// A huge op count must still be admitted because IOPS is unlimited.
	if err := p.AcquireIO(context.Background(), 100, 1_000_000); err != nil {
		t.Fatalf("unexpected error with unlimited IOPS: %v", err)
	}
}

// TestDualPacer_AcquireIO_MetadataOpChargesIopsOnly verifies that a zero-byte
// metadata operation charges only the IOPS dimension.
func TestDualPacer_AcquireIO_MetadataOpChargesIopsOnly(t *testing.T) {
	p := NewRateLimitTokenBucketPacer(1024*1024, 1000)
	defer func() { _ = p.Close() }()

	if err := p.AcquireIO(context.Background(), 0 /* bytes */, 1 /* ops */); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := p.GetTotalTraffic(); got != 0 {
		t.Fatalf("bandwidth dimension: want 0 bytes issued for a metadata op, got %d", got)
	}
	if got := p.iopsBucket.GetTotalTraffic(); got != 1 {
		t.Fatalf("IOPS dimension: want 1 op issued, got %d", got)
	}
}

// TestDualPacer_AcquireIO_DataOpChargesBandwidthOnly verifies that a zero-op
// data body charges only the bandwidth dimension.
func TestDualPacer_AcquireIO_DataOpChargesBandwidthOnly(t *testing.T) {
	p := NewRateLimitTokenBucketPacer(1024*1024, 1000)
	defer func() { _ = p.Close() }()

	if err := p.AcquireIO(context.Background(), 100 /* bytes */, 0 /* ops */); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := p.GetTotalTraffic(); got != 100 {
		t.Fatalf("bandwidth dimension: want 100 bytes issued, got %d", got)
	}
	if got := p.iopsBucket.GetTotalTraffic(); got != 0 {
		t.Fatalf("IOPS dimension: want 0 ops issued, got %d", got)
	}
}

// TestShareScopedPacer_ChargesBothBandwidthAndIops verifies that a successful
// AcquireIO charges the global bandwidth pacer and the per-share IOPS pacer.
func TestShareScopedPacer_ChargesBothBandwidthAndIops(t *testing.T) {
	global := NewTokenBucketPacer(1024*1024, 0)
	defer func() { _ = global.Close() }()
	sharePacer := NewRateLimitTokenBucketPacer(0, 0) // unlimited per-share dims
	defer func() { _ = sharePacer.Close() }()

	scoped := newShareScopedPacer(global, sharePacer).(*shareScopedPacer)

	if err := scoped.AcquireIO(context.Background(), 100, 1); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := global.GetTotalTraffic(); got != 100 {
		t.Fatalf("global bandwidth: want 100 bytes, got %d", got)
	}
	if got := sharePacer.iopsBucket.GetTotalTraffic(); got != 1 {
		t.Fatalf("per-share IOPS: want 1 op, got %d", got)
	}
}

// TestShareScopedPacer_EnforcesGlobalCap verifies the global --cap-mbps pacer
// still rejects an over-cap request, and that the per-share IOPS bucket is not
// charged when the global reservation fails first.
func TestShareScopedPacer_EnforcesGlobalCap(t *testing.T) {
	global := NewTokenBucketPacer(1000, 0) // tiny cap
	defer func() { _ = global.Close() }()
	sharePacer := NewRateLimitTokenBucketPacer(0, 0)
	defer func() { _ = sharePacer.Close() }()

	scoped := newShareScopedPacer(global, sharePacer).(*shareScopedPacer)

	if err := scoped.AcquireIO(context.Background(), 5000 /* > cap */, 1); err == nil {
		t.Fatal("expected global cap to reject an over-cap request")
	}
	if got := sharePacer.iopsBucket.GetTotalTraffic(); got != 0 {
		t.Fatalf("per-share IOPS must not be charged when global cap fails first, got %d", got)
	}
}

// TestShareScopedPacer_NilShareReturnsGlobal verifies the wrapper is a no-op
// (returns the global pacer unchanged) when there is no share control.
func TestShareScopedPacer_NilShareReturnsGlobal(t *testing.T) {
	global := NewTokenBucketPacer(1000, 0)
	defer func() { _ = global.Close() }()
	if p := newShareScopedPacer(global, nil); p != pacer(global) {
		t.Fatal("expected the global pacer to be returned unchanged when share is nil")
	}
}

func TestRateLimitObservationPolicyCountsEachRetryOnce(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("x-ms-error-code", "ServerBusy")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, `<Error><Code>ServerBusy</Code><Message>Ingress is over the account limit.</Message></Error>`)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	accounting := common.NewRateLimitAccounting()
	ctx := common.WithRateLimitAccounting(context.Background(), accounting)
	ctx, err := common.WithRateLimitAttempt(ctx, common.RateLimitAttemptMetadata{
		Endpoint:     "target.blob.core.windows.net",
		Side:         common.RateLimitTarget,
		TrafficClass: common.RateLimitCopy,
		Path:         common.RateLimitClientSideCopy,
		Operation:    "StageBlock",
		Bytes:        1024,
		Ops:          1,
	}, common.RateLimitClassificationContext{
		Side:     common.RateLimitTarget,
		Provider: common.RateLimitProviderAzureBlob,
	})
	if err != nil {
		t.Fatal(err)
	}

	options := policy.ClientOptions{
		Transport: http.DefaultClient,
		Retry: policy.RetryOptions{
			MaxRetries:    1,
			RetryDelay:    time.Millisecond,
			MaxRetryDelay: time.Millisecond,
		},
	}
	pipeline := runtime.NewPipeline("", "", runtime.PipelineOptions{
		PerRetry: []policy.Policy{newRateLimitObservationPolicy()},
	}, &options)
	request, err := runtime.NewRequest(ctx, http.MethodPut, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pipeline.Do(request); err != nil {
		t.Fatal(err)
	}
	if got := requests.Load(); got != 2 {
		t.Fatalf("HTTP attempts: got %d, want 2", got)
	}

	snapshot := accounting.ResponseSnapshot()
	bandwidthKey := common.RateLimitStreamKey{
		Endpoint:     "target.blob.core.windows.net",
		Side:         common.RateLimitTarget,
		TrafficClass: common.RateLimitCopy,
		Path:         common.RateLimitClientSideCopy,
		Dimension:    common.RateLimitBandwidth,
	}
	if got, want := snapshot[bandwidthKey], (common.RateLimitResponseCounts{Responses: 2, Successes: 1, Throttles: 1}); got != want {
		t.Fatalf("bandwidth response counts: got %+v, want %+v", got, want)
	}
	work := accounting.WorkSnapshot()
	bandwidthWorkKey := common.RateLimitWorkKey{
		Endpoint:     "target.blob.core.windows.net",
		Side:         common.RateLimitTarget,
		TrafficClass: common.RateLimitCopy,
		Path:         common.RateLimitClientSideCopy,
		Dimension:    common.RateLimitWorkBandwidth,
	}
	if got, want := work[bandwidthWorkKey], (common.RateLimitWorkCounts{OfferedUnits: 2048, GoodputUnits: 1024}); got != want {
		t.Fatalf("bandwidth work: got %+v, want %+v", got, want)
	}
	opsWorkKey := bandwidthWorkKey
	opsWorkKey.Dimension = common.RateLimitWorkOps
	if got, want := work[opsWorkKey], (common.RateLimitWorkCounts{OfferedUnits: 2, GoodputUnits: 1}); got != want {
		t.Fatalf("ops work: got %+v, want %+v", got, want)
	}
}

type rateLimitAttemptInfoStub struct {
	IJobPartTransferMgr
	info *TransferInfo
}

func (s rateLimitAttemptInfoStub) Info() *TransferInfo { return s.info }

func TestAzureFilesRateLimitAttemptUsesShareScopedIdentities(t *testing.T) {
	accounting := common.NewRateLimitAccounting()
	jptm := rateLimitAttemptInfoStub{info: &TransferInfo{
		Source:      "https://src.file.core.windows.net/srcshare/source?sig=source-secret",
		Destination: "https://dst.file.core.windows.net/dstshare/destination?sig=destination-secret",
	}}
	ctx := common.WithRateLimitAccounting(context.Background(), accounting)
	ctx = withAzureFilesRateLimitAttempt(ctx, jptm, "UploadRangeFromURL", common.RateLimitServerSideCopy, 1024)

	gotAccounting, metadata, classification, ok := common.RateLimitAttemptFromContext(ctx)
	if !ok || gotAccounting != accounting {
		t.Fatal("Azure Files attempt metadata was not attached to the job accounting context")
	}
	if metadata.Endpoint != "dst.file.core.windows.net/dstshare" ||
		metadata.SourceEndpoint != "src.file.core.windows.net/srcshare" {
		t.Fatalf("unexpected share identities: destination=%q source=%q", metadata.Endpoint, metadata.SourceEndpoint)
	}
	if metadata.Operation != "UploadRangeFromURL" || metadata.Path != common.RateLimitServerSideCopy ||
		metadata.Bytes != 1024 || metadata.Ops != 1 {
		t.Fatalf("unexpected attempt metadata: %+v", metadata)
	}
	if classification.Provider != common.RateLimitProviderAzureFiles ||
		classification.SourceProvider != common.RateLimitProviderAzureFiles {
		t.Fatalf("unexpected provider classification context: %+v", classification)
	}
}
