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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	minio "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type errorIOPacer struct{ err error }

func (p errorIOPacer) AcquireIO(context.Context, int64, int64) error { return p.err }

func TestAzureFilesDestinationMetadataChargesEachAttempt(t *testing.T) {
	var sent atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sent.Add(1) == 1 && r.Method == http.MethodPut {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	proxyURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	transport := &http.Transport{Proxy: http.ProxyURL(proxyURL)}
	defer transport.CloseIdleConnections()
	pipeline := runtime.NewPipeline("", "", runtime.PipelineOptions{
		PerRetry: []policy.Policy{newAzureFilesThrottlePolicy()},
	}, &policy.ClientOptions{
		Transport: &http.Client{Transport: transport},
		Retry:     policy.RetryOptions{MaxRetries: 1, RetryDelay: time.Nanosecond},
	})

	pacer := NewRateLimitTokenBucketPacer(0, 0)
	defer pacer.Close()
	const target = "pacing-test.file.core.windows.net/share"
	ctx := withAzureFilesDestinationPacing(context.Background(), target, pacer)
	for _, call := range []struct {
		method, path string
	}{
		{http.MethodPut, "share/file"},
		{http.MethodPut, "share/file?comp=metadata"},
		{http.MethodPut, "share/file?comp=range"},
		{http.MethodHead, "other-share/file"},
	} {
		req, err := runtime.NewRequest(ctx, call.method, "http://pacing-test.file.core.windows.net/"+call.path)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := pipeline.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: unexpected status %d", call.path, resp.StatusCode)
		}
	}
	if got := pacer.iopsBucket.GetTotalTraffic(); got != 3 {
		t.Errorf("create + retry + metadata should charge 3 ops, got %d", got)
	}
	if got := pacer.GetTotalTraffic(); got != 0 {
		t.Errorf("metadata must not charge bandwidth, got %d bytes", got)
	}
	if got := sent.Load(); got != 5 {
		t.Fatalf("expected 5 HTTP attempts, got %d", got)
	}

	pacingErr := errors.New("metadata pacing failed")
	blocked := withAzureFilesDestinationPacing(context.Background(), target, errorIOPacer{err: pacingErr})
	req, err := runtime.NewRequest(blocked, http.MethodHead, "http://"+target+"/file")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pipeline.Do(req); !errors.Is(err, pacingErr) || sent.Load() != 5 {
		t.Fatalf("pacing failure must prevent the HTTP request, got err=%v and %d attempts", err, sent.Load())
	}
}

func TestAzureFilesCopyThrottleFeedback(t *testing.T) {
	const source, target = "account.file.core.windows.net/source", "account.file.core.windows.net/target"
	for _, tc := range []struct {
		name         string
		status       int
		sourceStatus string
		body         string
		wantShare    string
		wantKind     common.ThrottleKind
	}{
		{"source response header", 500, "503", "", source, common.ThrottleUnknown},
		{"wrapped source bandwidth", 500, "", `<Error><Code>CannotVerifyCopySource</Code><CopySourceStatusCode>503</CopySourceStatusCode><CopySourceErrorMessage>Egress is over the account limit</CopySourceErrorMessage></Error>`, source, common.ThrottleBandwidth},
		{"direct destination IOPS", 503, "", `<Error><Message>Operations per second is over the account limit</Message></Error>`, target, common.ThrottleIops},
		{"source not found", 503, "404", "", "", common.ThrottleNone},
		{"source failure with no status", 503, "", `<Error><Code>CannotVerifyCopySource</Code></Error>`, "", common.ThrottleNone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := &http.Response{StatusCode: tc.status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(tc.body))}
			if tc.sourceStatus != "" {
				response.Header.Set("x-ms-copy-source-status-code", tc.sourceStatus)
			}
			gotShare, gotKind := azureFilesThrottleFeedback(response, http.MethodPut, target, source)
			if gotShare != tc.wantShare || gotKind != tc.wantKind {
				t.Errorf("feedback = (%q, %v), want (%q, %v)", gotShare, gotKind, tc.wantShare, tc.wantKind)
			}
			if body, err := io.ReadAll(response.Body); err != nil || string(body) != tc.body {
				t.Fatalf("SDK must still be able to read the response body, got %q (%v)", body, err)
			}
			response.Body.Close()
		})
	}
}

func TestRateLimitTokenBucketPacerObservedRates(t *testing.T) {
	pacer := NewRateLimitTokenBucketPacer(0, 0)
	defer pacer.Close()

	if err := pacer.AcquireIO(context.Background(), 20*1024*1024, 400); err != nil {
		t.Fatal(err)
	}
	if got := pacer.ObservedBandwidthRate(); got <= 0 {
		t.Fatalf("expected positive observed bandwidth rate, got %d", got)
	}
	if got := pacer.ObservedIOPSRate(); got <= 0 {
		t.Fatalf("expected positive observed IOPS rate, got %d", got)
	}
}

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

func TestPacerAcquireFileCopyRangeChargesBothSharesAndGlobalOnce(t *testing.T) {
	const bytes = 100
	global := NewTokenBucketPacer(1024*1024, 0)
	defer func() { _ = global.Close() }()
	sourceShare := NewRateLimitTokenBucketPacer(1024*1024, 1000)
	defer func() { _ = sourceShare.Close() }()
	destinationShare := NewRateLimitTokenBucketPacer(1024*1024, 1000)
	defer func() { _ = destinationShare.Close() }()
	destination := newShareScopedPacer(global, destinationShare)

	if err := pacerAcquireFileCopyRange(context.Background(), sourceShare, destination, bytes); err != nil {
		t.Fatal(err)
	}
	if got := sourceShare.GetTotalTraffic(); got != bytes {
		t.Errorf("source bandwidth: want %d bytes, got %d", bytes, got)
	}
	if got := sourceShare.iopsBucket.GetTotalTraffic(); got != 1 {
		t.Errorf("source IOPS: want 1 op, got %d", got)
	}
	if got := destinationShare.GetTotalTraffic(); got != bytes {
		t.Errorf("destination bandwidth: want %d bytes, got %d", bytes, got)
	}
	if got := destinationShare.iopsBucket.GetTotalTraffic(); got != 1 {
		t.Errorf("destination IOPS: want 1 op, got %d", got)
	}
	if got := global.GetTotalTraffic(); got != bytes {
		t.Errorf("global bandwidth: want one %d-byte reservation, got %d", bytes, got)
	}
}

func TestPacerAcquireFileCopyRangeChargesSameShareTwiceButGlobalOnce(t *testing.T) {
	const bytes = 100
	global := NewTokenBucketPacer(1024*1024, 0)
	defer func() { _ = global.Close() }()
	share := NewRateLimitTokenBucketPacer(1024*1024, 1000)
	defer func() { _ = share.Close() }()
	destination := newShareScopedPacer(global, share)

	if err := pacerAcquireFileCopyRange(context.Background(), share, destination, bytes); err != nil {
		t.Fatal(err)
	}
	if got := share.GetTotalTraffic(); got != 2*bytes {
		t.Errorf("same-share bandwidth: want %d bytes for read and write, got %d", 2*bytes, got)
	}
	if got := share.iopsBucket.GetTotalTraffic(); got != 2 {
		t.Errorf("same-share IOPS: want 2 ops for read and write, got %d", got)
	}
	if got := global.GetTotalTraffic(); got != bytes {
		t.Errorf("global bandwidth: want one %d-byte reservation, got %d", bytes, got)
	}
}

func TestPacerAcquireFileCopyRangeStopsAfterSourcePacingError(t *testing.T) {
	global := NewTokenBucketPacer(1024*1024, 0)
	defer func() { _ = global.Close() }()
	destinationShare := NewRateLimitTokenBucketPacer(1024*1024, 1000)
	defer func() { _ = destinationShare.Close() }()
	expectedErr := errors.New("source share pacing failed")

	err := pacerAcquireFileCopyRange(
		context.Background(),
		errorIOPacer{err: expectedErr},
		newShareScopedPacer(global, destinationShare),
		100,
	)
	if !errors.Is(err, expectedErr) {
		t.Fatalf("want source pacing error %v, got %v", expectedErr, err)
	}
	if got := global.GetTotalTraffic(); got != 0 {
		t.Fatalf("global pacer must not be reserved after source pacing fails, got %d bytes", got)
	}
	if got := destinationShare.iopsBucket.GetTotalTraffic(); got != 0 {
		t.Fatalf("destination share must not be charged after source pacing fails, got %d IOPS", got)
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

func TestBlobRateLimitPolicyInfersObjectAttempts(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	accounting := common.NewRateLimitAccounting()
	ctx = common.WithRateLimitAccounting(ctx, accounting)
	ctx = withRateLimitTransfer(ctx, common.EFromTo.BlobBlob(), &TransferInfo{
		Source: server.URL + "/source/blob", Destination: server.URL + "/target/a%20blob?sig=secret", SourceSize: 1000,
	})
	pipeline := runtime.NewPipeline("", "", runtime.PipelineOptions{
		PerRetry: []policy.Policy{newRateLimitObservationPolicy()},
	}, &policy.ClientOptions{Transport: server.Client()})
	explicit, err := common.WithRateLimitAttempt(ctx, common.RateLimitAttemptMetadata{
		Endpoint: common.RateLimitEndpointIdentity(server.URL), Side: common.RateLimitTarget,
		TrafficClass: common.RateLimitCopy, Path: common.RateLimitClientSideCopy, Operation: "Upload", Bytes: 19, Ops: 1,
	}, common.RateLimitClassificationContext{Side: common.RateLimitTarget, Provider: common.RateLimitProviderAzureBlob})
	if err != nil {
		t.Fatal(err)
	}

	aborted, abort := context.WithCancel(ctx)
	abort()
	for _, call := range []struct {
		ctx          context.Context
		method, path string
		body         string
		sourceRange  string // "" = no copy source, "*" = whole-object copy source
	}{
		{ctx, http.MethodHead, "/target/a%20blob", "", ""},
		{ctx, http.MethodPut, "/target/a%20blob?comp=tags", "<Tags/>", ""},
		{withSourceRequestContext(ctx), http.MethodHead, "/source/blob", "", ""},
		{withSourceRequestContext(ctx), http.MethodHead, "/target/a%20blob", "", ""},
		{ctx, http.MethodHead, "/source/blob", "", ""},
		{ctx, http.MethodHead, "/target", "", ""},
		{explicit, http.MethodPut, "/target/a%20blob", "", ""},
		{withRateLimitCleanupContext(aborted), http.MethodDelete, "/target/a%20blob", "", ""},
		// StageBlock, Upload and CommitBlockList from local.
		{ctx, http.MethodPut, "/target/a%20blob?comp=block&blockid=AA", "0123456", ""},
		{ctx, http.MethodPut, "/target/a%20blob", "abc", ""},
		{ctx, http.MethodPut, "/target/a%20blob?comp=blocklist", "<BlockList/>", ""},
		// StageBlockFromURL, UploadBlobFromURL and AppendBlockFromURL.
		{ctx, http.MethodPut, "/target/a%20blob?comp=block&blockid=AB", "", "bytes=0-63"},
		{ctx, http.MethodPut, "/target/a%20blob", "", "*"},
		{ctx, http.MethodPut, "/target/a%20blob?comp=appendblock", "", "bytes=128-255"},
	} {
		req, err := runtime.NewRequest(call.ctx, call.method, server.URL+call.path)
		if err != nil {
			t.Fatal(err)
		}
		if call.body != "" {
			if err := req.SetBody(streaming.NopCloser(strings.NewReader(call.body)), "application/octet-stream"); err != nil {
				t.Fatal(err)
			}
		}
		if call.sourceRange != "" {
			// Set as Azure SDK generated code does: raw, non-canonical keys.
			req.Raw().Header["x-ms-copy-source"] = []string{server.URL + "/source/blob"}
			if call.sourceRange != "*" {
				req.Raw().Header["x-ms-source-range"] = []string{call.sourceRange}
			}
		}
		resp, err := pipeline.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}

	key := common.RateLimitWorkKey{
		Endpoint: common.RateLimitEndpointIdentity(server.URL), Side: common.RateLimitTarget,
		TrafficClass: common.RateLimitCopy, Path: common.RateLimitClientSideCopy, Dimension: common.RateLimitWorkOps,
	}
	work := accounting.WorkSnapshot()
	if got := work[key]; got.OfferedUnits != 7 || got.GoodputUnits != 7 {
		t.Fatalf("HEAD, tags, explicit upload, cleanup, block, upload and block list should each cost one op: %+v", got)
	}
	key.Dimension = common.RateLimitWorkBandwidth
	if got := work[key]; got.OfferedUnits != 19+7+3 || got.GoodputUnits != 19+7+3 {
		t.Fatalf("only data bodies should cost bandwidth, explicit annotations once: %+v", got)
	}
	key.Path = common.RateLimitServerSideCopy
	if got := work[key]; got.OfferedUnits != 64+1000+128 || got.GoodputUnits != 64+1000+128 {
		t.Fatalf("server-side writes should charge source ranges or source size, not request bodies: %+v", got)
	}
	key.Dimension = common.RateLimitWorkOps
	if got := work[key]; got.OfferedUnits != 3 || got.GoodputUnits != 3 {
		t.Fatalf("each server-side write should cost one op: %+v", got)
	}
	source := common.RateLimitStreamKey{
		Endpoint: key.Endpoint, Side: common.RateLimitSource,
		TrafficClass: common.RateLimitCopy, Path: common.RateLimitClientSideCopy, Dimension: common.RateLimitOps,
	}
	if got := accounting.ResponseSnapshot()[source]; got.Responses != 1 || got.Successes != 1 {
		t.Fatalf("same-account source HEAD should be observed separately: %+v", got)
	}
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

func TestS3SourceRequestsInferJobAccounting(t *testing.T) {
	modified := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var ranges []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Last-Modified", modified.Format(http.TimeFormat))
		w.Header().Set("ETag", `"abc"`)
		switch {
		case r.URL.Path == "/bucket/" || r.URL.Path == "/bucket":
			w.WriteHeader(http.StatusOK)
		case r.URL.Path != "/bucket/object":
			http.NotFound(w, r)
		case r.Method == http.MethodHead:
			w.Header().Set("Content-Length", "42")
		default:
			ranges = append(ranges, r.Header.Get("Range"))
			w.Header().Set("Content-Range", "bytes 10-19/42")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(make([]byte, 10))
		}
	}))
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")
	client, err := minio.New(host, &minio.Options{
		Creds: credentials.NewStaticV4("", "", ""), Region: "us-east-1",
		BucketLookup: minio.BucketLookupPath, Transport: common.NewRateLimitRoundTripper(nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	accounting := common.NewRateLimitAccounting()
	// The minio client is pointed at the test server, as after a regional redirect.
	source := "https://bucket.s3.amazonaws.com/object"
	jptm := &jobPartTransferMgr{ctx: withRateLimitTransfer(common.WithRateLimitAccounting(ctx, accounting),
		common.EFromTo.S3Blob(), &TransferInfo{
			Source: source, Destination: "https://account.blob.core.windows.net/container/object", SourceSize: 42,
		})}
	sourceURL, _ := url.Parse(source)
	parts, err := common.NewS3URLParts(*sourceURL)
	if err != nil {
		t.Fatal(err)
	}
	provider := &s3SourceInfoProvider{jptm: jptm, s3Client: client, s3URLPart: parts}

	got, err := provider.GetFreshFileLastModifiedTime()
	if err != nil || !got.Equal(modified) {
		t.Fatalf("GetFreshFileLastModifiedTime = %v, %v; want %v", got, err, modified)
	}
	body, err := provider.GetObjectRange(10, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, body); err != nil {
		t.Fatal(err)
	}
	body.Close()
	if exists, err := client.BucketExists(jptm.Context(), "bucket"); err != nil || !exists {
		t.Fatalf("BucketExists = %v, %v", exists, err)
	}
	if len(ranges) != 1 || ranges[0] != "bytes=10-19" {
		t.Fatalf("unexpected GetObject ranges: %q", ranges)
	}

	key := common.RateLimitWorkKey{
		Endpoint: common.RateLimitS3EndpointIdentity(parts.Endpoint, "bucket"), Side: common.RateLimitSource,
		TrafficClass: common.RateLimitCopy, Path: common.RateLimitClientSideCopy, Dimension: common.RateLimitWorkRequests,
		Prefix: common.RateLimitS3Prefix(parts.ProviderKind(), "object"),
	}
	if got := accounting.WorkSnapshot()[key]; got.OfferedUnits != 2 || got.GoodputUnits != 2 {
		t.Fatalf("StatObject and GetObject should each cost one S3 source request, bucket calls none: %+v (all %+v)",
			got, accounting.WorkSnapshot())
	}
	cancel()
	if _, err := provider.GetFreshFileLastModifiedTime(); err == nil {
		t.Fatal("StatObject ignored job cancellation")
	}
}

func TestHTTPRangeSize(t *testing.T) {
	for value, want := range map[string]int64{
		"bytes=0-63": 64, "bytes=10-": 32, "bytes=50-": 0, "bytes=5-4": 0, "items=0-1": 0, "bytes=a-1": 0,
	} {
		if got := httpRangeSize(value, 42); got != want {
			t.Errorf("httpRangeSize(%q, 42) = %d, want %d", value, got, want)
		}
	}
}
