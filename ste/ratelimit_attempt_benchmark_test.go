package ste

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// These benchmarks cover the per-attempt cost the rate-limit policies add to a
// Blob request: annotation, the Azure Files throttle policy (which must be
// cheap for non-Files requests), observation, and error-response handling.

const benchBlockURL = "https://acct.blob.core.windows.net/c/dir/f.bin?comp=block&blockid=MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAw"

const benchConflictBody = `<?xml version="1.0" encoding="utf-8"?><Error><Code>BlobAlreadyExists</Code><Message>The specified blob already exists.
RequestId:36dc36e4-101e-00c8-6766-0a3888000000</Message></Error>`

type benchTransport struct {
	status int
	body   string
}

func (b benchTransport) Do(*http.Request) (*http.Response, error) {
	resp := &http.Response{StatusCode: b.status, Status: fmt.Sprintf("%d x", b.status), Header: http.Header{}, Body: http.NoBody}
	if b.body != "" {
		resp.Header.Set("x-ms-error-code", "BlobAlreadyExists")
		resp.Body = io.NopCloser(strings.NewReader(b.body))
	}
	return resp, nil
}

func benchTransferContext(b *testing.B) context.Context {
	b.Helper()
	accounting := common.NewRateLimitAccountingWithMode(common.RateLimitAdaptiveEnforce)
	ctx := common.WithRateLimitAccounting(context.Background(), accounting)
	ctx = withPipelineNetworkStats(ctx, newPipelineNetworkStats(nil))
	info := &TransferInfo{Source: `C:\data\f.bin`, Destination: "https://acct.blob.core.windows.net/c/dir/f.bin", SourceSize: 65536}
	return withRateLimitTransfer(ctx, common.EFromTo.LocalBlob(), info)
}

func BenchmarkRateLimitBlobAnnotate(b *testing.B) {
	req, _ := http.NewRequestWithContext(benchTransferContext(b), http.MethodPut, benchBlockURL, nil)
	req.ContentLength = 65536
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = withInferredBlobRateLimitAttempt(req)
	}
}

func BenchmarkRateLimitFilesPolicyOnBlobURL(b *testing.B) {
	pipeline := runtime.NewPipeline("bench", "v0", runtime.PipelineOptions{PerRetry: []policy.Policy{newAzureFilesThrottlePolicy()}},
		&policy.ClientOptions{Transport: benchTransport{status: http.StatusCreated}, Retry: policy.RetryOptions{MaxRetries: -1}})
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req, _ := runtime.NewRequest(context.Background(), http.MethodPut, benchBlockURL)
			if _, err := pipeline.Do(req); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func benchPipeline(status int, body string) runtime.Pipeline {
	return runtime.NewPipeline("bench", "v0", runtime.PipelineOptions{PerRetry: []policy.Policy{
		newStatsPolicy(), newAzureFilesThrottlePolicy(), newRateLimitObservationPolicy(),
	}}, &policy.ClientOptions{Transport: benchTransport{status: status, body: body}, Retry: policy.RetryOptions{MaxRetries: -1}})
}

func benchmarkRateLimitPipeline(b *testing.B, status int, body string) {
	ctx := benchTransferContext(b)
	pipeline := benchPipeline(status, body)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req, _ := runtime.NewRequest(ctx, http.MethodPut, benchBlockURL)
			req.Raw().ContentLength = 65536
			resp, err := pipeline.Do(req)
			if err != nil {
				b.Error(err)
				return
			}
			_ = resp.Body.Close()
		}
	})
}

func BenchmarkRateLimitPipelineBlobPut201(b *testing.B) {
	benchmarkRateLimitPipeline(b, http.StatusCreated, "")
}

func BenchmarkRateLimitPipelineBlobPut409(b *testing.B) {
	benchmarkRateLimitPipeline(b, http.StatusConflict, benchConflictBody)
}
