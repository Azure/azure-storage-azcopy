package common

import (
	"context"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

func annotationForTest(t *testing.T, ctx context.Context, metadata RateLimitAttemptMetadata, cache *RateLimitAnnotationCache) *rateLimitAttemptContext {
	t.Helper()
	annotated, err := WithRateLimitAttemptCached(ctx, metadata, RateLimitClassificationContext{
		Side: metadata.Side, Provider: RateLimitProviderAzureBlob,
	}, cache)
	if err != nil {
		t.Fatal(err)
	}
	_, attempt, ok := rateLimitAttemptFromContext(annotated)
	if !ok {
		t.Fatal("annotation missing from context")
	}
	return attempt
}

// A transfer's chunks and retries repeat one annotation, so it is reused, but
// only while it is identical to what a fresh annotation would be.
func TestRateLimitAnnotationCacheReusesOnlyIdenticalAttempts(t *testing.T) {
	accounting := NewRateLimitAccounting()
	ctx := WithRateLimitAccounting(context.Background(), accounting)
	metadata := RateLimitAttemptMetadata{
		Endpoint: "acct.blob.core.windows.net", Side: RateLimitTarget, TrafficClass: RateLimitCopy,
		Path: RateLimitClientSideCopy, Operation: "PUT block", PartitionPrefix: "c/dir/", Bytes: 4096, Ops: 1,
	}
	var cache RateLimitAnnotationCache

	first := annotationForTest(t, ctx, metadata, &cache)
	if second := annotationForTest(t, ctx, metadata, &cache); second != first {
		t.Error("an identical attempt must reuse the cached annotation")
	}
	uncached := annotationForTest(t, ctx, metadata, nil)
	if uncached == first {
		t.Error("a nil cache must not share annotations")
	}
	if !reflect.DeepEqual(first.metadata, uncached.metadata) || !reflect.DeepEqual(first.evidenceKeys, uncached.evidenceKeys) ||
		first.classification != uncached.classification {
		t.Errorf("cached annotation differs from a fresh one:\ncached=%+v\nfresh =%+v", first, uncached)
	}

	for name, change := range map[string]func(*RateLimitAttemptMetadata){
		"size":      func(m *RateLimitAttemptMetadata) { m.Bytes = 100 },
		"operation": func(m *RateLimitAttemptMetadata) { m.Operation = "PUT blocklist" },
		"path":      func(m *RateLimitAttemptMetadata) { m.Path = RateLimitServerSideCopy; m.SourceEndpoint = "src.blob.core.windows.net" },
		"prefix":    func(m *RateLimitAttemptMetadata) { m.PartitionPrefix = "c/other/" },
	} {
		changed := metadata
		change(&changed)
		got := annotationForTest(t, ctx, changed, &cache)
		want := annotationForTest(t, ctx, changed, nil)
		if got == first || !reflect.DeepEqual(got.metadata, want.metadata) || !reflect.DeepEqual(got.evidenceKeys, want.evidenceKeys) {
			t.Errorf("%s change was served from a stale annotation: %+v", name, got.metadata)
		}
	}

	// A prefix that lost its slot must be bound again, never served from the cache.
	cache = RateLimitAnnotationCache{}
	before := annotationForTest(t, ctx, metadata, &cache)
	accounting.releaseIdlePartitionPrefixes(time.Now().Add(rateLimitPartitionPrefixIdle + time.Second))
	after := annotationForTest(t, ctx, metadata, &cache)
	if after == before || after.partitionSlots[0] == before.partitionSlots[0] {
		t.Error("annotation kept a released prefix slot")
	}

	// Explicit dimensions are never cached.
	withDimensions := metadata
	withDimensions.Dimensions = []RateLimitDimension{RateLimitOps}
	cache = RateLimitAnnotationCache{}
	if annotationForTest(t, ctx, withDimensions, &cache) == annotationForTest(t, ctx, withDimensions, &cache) {
		t.Error("an attempt with explicit dimensions must not be cached")
	}
}

type readTrackingBody struct {
	io.Reader
	read bool
}

func (b *readTrackingBody) Read(p []byte) (int, error) {
	b.read = true
	return b.Reader.Read(p)
}

func (b *readTrackingBody) Close() error { return nil }

// Only 429, 503, wrapped copy-source failures and every server-side copy error
// use the body to classify; for any other error it must stay unread, and
// skipping it must not change the classification.
func TestRateLimitErrorBodyIsReadOnlyWhenItCanChangeClassification(t *testing.T) {
	const xmlBody = `<Error><Code>Whatever</Code><Message>Operations per second is over the account limit.</Message></Error>`
	const wrappedBody = `<Error><Code>CannotVerifyCopySource</Code><CopySourceStatusCode>503</CopySourceStatusCode><CopySourceErrorCode>SlowDown</CopySourceErrorCode><CopySourceErrorMessage>Slow Down</CopySourceErrorMessage></Error>`
	clientSide := RateLimitAttemptMetadata{Path: RateLimitClientSideCopy}
	serverSide := RateLimitAttemptMetadata{Path: RateLimitServerSideCopy, SourceEndpoint: "src.blob.core.windows.net"}
	tests := []struct {
		name     string
		status   int
		header   map[string]string
		body     string
		metadata RateLimitAttemptMetadata
		wantRead bool
	}{
		{"conflict", http.StatusConflict, map[string]string{"x-ms-error-code": "BlobAlreadyExists"}, xmlBody, clientSide, false},
		{"not found", http.StatusNotFound, nil, xmlBody, clientSide, false},
		{"forbidden", http.StatusForbidden, nil, xmlBody, clientSide, false},
		{"server error", http.StatusInternalServerError, nil, xmlBody, clientSide, false},
		{"gateway timeout", http.StatusGatewayTimeout, nil, xmlBody, clientSide, false},
		{"too many requests", http.StatusTooManyRequests, nil, xmlBody, clientSide, true},
		{"service unavailable", http.StatusServiceUnavailable, nil, xmlBody, clientSide, true},
		{"wrapped copy source header", http.StatusForbidden, map[string]string{"x-ms-error-code": "CannotVerifyCopySource"}, xmlBody, clientSide, true},
		{"copy source status header", http.StatusBadRequest, map[string]string{"x-ms-copy-source-status-code": "503"}, xmlBody, clientSide, true},
		// The wrapped failure may be identified by the body alone.
		{"server-side copy, body-only wrapped failure", http.StatusInternalServerError, nil, wrappedBody, serverSide, true},
		{"server-side copy, conflict", http.StatusConflict, nil, xmlBody, serverSide, true},
	}
	build := func(status int, header map[string]string, text string) (*http.Response, *readTrackingBody) {
		body := &readTrackingBody{Reader: strings.NewReader(text)}
		response := &http.Response{StatusCode: status, Status: "x", Header: http.Header{}, Body: body}
		for k, v := range header {
			response.Header.Set(k, v)
		}
		return response, body
	}
	for _, test := range tests {
		response, body := build(test.status, test.header, test.body)
		parsed, err := parseRateLimitHTTPResponse(response, rateLimitErrorBodyNeeded(response, test.metadata))
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if body.read != test.wantRead {
			t.Errorf("%s: body read = %v, want %v", test.name, body.read, test.wantRead)
		}
		if test.wantRead {
			continue
		}
		fullResponse, _ := build(test.status, test.header, test.body)
		full, err := ParseRateLimitHTTPResponse(fullResponse)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		for _, provider := range []RateLimitProvider{RateLimitProviderAzureBlob, RateLimitProviderAzureFiles, RateLimitProviderS3} {
			context := RateLimitClassificationContext{Side: RateLimitTarget, Provider: provider}
			if got, want := ClassifyRateLimitResponse(parsed, context), ClassifyRateLimitResponse(full, context); got != want {
				t.Errorf("%s/%s: classification without body %+v, with body %+v", test.name, provider, got, want)
			}
		}
	}
}
