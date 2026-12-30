package ste

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// S3 requests are grouped per bucket. Per-prefix keys would grow without bound
// on wide buckets, overflow the evidence and work-history caps, and leave the
// adaptive controllers deferring forever.
func TestS3RequestsAreNotKeyedByObjectPrefix(t *testing.T) {
	base := common.WithRateLimitAccounting(context.Background(), common.NewRateLimitAccounting())
	for i := 0; i < 5; i++ {
		raw := fmt.Sprintf("https://bkt.s3.amazonaws.com/p%d/dir/object", i)
		object, ok := s3RateLimitObjectFromURL(raw, 10)
		if !ok {
			t.Fatalf("%s: object not recognized", raw)
		}
		parsed, _ := url.Parse(raw)
		req, err := http.NewRequestWithContext(base, http.MethodGet, parsed.String(), nil)
		if err != nil {
			t.Fatal(err)
		}
		_, metadata, _, annotated := common.RateLimitAttemptFromContext(object.inferAttempt(req))
		if !annotated {
			t.Fatalf("%s: request was not annotated", raw)
		}
		if metadata.Prefix != "" || metadata.SourcePrefix != "" {
			t.Errorf("%s: S3 attempt carries prefix %q/%q, want none", raw, metadata.Prefix, metadata.SourcePrefix)
		}
	}
	var proxy common.RateLimitAttemptMetadata
	setBlobCopySource(&proxy, "https://bkt.s3.amazonaws.com/p1/dir/object", false)
	if proxy.SourcePrefix != "" {
		t.Errorf("S3 server-side copy source carries prefix %q, want none", proxy.SourcePrefix)
	}
}
