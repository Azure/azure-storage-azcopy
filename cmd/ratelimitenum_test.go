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
	"context"
	"testing"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

func TestEnumerationAttemptContextPreservesProviderAndScope(t *testing.T) {
	ctx := ensureRateLimitAccounting(context.Background())
	ctx = withEnumerationRateLimitAttempt(
		ctx,
		"s3.example.test/bucket",
		common.RateLimitSource,
		common.RateLimitProviderS3,
		"ListObjects",
		"photos/",
	)

	_, metadata, classification, ok := common.RateLimitAttemptFromContext(ctx)
	if !ok {
		t.Fatal("expected annotated enumeration attempt")
	}
	if metadata.TrafficClass != common.RateLimitEnumeration ||
		metadata.Path != common.RateLimitDirectListing ||
		metadata.Operation != "ListObjects" ||
		metadata.Prefix != "photos/" ||
		metadata.Side != common.RateLimitSource ||
		classification.Provider != common.RateLimitProviderS3 {
		t.Fatalf("unexpected attempt context: metadata=%+v classification=%+v", metadata, classification)
	}
	if len(metadata.Dimensions) != 2 ||
		metadata.Dimensions[0] != common.RateLimitOps ||
		metadata.Dimensions[1] != common.RateLimitTimeout {
		t.Fatalf("unexpected eligible dimensions: %v", metadata.Dimensions)
	}
}

func TestEnumerationAttemptContextCollapsesAzureBlobDirectoryPrefixes(t *testing.T) {
	ctx := ensureRateLimitAccounting(context.Background())
	ctx = withEnumerationRateLimitAttempt(
		ctx,
		"srcacct.blob.core.windows.net",
		common.RateLimitSource,
		common.RateLimitProviderAzureBlob,
		"ListBlobsHierarchy",
		"a/",
	)

	_, metadata, _, ok := common.RateLimitAttemptFromContext(ctx)
	if !ok {
		t.Fatal("expected annotated enumeration attempt")
	}
	if metadata.Prefix != "" {
		t.Fatalf("Azure Blob listing prefix: got %q, want account-scoped stream", metadata.Prefix)
	}
}

func TestEnumerationAttemptContextIsNoopWithoutAccounting(t *testing.T) {
	ctx := context.Background()
	got := withEnumerationRateLimitAttempt(
		ctx,
		"s3.example.test/bucket",
		common.RateLimitSource,
		common.RateLimitProviderS3,
		"ListObjects",
		"",
	)
	if got != ctx {
		t.Fatal("expected unowned enumeration context to remain unchanged")
	}
}
