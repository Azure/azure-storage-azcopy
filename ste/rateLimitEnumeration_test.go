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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	minio "github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// rateLimitTestResource builds a SAS-less resource; enumeration endpoints only
// need the URL's host and container or bucket.
func rateLimitTestResource(t *testing.T, raw string, _ common.Location) common.ResourceString {
	t.Helper()
	return common.ResourceString{Value: raw}
}

func enumerationOpsKey(endpoint string, side common.RateLimitSide, dimension common.RateLimitWorkDimension, prefix string) common.RateLimitWorkKey {
	return common.RateLimitWorkKey{
		Endpoint: endpoint, Side: side, TrafficClass: common.RateLimitEnumeration,
		Path: common.RateLimitDirectListing, Dimension: dimension, Prefix: prefix,
	}
}

func TestJobEnumerationScopeAccountsAzureBlobRequests(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("comp") {
		case "list":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Blobs></Blobs><NextMarker/></EnumerationResults>`))
		case "tags":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?><Tags><TagSet></TagSet></Tags>`))
		default:
			if r.Method == http.MethodPut {
				w.WriteHeader(http.StatusCreated)
			}
		}
	}))
	defer server.Close()
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer other.Close()

	accounting := common.NewRateLimitAccounting()
	ctx := common.WithRateLimitAccounting(context.Background(), accounting)
	// Same account on both sides: the container decides the side.
	ctx = WithEnumerationRateLimiting(ctx, common.JobID{},
		RateLimitEnumerationTarget{rateLimitTestResource(t, server.URL+"/acct/src", common.ELocation.Blob()), common.ELocation.Blob(), common.RateLimitSource},
		RateLimitEnumerationTarget{rateLimitTestResource(t, server.URL+"/acct/dst", common.ELocation.Blob()), common.ELocation.Blob(), common.RateLimitTarget},
	)
	options := &container.ClientOptions{ClientOptions: NewClientOptions(policy.RetryOptions{MaxRetries: -1},
		policy.TelemetryOptions{}, nil, LogOptions{}, nil, nil)}
	newContainer := func(raw string) *container.Client {
		client, err := container.NewClientWithNoCredential(raw, options)
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	src, dst := newContainer(server.URL+"/acct/src"), newContainer(server.URL+"/acct/dst")

	if _, err := src.GetProperties(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := src.NewListBlobsFlatPager(nil).NextPage(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := src.NewListBlobsHierarchyPager("/", nil).NextPage(ctx); err != nil {
		t.Fatal(err)
	}
	srcBlob := src.NewBlobClient("dir/a")
	if _, err := srcBlob.GetProperties(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := srcBlob.GetTags(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := dst.Create(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// A sync destination traverser marks its side, which wins over the container.
	if _, err := src.GetProperties(common.WithEnumerationRateLimitSide(ctx, common.RateLimitTarget), nil); err != nil {
		t.Fatal(err)
	}
	// Explicit annotations keep priority and are charged once.
	explicit, err := common.WithRateLimitAttempt(ctx, common.RateLimitAttemptMetadata{
		Endpoint: common.RateLimitEndpointIdentity(server.URL), Side: common.RateLimitTarget,
		TrafficClass: common.RateLimitCopy, Path: common.RateLimitClientSideCopy, Operation: "Upload", Ops: 1,
	}, common.RateLimitClassificationContext{Side: common.RateLimitTarget, Provider: common.RateLimitProviderAzureBlob})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dst.GetProperties(explicit, nil); err != nil {
		t.Fatal(err)
	}
	// Hosts outside the job, such as an Azure Files account, are not accounted here.
	if _, err := newContainer(other.URL+"/acct/src").GetProperties(ctx, nil); err != nil {
		t.Fatal(err)
	}

	endpoint := common.RateLimitEndpointIdentity(server.URL)
	work := accounting.WorkSnapshot()
	for _, test := range []struct {
		side common.RateLimitSide
		want uint64
	}{{common.RateLimitSource, 5}, {common.RateLimitTarget, 2}} {
		key := enumerationOpsKey(endpoint, test.side, common.RateLimitWorkOps, "")
		if got := work[key]; got.OfferedUnits != test.want || got.GoodputUnits != test.want {
			t.Errorf("%v enumeration ops: got %+v, want %d offered and goodput", test.side, got, test.want)
		}
	}
	copyKey := common.RateLimitWorkKey{
		Endpoint: endpoint, Side: common.RateLimitTarget, TrafficClass: common.RateLimitCopy,
		Path: common.RateLimitClientSideCopy, Dimension: common.RateLimitWorkOps,
	}
	if got := work[copyKey]; got.OfferedUnits != 1 || got.GoodputUnits != 1 {
		t.Errorf("explicit copy annotation: got %+v", got)
	}
	for key := range work {
		if key.Endpoint != endpoint {
			t.Errorf("unexpected accounting for endpoint outside the job: %+v", key)
		}
	}
}

func TestSingleResourceEnumerationUsesTargetSide(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()

	accounting := common.NewRateLimitAccounting()
	ctx := common.WithRateLimitAccounting(context.Background(), accounting)
	ctx = WithEnumerationRateLimiting(ctx, common.JobID{}, RateLimitEnumerationTarget{
		rateLimitTestResource(t, server.URL+"/acct/container", common.ELocation.Blob()),
		common.ELocation.Blob(),
		common.RateLimitTarget,
	})
	options := &container.ClientOptions{ClientOptions: NewClientOptions(policy.RetryOptions{MaxRetries: -1},
		policy.TelemetryOptions{}, nil, LogOptions{}, nil, nil)}
	client, err := container.NewClientWithNoCredential(server.URL+"/acct/container", options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetProperties(ctx, nil); err != nil {
		t.Fatal(err)
	}

	key := enumerationOpsKey(common.RateLimitEndpointIdentity(server.URL), common.RateLimitTarget, common.RateLimitWorkOps, "")
	if got := accounting.WorkSnapshot()[key]; got.OfferedUnits != 1 || got.GoodputUnits != 1 {
		t.Errorf("single-resource enumeration ops: got %+v, want 1 offered and goodput", got)
	}
}

func TestBlobEnumerationOperationLabels(t *testing.T) {
	scope := rateLimitEnumerationScope{endpoints: []rateLimitEnumerationEndpoint{{
		side: common.RateLimitSource, provider: common.RateLimitProviderAzureBlob, host: "acct.blob.core.windows.net",
	}}}
	accounting := common.NewRateLimitAccounting()
	ctx := common.WithRateLimitAccounting(context.Background(), accounting)
	for _, test := range []struct{ method, url, want string }{
		{http.MethodGet, "https://acct.blob.core.windows.net/?comp=list", "ListContainers"},
		{http.MethodGet, "https://acct.blob.core.windows.net/c?restype=container&comp=list", "ListBlobsFlat"},
		{http.MethodGet, "https://acct.blob.core.windows.net/c?restype=container&comp=list&delimiter=%2F", "ListBlobsHierarchy"},
		{http.MethodHead, "https://acct.blob.core.windows.net/c?restype=container", "GetContainerProperties"},
		{http.MethodPut, "https://acct.blob.core.windows.net/c?restype=container", "CreateContainer"},
		{http.MethodHead, "https://acct.blob.core.windows.net/c/b", "GetBlobProperties"},
		{http.MethodGet, "https://acct.blob.core.windows.net/c/b?comp=tags", "GetBlobTags"},
		{http.MethodGet, "https://acct.blob.core.windows.net/?restype=account&comp=properties", "GET account properties"},
		// DFS requests share the Blob account identity.
		{http.MethodHead, "https://acct.dfs.core.windows.net/c/b", "GetBlobProperties"},
	} {
		req, err := http.NewRequestWithContext(ctx, test.method, test.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, metadata, classification, ok := common.RateLimitAttemptFromContext(scope.inferAzureBlob(req))
		if !ok {
			t.Fatalf("%s %s was not accounted", test.method, test.url)
		}
		if metadata.Operation != test.want || metadata.Endpoint != "acct.blob.core.windows.net" ||
			metadata.Prefix != "" || metadata.TrafficClass != common.RateLimitEnumeration ||
			classification.Provider != common.RateLimitProviderAzureBlob {
			t.Errorf("%s %s: metadata=%+v classification=%+v", test.method, test.url, metadata, classification)
		}
	}
}

func TestJobEnumerationScopeAccountsS3Requests(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/bucket/":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>`))
		case r.Method == http.MethodGet && r.URL.Path == "/":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><ListAllMyBucketsResult><Buckets></Buckets></ListAllMyBucketsResult>`))
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/bucket/photos/"):
			w.Header().Set("Last-Modified", "Mon, 02 Jan 2006 15:04:05 GMT")
			w.Header().Set("ETag", `"abc"`)
			w.Header().Set("Content-Length", "3")
		}
	}))
	defer server.Close()
	client, err := minio.New(strings.TrimPrefix(server.URL, "http://"), &minio.Options{
		Creds: credentials.NewStaticV4("", "", ""), Region: "us-east-1",
		BucketLookup: minio.BucketLookupPath, Transport: common.NewRateLimitRoundTripper(nil),
	})
	if err != nil {
		t.Fatal(err)
	}

	accounting := common.NewRateLimitAccounting()
	ctx := common.WithRateLimitAccounting(context.Background(), accounting)
	// The client talks to the test server, as after a regional redirect; the
	// identity still comes from the job's S3 endpoint and bucket.
	ctx = WithEnumerationRateLimiting(ctx, common.JobID{}, RateLimitEnumerationTarget{
		rateLimitTestResource(t, "https://s3.amazonaws.com/bucket/photos/", common.ELocation.S3()), common.ELocation.S3(), common.RateLimitSource,
	}, RateLimitEnumerationTarget{
		rateLimitTestResource(t, "https://acct.blob.core.windows.net/dst", common.ELocation.Blob()), common.ELocation.Blob(), common.RateLimitTarget,
	})
	for object := range client.ListObjects(ctx, "bucket", minio.ListObjectsOptions{Prefix: "photos/a", Recursive: true}) {
		if object.Err != nil {
			t.Fatal(object.Err)
		}
	}
	for _, key := range []string{"photos/a.jpg", "photos/b.jpg"} {
		if _, err := client.StatObject(ctx, "bucket", key, minio.StatObjectOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if exists, err := client.BucketExists(ctx, "bucket"); err != nil || !exists {
		t.Fatalf("BucketExists = %v, %v", exists, err)
	}

	endpoint := common.RateLimitS3EndpointIdentity("s3.amazonaws.com", "bucket")
	work := accounting.WorkSnapshot()
	// All S3 requests are grouped per bucket, regardless of the object prefix.
	key := enumerationOpsKey(endpoint, common.RateLimitSource, common.RateLimitWorkRequests, "")
	if got := work[key]; got.OfferedUnits != 4 || got.GoodputUnits != 4 {
		t.Errorf("S3 enumeration requests: got %+v, want 4; all work: %+v", got, work)
	}
	if len(work) != 1 {
		t.Errorf("want a single per-bucket work key, got %+v", work)
	}
}

func TestRateLimitS3RequestBucketAndKey(t *testing.T) {
	for _, test := range []struct{ url, jobBucket, bucket, key string }{
		{"https://bucket.s3.us-west-2.amazonaws.com/photos/a.jpg", "", "bucket", "photos/a.jpg"},
		{"https://s3.amazonaws.com/bucket/photos/a.jpg", "", "bucket", "photos/a.jpg"},
		{"https://s3.amazonaws.com/", "", "", ""},
		{"http://127.0.0.1:9000/bucket/a", "", "bucket", "a"},
		// Virtual-host on an unrecognized host: the path is only the key.
		{"https://bucket.minio.local/photos/a.jpg", "bucket", "bucket", "photos/a.jpg"},
	} {
		u, err := http.NewRequest(http.MethodGet, test.url, nil)
		if err != nil {
			t.Fatal(err)
		}
		bucket, key := rateLimitS3RequestBucketAndKey(u.URL, test.jobBucket)
		if bucket != test.bucket || key != test.key {
			t.Errorf("%s: got %q/%q, want %q/%q", test.url, bucket, key, test.bucket, test.key)
		}
	}
}

func TestEnumerationRateLimitingChoosesAccounting(t *testing.T) {
	target := RateLimitEnumerationTarget{
		rateLimitTestResource(t, "https://s3.amazonaws.com/bucket/", common.ELocation.S3()), common.ELocation.S3(), common.RateLimitSource,
	}
	accountingOf := func(ctx context.Context) *common.RateLimitAccounting {
		t.Helper()
		accounting, ok := common.RateLimitAccountingFromContext(ctx)
		if !ok {
			t.Fatal("enumeration context has no rate-limit accounting")
		}
		return accounting
	}

	jobID := common.NewJobID()
	defer common.ReleaseRateLimitAccounting(jobID)
	if got := accountingOf(WithEnumerationRateLimiting(context.Background(), jobID, target)); got != common.RateLimitAccountingForJob(jobID) {
		t.Error("a job's enumeration should share the job's accounting with its transfers")
	}
	local := accountingOf(WithEnumerationRateLimiting(context.Background(), common.JobID{}, target))
	if local == accountingOf(WithEnumerationRateLimiting(context.Background(), common.JobID{}, target)) {
		t.Error("commands without a job should get their own accounting")
	}
	existing := common.NewRateLimitAccounting()
	ctx := common.WithRateLimitAccounting(context.Background(), existing)
	if got := accountingOf(WithEnumerationRateLimiting(ctx, jobID, target)); got != existing {
		t.Error("existing accounting should be reused")
	}
}

func TestEnumerationRateLimitingWrapsOnce(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	source := rateLimitTestResource(t, server.URL+"/acct/src", common.ELocation.Blob())
	destination := rateLimitTestResource(t, server.URL+"/acct/dst", common.ELocation.Blob())

	first, second := common.NewJobID(), common.NewJobID()
	defer common.ReleaseRateLimitAccounting(first)
	defer common.ReleaseRateLimitAccounting(second)
	ctx := WithJobEnumerationRateLimiting(context.Background(), first, source, destination, common.EFromTo.BlobBlob())
	// A library call nested in a command that already prepared the context
	// keeps the outer job and charges each request once.
	if again := WithJobEnumerationRateLimiting(ctx, second, source, destination, common.EFromTo.BlobBlob()); again != ctx {
		t.Fatal("a second wrap should return the context unchanged")
	}

	options := &container.ClientOptions{ClientOptions: NewClientOptions(policy.RetryOptions{MaxRetries: -1},
		policy.TelemetryOptions{}, nil, LogOptions{}, nil, nil)}
	client, err := container.NewClientWithNoCredential(server.URL+"/acct/dst", options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetProperties(ctx, nil); err != nil {
		t.Fatal(err)
	}

	key := enumerationOpsKey(common.RateLimitEndpointIdentity(server.URL), common.RateLimitTarget, common.RateLimitWorkOps, "")
	if got := common.RateLimitAccountingForJob(first).WorkSnapshot()[key]; got.OfferedUnits != 1 {
		t.Errorf("first job's destination enumeration ops: got %+v, want 1", got)
	}
	if got := common.RateLimitAccountingForJob(second).WorkSnapshot(); len(got) != 0 {
		t.Errorf("second job should not be charged: %+v", got)
	}
}
