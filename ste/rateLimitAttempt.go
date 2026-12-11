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
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

func setBlobCopySource(metadata *common.RateLimitAttemptMetadata, source string, azureBlob bool) common.RateLimitProvider {
	metadata.SourceEndpoint = rateLimitSourceEndpoint(source)
	if metadata.SourceEndpoint == "" {
		return common.RateLimitProviderAzureBlob
	}
	if azureBlob {
		metadata.SourcePartitionPrefix = common.RateLimitBlobPartitionPrefix(source)
		return common.RateLimitProviderAzureBlob
	}
	if sourceURL, err := url.Parse(source); err == nil {
		if parts, err := common.NewS3URLParts(*sourceURL); err == nil {
			metadata.SourcePrefix = common.RateLimitS3Prefix(parts.ProviderKind(), parts.ObjectKey)
		}
	}
	return common.RateLimitProviderS3
}

type blobRateLimitTransferKey struct{}
type rateLimitSourceRequestKey struct{}
type rateLimitCleanupRequestKey struct{}

type blobRateLimitObject struct {
	host, path, prefix string
}

func blobRateLimitObjectFromURL(rawURL string) blobRateLimitObject {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Host == "" || parsed.Path == "" {
		return blobRateLimitObject{}
	}
	return blobRateLimitObject{strings.ToLower(parsed.Host), parsed.Path, common.RateLimitBlobPartitionPrefix(rawURL)}
}

func (o blobRateLimitObject) matches(u *url.URL) bool {
	return o.host != "" && strings.EqualFold(o.host, u.Host) && o.path == u.Path
}

type blobRateLimitTransfer struct {
	target, source blobRateLimitObject
	proxy          common.RateLimitAttemptMetadata
	sourceProvider common.RateLimitProvider
	sourceSize     int64
}

// withRateLimitTransfer attaches the transfer identity once so Blob pipeline
// requests and S3 source requests made with the transfer context can be
// annotated per attempt without call-site annotations.
func withRateLimitTransfer(ctx context.Context, fromTo common.FromTo, info *TransferInfo) context.Context {
	if _, ok := common.RateLimitAccountingFromContext(ctx); !ok {
		return ctx
	}
	if fromTo.From() == common.ELocation.S3() {
		if source, ok := s3RateLimitObjectFromURL(info.Source, info.SourceSize); ok {
			ctx = common.WithRateLimitRequestInference(ctx, source.inferAttempt)
		}
	}
	if fromTo.To() != common.ELocation.Blob() {
		return ctx
	}
	t := blobRateLimitTransfer{target: blobRateLimitObjectFromURL(info.Destination), sourceSize: info.SourceSize}
	if t.target.host == "" {
		return ctx
	}
	switch fromTo.From() {
	case common.ELocation.Blob(), common.ELocation.BlobFS():
		t.source = blobRateLimitObjectFromURL(info.Source)
		t.sourceProvider = setBlobCopySource(&t.proxy, info.Source, true)
	case common.ELocation.File():
		t.proxy.SourceEndpoint = common.ShareKeyFromRawURL(info.Source)
		t.sourceProvider = common.RateLimitProviderAzureFiles
	case common.ELocation.S3(), common.ELocation.GCP():
		t.sourceProvider = setBlobCopySource(&t.proxy, info.Source, false)
	}
	return context.WithValue(ctx, blobRateLimitTransferKey{}, t)
}

func withSourceRequestContext(ctx context.Context) context.Context {
	return context.WithValue(withPipelineNetworkStats(ctx, nil), rateLimitSourceRequestKey{}, true)
}

func withRateLimitCleanupContext(ctx context.Context) context.Context {
	ctx = withPipelineNetworkStats(context.WithoutCancel(ctx), nil)
	return context.WithValue(ctx, rateLimitCleanupRequestKey{}, true)
}

func withInferredBlobRateLimitAttempt(req *http.Request) context.Context {
	ctx := req.Context()
	t, ok := ctx.Value(blobRateLimitTransferKey{}).(blobRateLimitTransfer)
	if !ok {
		return ctx
	}
	side, object := common.RateLimitTarget, t.target
	if ctx.Value(rateLimitSourceRequestKey{}) == true {
		side, object = common.RateLimitSource, t.source
	}
	if !object.matches(req.URL) {
		return ctx
	}

	comp := req.URL.Query().Get("comp")
	metadata := common.RateLimitAttemptMetadata{
		Endpoint: object.host, Side: side, TrafficClass: common.RateLimitCopy,
		Path: common.RateLimitClientSideCopy, Operation: req.Method, PartitionPrefix: object.prefix, Ops: 1,
	}
	if comp != "" {
		metadata.Operation += " " + comp
	}
	classification := common.RateLimitClassificationContext{Side: side, Provider: common.RateLimitProviderAzureBlob}
	if side == common.RateLimitTarget && req.Method == http.MethodPut {
		switch comp {
		case "", "block", "appendblock", "page":
			metadata.Bytes = max(0, req.ContentLength)
		}
		if rawHeader(req.Header, "x-ms-copy-source") != "" {
			metadata.Path = common.RateLimitServerSideCopy
			metadata.SourceEndpoint = t.proxy.SourceEndpoint
			metadata.SourcePrefix = t.proxy.SourcePrefix
			metadata.SourcePartitionPrefix = t.proxy.SourcePartitionPrefix
			classification.SourceProvider = t.sourceProvider
			if sourceRange := rawHeader(req.Header, "x-ms-source-range"); sourceRange != "" {
				metadata.Bytes = httpRangeSize(sourceRange, t.sourceSize)
			} else if comp == "" {
				metadata.Bytes = max(0, t.sourceSize)
			}
		}
	}
	annotated, err := common.WithRateLimitAttempt(ctx, metadata, classification)
	if err != nil {
		common.LogRateLimitObservationError(nil, "Blob request annotation", metadata.Operation, err)
	}
	return annotated
}

// rawHeader reads a lowercase header name as stored by Azure SDK generated
// code (non-canonical map keys), falling back to the canonical form.
func rawHeader(h http.Header, lowerName string) string {
	if v := h[lowerName]; len(v) > 0 {
		return v[0]
	}
	return h.Get(lowerName)
}

// httpRangeSize returns the length of "bytes=first-last", or of the open-ended
// "bytes=first-" bounded by total; malformed ranges cost no bytes.
func httpRangeSize(value string, total int64) int64 {
	value, ok := strings.CutPrefix(value, "bytes=")
	if !ok {
		return 0
	}
	first, last, ok := strings.Cut(value, "-")
	start, err := strconv.ParseUint(first, 10, 63)
	if !ok || err != nil {
		return 0
	}
	if last == "" {
		return max(0, total-int64(start))
	}
	end, err := strconv.ParseUint(last, 10, 63)
	if err != nil || end < start || end-start >= 1<<63-1 {
		return 0
	}
	return int64(end-start) + 1
}

// s3RateLimitObject identifies the S3 source object of one transfer.
type s3RateLimitObject struct {
	endpoint, bucket, key, prefix string
	size                          int64
}

func s3RateLimitObjectFromURL(rawURL string, size int64) (s3RateLimitObject, bool) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return s3RateLimitObject{}, false
	}
	parts, err := common.NewS3URLParts(*parsed)
	if err != nil || parts.BucketName == "" || parts.ObjectKey == "" {
		return s3RateLimitObject{}, false
	}
	return s3RateLimitObject{
		endpoint: common.RateLimitS3EndpointIdentity(parts.Endpoint, parts.BucketName),
		bucket:   parts.BucketName,
		key:      parts.ObjectKey,
		prefix:   common.RateLimitS3Prefix(parts.ProviderKind(), parts.ObjectKey),
		size:     size,
	}, true
}

// inferAttempt annotates GET/HEAD requests for the transfer's source object.
// The host is not compared because S3 clients may be redirected to regional
// endpoints; both virtual-host ("/key") and path-style ("/bucket/key") paths
// are accepted. Bucket-level requests such as location lookup are ignored.
func (o s3RateLimitObject) inferAttempt(req *http.Request) context.Context {
	ctx := req.Context()
	if req.Method != http.MethodGet && req.Method != http.MethodHead {
		return ctx
	}
	if req.URL.Path != "/"+o.key && req.URL.Path != "/"+o.bucket+"/"+o.key {
		return ctx
	}
	metadata := common.RateLimitAttemptMetadata{
		Endpoint: o.endpoint, Side: common.RateLimitSource, TrafficClass: common.RateLimitCopy,
		Path: common.RateLimitClientSideCopy, Operation: "StatObject", Prefix: o.prefix, Ops: 1,
	}
	if req.Method == http.MethodGet {
		metadata.Operation = "GetObject"
		metadata.Bytes = max(0, o.size)
		if byteRange := req.Header.Get("Range"); byteRange != "" {
			metadata.Bytes = httpRangeSize(byteRange, o.size)
		}
	}
	annotated, err := common.WithRateLimitAttempt(ctx, metadata, common.RateLimitClassificationContext{
		Side: common.RateLimitSource, Provider: common.RateLimitProviderS3,
	})
	if err != nil {
		common.LogRateLimitObservationError(nil, "S3 request annotation", metadata.Operation, err)
	}
	return annotated
}

// withAzureFilesRateLimitAttempt annotates a Files request with share-scoped
// metadata for the shared observer. The existing Files controller still owns
// all pacing and reactive decisions.
func withAzureFilesRateLimitAttempt(ctx context.Context, jptm IJobPartTransferMgr, operation string, path common.RateLimitPath, bytes int64) context.Context {
	info := jptm.Info()
	endpoint := common.ShareKeyFromRawURL(info.Destination)
	if endpoint == "" {
		common.LogRateLimitObservationError(jptm, "Azure Files annotation", operation, errors.New("unable to derive destination share identity"))
		return ctx
	}

	metadata := common.RateLimitAttemptMetadata{
		Endpoint:     endpoint,
		Side:         common.RateLimitTarget,
		TrafficClass: common.RateLimitCopy,
		Path:         path,
		Operation:    operation,
		Dimensions:   []common.RateLimitDimension{common.RateLimitBandwidth, common.RateLimitOps},
		Bytes:        bytes,
		Ops:          1,
	}
	sourceEndpoint := rateLimitSourceEndpoint(info.Source)
	if sourceEndpoint != "" {
		metadata.SourceEndpoint = sourceEndpoint
	}
	ctx, err := common.WithRateLimitAttempt(ctx, metadata, common.RateLimitClassificationContext{
		Side:           common.RateLimitTarget,
		Provider:       common.RateLimitProviderAzureFiles,
		SourceProvider: rateLimitProviderForURL(info.Source),
	})
	if err != nil {
		common.LogRateLimitObservationError(jptm, "Azure Files annotation", operation, err)
		return ctx
	}
	return ctx
}

// rateLimitProviderForURL identifies source providers needed to classify
// source errors wrapped in server-side copy responses.
func rateLimitProviderForURL(rawURL string) common.RateLimitProvider {
	if isAzureBlobEndpoint(rawURL) {
		return common.RateLimitProviderAzureBlob
	}
	if common.ShareKeyFromRawURL(rawURL) != "" {
		return common.RateLimitProviderAzureFiles
	}
	return common.RateLimitProviderS3
}

// isAzureBlobEndpoint recognizes Azure Blob and DFS hosts for source classification.
func isAzureBlobEndpoint(rawURL string) bool {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	host := strings.ToLower(parsed.Hostname())
	return strings.Contains(host, ".blob.") || strings.Contains(host, ".dfs.")
}

// rateLimitSourceEndpoint returns a bucket-scoped S3 identity or a host-only
// identity, without retaining credentials or object paths.
func rateLimitSourceEndpoint(rawURL string) string {
	if shareKey := common.ShareKeyFromRawURL(rawURL); shareKey != "" {
		return shareKey
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	if s3Parts, err := common.NewS3URLParts(*parsed); err == nil && s3Parts.BucketName != "" {
		return common.RateLimitS3EndpointIdentity(s3Parts.Endpoint, s3Parts.BucketName)
	}
	return common.RateLimitEndpointIdentity(rawURL)
}
