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
	"net/url"
	"strings"

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// withBlobCopyRateLimitAttempt tags a Blob write and identifies its source so
// wrapped source throttles can be counted separately from target responses.
// Target and Blob source partition prefixes group ServerBusy throttles (§5.4).
func withBlobCopyRateLimitAttempt(jptm IJobPartTransferMgr, operation string, path common.RateLimitPath, bytes int64) context.Context {
	ctx := jptm.Context()
	if _, ok := common.RateLimitAccountingFromContext(ctx); !ok {
		return ctx
	}

	info := jptm.Info()
	endpoint := common.RateLimitEndpointIdentity(info.Destination)
	if endpoint == "" {
		common.LogRateLimitObservationError(jptm, "Blob copy annotation", operation, errors.New("unable to derive destination endpoint"))
		return ctx
	}

	metadata := common.RateLimitAttemptMetadata{
		Endpoint:        endpoint,
		Side:            common.RateLimitTarget,
		TrafficClass:    common.RateLimitCopy,
		Path:            path,
		Operation:       operation,
		PartitionPrefix: common.RateLimitBlobPartitionPrefix(info.Destination),
		Bytes:           bytes,
		Ops:             1,
	}
	sourceEndpoint := rateLimitSourceEndpoint(info.Source)
	metadata.SourceEndpoint = sourceEndpoint

	sourceProvider := common.RateLimitProviderAzureBlob
	if sourceEndpoint != "" && isAzureBlobEndpoint(info.Source) {
		metadata.SourcePartitionPrefix = common.RateLimitBlobPartitionPrefix(info.Source)
	} else if sourceEndpoint != "" {
		sourceProvider = common.RateLimitProviderS3
		if sourceURL, err := url.Parse(info.Source); err == nil {
			if s3Parts, parseErr := common.NewS3URLParts(*sourceURL); parseErr == nil {
				metadata.SourcePrefix = common.RateLimitS3Prefix(s3Parts.ProviderKind(), s3Parts.ObjectKey)
			}
		}
	}
	ctx, err := common.WithRateLimitAttempt(ctx, metadata, common.RateLimitClassificationContext{
		Side:           common.RateLimitTarget,
		Provider:       common.RateLimitProviderAzureBlob,
		SourceProvider: sourceProvider,
	})
	if err != nil {
		common.LogRateLimitObservationError(jptm, "Blob copy annotation", operation, err)
	}
	return ctx
}

// withS3CopyReadRateLimitAttempt tags a client-side source read, grouping by
// prefix only for AWS and otherwise using the supplied bucket or endpoint.
func withS3CopyReadRateLimitAttempt(ctx context.Context, endpoint string, provider common.S3ProviderKind, operation, prefix string, bytes int64) context.Context {
	if _, ok := common.RateLimitAccountingFromContext(ctx); !ok {
		return ctx
	}
	metadata := common.RateLimitAttemptMetadata{
		Endpoint:     endpoint,
		Side:         common.RateLimitSource,
		TrafficClass: common.RateLimitCopy,
		Path:         common.RateLimitClientSideCopy,
		Operation:    operation,
		Prefix:       common.RateLimitS3Prefix(provider, prefix),
		Bytes:        bytes,
		Ops:          1,
	}
	ctx, err := common.WithRateLimitAttempt(ctx, metadata, common.RateLimitClassificationContext{
		Side:     common.RateLimitSource,
		Provider: common.RateLimitProviderS3,
	})
	if err != nil {
		common.LogRateLimitObservationError(nil, "S3 copy read annotation", operation, err)
	}
	return ctx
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
