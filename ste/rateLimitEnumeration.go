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
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// RateLimitEnumerationTarget is one job location whose enumeration-time
// requests are accounted: listing, properties, tags, existence checks, and
// container creation made with the job's enumeration context.
type RateLimitEnumerationTarget struct {
	Resource common.ResourceString
	Location common.Location
	Side     common.RateLimitSide
}

type rateLimitEnumerationScopeKey struct{}

type rateLimitEnumerationEndpoint struct {
	side     common.RateLimitSide
	provider common.RateLimitProvider
	// Azure Blob: lowercase blob host and optional container.
	host, container string
	// S3: service endpoint and optional bucket.
	s3Endpoint, bucket string
}

type rateLimitEnumerationScope struct {
	endpoints []rateLimitEnumerationEndpoint
}

// WithEnumerationRateLimiting prepares a command's enumeration context in one
// step. It binds rate-limit accounting unless the context already has one:
// the job's shared accounting, so listing and transfers in this process feed
// the same adaptive controllers, or process-local accounting when jobID is
// zero (commands without a job, such as list). It then registers request
// inference for the given source and destination, so every Azure Blob or S3
// request made with the context is accounted as enumeration without
// call-site annotations. Transfers use the job manager's own context and are
// unaffected.
//
// A context that already carries an enumeration scope is returned unchanged:
// the first caller owns the job identity, and requests are never charged twice.
func WithEnumerationRateLimiting(ctx context.Context, jobID common.JobID, targets ...RateLimitEnumerationTarget) context.Context {
	if ctx.Value(rateLimitEnumerationScopeKey{}) != nil {
		return ctx
	}
	if _, ok := common.RateLimitAccountingFromContext(ctx); !ok {
		accounting := common.NewRateLimitAccounting()
		if jobID != (common.JobID{}) {
			accounting = common.RateLimitAccountingForJob(jobID)
		}
		ctx = common.WithRateLimitAccounting(ctx, accounting)
	}
	scope := rateLimitEnumerationScope{}
	for _, target := range targets {
		if endpoint, ok := newRateLimitEnumerationEndpoint(target); ok {
			scope.endpoints = append(scope.endpoints, endpoint)
		}
	}
	if len(scope.endpoints) == 0 {
		return ctx
	}
	ctx = context.WithValue(ctx, rateLimitEnumerationScopeKey{}, true)
	ctx = WithAzureRateLimitRequestInference(ctx, scope.inferAzureBlob)
	return common.WithRateLimitRequestInference(ctx, scope.inferS3)
}

// WithJobEnumerationRateLimiting is WithEnumerationRateLimiting for a
// source-to-destination job: the source is charged to the source side and the
// destination to the target side. Use it for the context passed to traversers
// and enumerators of a copy or sync job, with the job ID its parts are
// dispatched under.
func WithJobEnumerationRateLimiting(ctx context.Context, jobID common.JobID, source, destination common.ResourceString, fromTo common.FromTo) context.Context {
	return WithEnumerationRateLimiting(ctx, jobID,
		RateLimitEnumerationTarget{Resource: source, Location: fromTo.From(), Side: common.RateLimitSource},
		RateLimitEnumerationTarget{Resource: destination, Location: fromTo.To(), Side: common.RateLimitTarget})
}

func newRateLimitEnumerationEndpoint(target RateLimitEnumerationTarget) (rateLimitEnumerationEndpoint, bool) {
	if !target.Location.IsRemote() {
		return rateLimitEnumerationEndpoint{}, false
	}
	resourceURL, err := target.Resource.FullURL()
	if err != nil {
		return rateLimitEnumerationEndpoint{}, false
	}
	switch target.Location {
	case common.ELocation.Blob(), common.ELocation.BlobFS():
		host := rateLimitBlobHost(resourceURL.Host)
		if host == "" {
			return rateLimitEnumerationEndpoint{}, false
		}
		endpoint := rateLimitEnumerationEndpoint{side: target.Side, provider: common.RateLimitProviderAzureBlob, host: host}
		if parts, err := blob.ParseURL(resourceURL.String()); err == nil && !strings.Contains(parts.ContainerName, "*") {
			endpoint.container = parts.ContainerName
		}
		return endpoint, true
	case common.ELocation.S3():
		parts, err := common.NewS3URLParts(*resourceURL)
		if err != nil || parts.Endpoint == "" {
			return rateLimitEnumerationEndpoint{}, false
		}
		endpoint := rateLimitEnumerationEndpoint{
			side: target.Side, provider: common.RateLimitProviderS3,
			s3Endpoint: parts.Endpoint,
		}
		if !strings.Contains(parts.BucketName, "*") {
			endpoint.bucket = parts.BucketName
		}
		return endpoint, true
	}
	return rateLimitEnumerationEndpoint{}, false
}

// rateLimitBlobHost maps DFS hosts to the Blob host so both APIs share the
// account identity used by transfers.
func rateLimitBlobHost(host string) string {
	return strings.Replace(strings.ToLower(host), ".dfs.", ".blob.", 1)
}

// resolve picks the Azure Blob endpoint for a request host and container.
// An explicit traverser side wins; otherwise a container match decides; the
// first registered endpoint (the source) is the fallback.
func (s rateLimitEnumerationScope) resolve(ctx context.Context, host, container string) (rateLimitEnumerationEndpoint, bool) {
	var candidates []rateLimitEnumerationEndpoint
	for _, endpoint := range s.endpoints {
		if endpoint.provider == common.RateLimitProviderAzureBlob && endpoint.host == host {
			candidates = append(candidates, endpoint)
		}
	}
	if len(candidates) == 0 {
		return rateLimitEnumerationEndpoint{}, false
	}
	if side, ok := common.EnumerationRateLimitSideFromContext(ctx); ok {
		for _, endpoint := range candidates {
			if endpoint.side == side {
				return endpoint, true
			}
		}
	}
	if container != "" {
		for _, endpoint := range candidates {
			if endpoint.container == container {
				return endpoint, true
			}
		}
	}
	return candidates[0], true
}

func (s rateLimitEnumerationScope) inferAzureBlob(req *http.Request) context.Context {
	ctx := req.Context()
	container := ""
	if parts, err := blob.ParseURL(req.URL.String()); err == nil {
		container = parts.ContainerName
	}
	endpoint, ok := s.resolve(ctx, rateLimitBlobHost(req.URL.Host), container)
	if !ok {
		return ctx
	}
	// Azure Blob does not scale by virtual directory; per-directory keys
	// would fragment evidence and exhaust the stream cap on wide trees.
	return annotateEnumerationRequest(ctx, rateLimitEnumerationMetadata{
		endpoint:  endpoint.host,
		side:      endpoint.side,
		provider:  common.RateLimitProviderAzureBlob,
		operation: rateLimitBlobEnumerationOperation(req),
		dimensions: []common.RateLimitDimension{
			common.RateLimitBandwidth,
			common.RateLimitOps,
			common.RateLimitPartition,
			common.RateLimitEgress,
			common.RateLimitTimeout,
		},
	})
}

// inferS3 accounts S3 requests against the job's S3 location. S3 is only a
// source, and the host is not compared because clients may be redirected to
// regional endpoints; the identity always uses the job's configured endpoint
// so enumeration and transfers feed the same per-bucket controller.
func (s rateLimitEnumerationScope) inferS3(req *http.Request) context.Context {
	ctx := req.Context()
	var endpoint rateLimitEnumerationEndpoint
	for _, candidate := range s.endpoints {
		if candidate.provider == common.RateLimitProviderS3 {
			endpoint = candidate
			break
		}
	}
	if endpoint.provider != common.RateLimitProviderS3 {
		return ctx
	}
	bucket, key := rateLimitS3RequestBucketAndKey(req.URL, endpoint.bucket)
	query := req.URL.Query()
	// S3 requests are grouped per bucket only; per-prefix keys would grow
	// without bound on wide buckets and dilute throttle evidence.
	operation := req.Method
	switch {
	case bucket == "":
		operation = "ListBuckets"
	case key == "" && req.Method == http.MethodGet && query.Has("location"):
		operation = "GetBucketLocation"
	case key == "" && req.Method == http.MethodGet:
		operation = "ListObjects"
	case key == "" && req.Method == http.MethodHead:
		operation = "BucketExists"
	case req.Method == http.MethodHead:
		operation = "StatObject"
	case req.Method == http.MethodGet:
		operation = "GetObject"
	}
	return annotateEnumerationRequest(ctx, rateLimitEnumerationMetadata{
		endpoint:   common.RateLimitS3EndpointIdentity(endpoint.s3Endpoint, bucket),
		side:       endpoint.side,
		provider:   common.RateLimitProviderS3,
		operation:  operation,
		dimensions: []common.RateLimitDimension{common.RateLimitOps, common.RateLimitTimeout},
	})
}

// rateLimitS3RequestBucketAndKey splits virtual-host or path-style request
// URLs. When the job names a bucket, a parsed bucket that differs from it means
// the path holds only the object key (virtual-host on an unrecognized host).
func rateLimitS3RequestBucketAndKey(u *url.URL, jobBucket string) (bucket, key string) {
	path := strings.TrimPrefix(u.Path, "/")
	if parts, err := common.NewS3URLParts(*u); err == nil {
		bucket, key = parts.BucketName, parts.ObjectKey
	} else {
		bucket, key, _ = strings.Cut(path, "/")
	}
	if jobBucket != "" && bucket != jobBucket {
		return jobBucket, path
	}
	return bucket, key
}

// rateLimitBlobEnumerationOperation names Blob enumeration-time requests.
func rateLimitBlobEnumerationOperation(req *http.Request) string {
	query := req.URL.Query()
	restype, comp := query.Get("restype"), query.Get("comp")
	switch {
	case comp == "list" && restype == "container" && query.Get("delimiter") != "":
		return "ListBlobsHierarchy"
	case comp == "list" && restype == "container":
		return "ListBlobsFlat"
	case comp == "list":
		return "ListContainers"
	case restype == "container" && comp == "" && req.Method == http.MethodPut:
		return "CreateContainer"
	case restype == "container" && comp == "" && (req.Method == http.MethodGet || req.Method == http.MethodHead):
		return "GetContainerProperties"
	case restype == "" && comp == "tags" && req.Method == http.MethodGet:
		return "GetBlobTags"
	case restype == "" && comp == "" && req.Method == http.MethodHead:
		return "GetBlobProperties"
	}
	operation := req.Method
	if restype != "" {
		operation += " " + restype
	}
	if comp != "" {
		operation += " " + comp
	}
	return operation
}

type rateLimitEnumerationMetadata struct {
	endpoint, operation string
	side                common.RateLimitSide
	provider            common.RateLimitProvider
	dimensions          []common.RateLimitDimension
}

// annotateEnumerationRequest tags one attempt as one enumeration operation,
// keeping its response samples separate from copy traffic.
func annotateEnumerationRequest(ctx context.Context, m rateLimitEnumerationMetadata) context.Context {
	metadata := common.RateLimitAttemptMetadata{
		Endpoint:     m.endpoint,
		Side:         m.side,
		TrafficClass: common.RateLimitEnumeration,
		Path:         common.RateLimitDirectListing,
		Operation:    m.operation,
		Dimensions:   m.dimensions,
		Ops:          1,
	}
	annotated, err := common.WithRateLimitAttempt(ctx, metadata, common.RateLimitClassificationContext{
		Side:     m.side,
		Provider: m.provider,
	})
	if err != nil {
		common.LogRateLimitObservationError(nil, "enumeration annotation", m.operation, err)
		return ctx
	}
	return annotated
}
