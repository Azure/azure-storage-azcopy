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

package common

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
)

const maxRateLimitErrorBodyBytes = 64 * 1024

const (
	// rateLimitMaxPartitionPrefixes bounds partition prefixes tracked at once
	// per accounting (all endpoints and sides share it) so wide trees cannot
	// exhaust the evidence stream cap.
	rateLimitMaxPartitionPrefixes = 256
	// rateLimitOverflowPartitionPrefix groups prefixes that arrive while every
	// slot is in use. It is observed but never gets a controller or prefix work.
	rateLimitOverflowPartitionPrefix = "*"
	// rateLimitPartitionPrefixIdle frees a prefix slot, and releases its
	// controller, once no attempt for the prefix was annotated, started, or
	// finished for this long.
	rateLimitPartitionPrefixIdle = 2 * rateLimitEvidenceRetention
)

type RateLimitSide string

const (
	RateLimitSource RateLimitSide = "src"
	RateLimitTarget RateLimitSide = "dst"
)

type rateLimitEnumerationSideKey struct{}

// WithEnumerationRateLimitSide marks a traverser context with its job side so
// requests resolve correctly when source and destination share an account.
func WithEnumerationRateLimitSide(ctx context.Context, side RateLimitSide) context.Context {
	return context.WithValue(ctx, rateLimitEnumerationSideKey{}, side)
}

// EnumerationRateLimitSideFromContext returns the explicit enumeration job side.
func EnumerationRateLimitSideFromContext(ctx context.Context) (RateLimitSide, bool) {
	side, ok := ctx.Value(rateLimitEnumerationSideKey{}).(RateLimitSide)
	return side, ok
}

type RateLimitTrafficClass string

const (
	RateLimitCopy        RateLimitTrafficClass = "copy"
	RateLimitEnumeration RateLimitTrafficClass = "enumeration"
)

type RateLimitPath string

const (
	RateLimitServerSideCopy RateLimitPath = "server-side"
	RateLimitClientSideCopy RateLimitPath = "client-side"
	RateLimitDirectListing  RateLimitPath = "listing"
)

type RateLimitDimension string

const (
	RateLimitBandwidth RateLimitDimension = "bandwidth"
	RateLimitOps       RateLimitDimension = "ops"
	RateLimitPartition RateLimitDimension = "partition"
	RateLimitEgress    RateLimitDimension = "egress"
	RateLimitTimeout   RateLimitDimension = "timeout"
	RateLimitUnknown   RateLimitDimension = "unknown"
)

type RateLimitOutcome uint8

const (
	RateLimitOutcomeSuccess RateLimitOutcome = iota + 1
	RateLimitOutcomeFailure
	RateLimitOutcomeThrottle
	RateLimitOutcomeUnknown
	RateLimitOutcomeTransportFailure
)

// rateLimitObservationTraceState prevents repeated observation failures from
// flooding the job log across all observation adapters in this process.
var rateLimitObservationTraceState struct {
	sync.Mutex
	lastLog    time.Time
	suppressed uint64
}

var errRateLimitErrorBodyRead = errors.New("read rate-limit HTTP error body")

// RateLimitAttemptMetadata describes one logical HTTP attempt. It deliberately
// contains no credentials or URL; callers provide a stable, sanitized endpoint
// identity and explicit operation/path metadata.
type RateLimitAttemptMetadata struct {
	Endpoint       string
	Side           RateLimitSide
	TrafficClass   RateLimitTrafficClass
	Path           RateLimitPath
	Operation      string
	Prefix         string
	SourcePrefix   string
	SourceEndpoint string
	// PartitionPrefix and SourcePartitionPrefix group Azure Blob partition
	// throttles by blob-name prefix (§5.4). They key only the partition stream
	// and prefix work, so bandwidth and ops streams are not split per prefix.
	PartitionPrefix       string
	SourcePartitionPrefix string
	Dimensions            []RateLimitDimension
	Bytes                 int64
	Ops                   int64
}

// Validate checks that attempt metadata has the required identity and valid costs.
func (m RateLimitAttemptMetadata) Validate() error {
	if m.Endpoint == "" {
		return errors.New("rate-limit attempt endpoint is required")
	}
	if m.Side != RateLimitSource && m.Side != RateLimitTarget {
		return fmt.Errorf("invalid rate-limit attempt side %q", m.Side)
	}
	if m.TrafficClass != RateLimitCopy && m.TrafficClass != RateLimitEnumeration {
		return fmt.Errorf("invalid rate-limit traffic class %q", m.TrafficClass)
	}
	if m.Path == "" {
		return errors.New("rate-limit attempt path is required")
	}
	if m.Operation == "" {
		return errors.New("rate-limit attempt operation is required")
	}
	if m.Bytes < 0 || m.Ops < 0 {
		return errors.New("rate-limit attempt costs must be non-negative")
	}
	return nil
}

type rateLimitAccountingContextKey struct{}
type rateLimitAttemptContextKey struct{}

type rateLimitAttemptContext struct {
	metadata       RateLimitAttemptMetadata
	classification RateLimitClassificationContext
	evidenceKeys   []rateLimitEvidenceKey
	// partitionSlots are the target and source prefix slots, touched on each
	// attempt so retries and long transfers keep their prefix tracked.
	partitionSlots [2]*rateLimitPrefixSlot
}

// The context holds a *rateLimitAttemptContext that is immutable once
// published, so attempts can share it and never copy it.
func (c *rateLimitAttemptContext) touchPartitionSlots(at time.Time) {
	c.partitionSlots[0].touch(at)
	c.partitionSlots[1].touch(at)
}

// matches reports whether an annotation built from metadata, classification
// and slots would equal c. Attempts with explicit dimensions never match.
func (c *rateLimitAttemptContext) matches(metadata *RateLimitAttemptMetadata, classification RateLimitClassificationContext, slots [2]*rateLimitPrefixSlot) bool {
	m := &c.metadata
	return len(metadata.Dimensions) == 0 && len(m.Dimensions) == 0 &&
		m.Bytes == metadata.Bytes && m.Ops == metadata.Ops &&
		m.Side == metadata.Side && m.TrafficClass == metadata.TrafficClass && m.Path == metadata.Path &&
		m.Endpoint == metadata.Endpoint && m.Operation == metadata.Operation &&
		m.Prefix == metadata.Prefix && m.PartitionPrefix == metadata.PartitionPrefix &&
		m.SourceEndpoint == metadata.SourceEndpoint && m.SourcePrefix == metadata.SourcePrefix &&
		m.SourcePartitionPrefix == metadata.SourcePartitionPrefix &&
		c.classification == classification && c.partitionSlots == slots
}

// RateLimitAnnotationCache remembers the last annotation built for one
// transfer. Chunks and retries of a transfer are usually identical, so a hit
// reuses the whole annotation, including its evidence-stream keys, instead of
// rebuilding it. The zero value is ready to use and safe for concurrent use.
type RateLimitAnnotationCache struct {
	last atomic.Pointer[rateLimitAttemptContext]
}

// WithRateLimitAccounting binds worker-local accounting to a job context.
func WithRateLimitAccounting(ctx context.Context, accounting *RateLimitAccounting) context.Context {
	if accounting != nil {
		accounting.startRateLimitEvidenceTicker(ctx)
	}
	return context.WithValue(ctx, rateLimitAccountingContextKey{}, accounting)
}

// WithRateLimitAttempt annotates an SDK call so its per-retry policy can record
// each HTTP attempt. The context must already carry job-local accounting.
// The first successful annotation logs that passive observation is active.
func WithRateLimitAttempt(ctx context.Context, metadata RateLimitAttemptMetadata, classification RateLimitClassificationContext) (context.Context, error) {
	return WithRateLimitAttemptCached(ctx, metadata, classification, nil)
}

// WithRateLimitAttemptCached is WithRateLimitAttempt that reuses the cache's
// last annotation when this one is identical, and otherwise replaces it. A nil
// cache disables reuse. Prefix slots are still bound on every call, so a
// prefix that lost its slot, or gained one, is never served from the cache.
func WithRateLimitAttemptCached(ctx context.Context, metadata RateLimitAttemptMetadata, classification RateLimitClassificationContext, cache *RateLimitAnnotationCache) (context.Context, error) {
	if err := metadata.Validate(); err != nil {
		return ctx, err
	}
	accounting, ok := RateLimitAccountingFromContext(ctx)
	if !ok {
		return ctx, errors.New("rate-limit accounting is missing from request context")
	}
	if classification.Side != metadata.Side {
		return ctx, fmt.Errorf("rate-limit classification side %q does not match attempt side %q", classification.Side, metadata.Side)
	}
	trafficClass := string(metadata.TrafficClass)
	accounting.traceActivationOnce.Do(func() {
		LogToJobLogWithPrefix("[ratelimit] passive observation active for "+trafficClass+" requests", LogInfo)
	})
	now := time.Now()
	var slots [2]*rateLimitPrefixSlot
	metadata.PartitionPrefix, slots[0] = accounting.boundPartitionPrefix(metadata.Endpoint, metadata.Side, metadata.PartitionPrefix, now)
	metadata.SourcePartitionPrefix, slots[1] = accounting.boundPartitionPrefix(metadata.SourceEndpoint, RateLimitSource, metadata.SourcePartitionPrefix, now)
	if cache != nil {
		if cached := cache.last.Load(); cached != nil && cached.matches(&metadata, classification, slots) {
			return context.WithValue(ctx, rateLimitAttemptContextKey{}, cached), nil
		}
	}
	metadata.Dimensions = append([]RateLimitDimension(nil), metadata.Dimensions...)
	attempt := &rateLimitAttemptContext{
		metadata:       metadata,
		classification: classification,
		evidenceKeys:   rateLimitEvidenceStreamKeys(metadata, classification),
		partitionSlots: slots,
	}
	if cache != nil && len(metadata.Dimensions) == 0 {
		cache.last.Store(attempt)
	}
	return context.WithValue(ctx, rateLimitAttemptContextKey{}, attempt), nil
}

// RateLimitAccountingFromContext returns the job-local accounting bound to ctx.
func RateLimitAccountingFromContext(ctx context.Context) (*RateLimitAccounting, bool) {
	if ctx == nil {
		return nil, false
	}
	accounting, ok := ctx.Value(rateLimitAccountingContextKey{}).(*RateLimitAccounting)
	return accounting, ok && accounting != nil
}

// RateLimitAttemptFromContext exposes the metadata attached to an SDK call.
func RateLimitAttemptFromContext(ctx context.Context) (*RateLimitAccounting, RateLimitAttemptMetadata, RateLimitClassificationContext, bool) {
	accounting, attempt, ok := rateLimitAttemptFromContext(ctx)
	if !ok {
		return nil, RateLimitAttemptMetadata{}, RateLimitClassificationContext{}, false
	}
	return accounting, attempt.metadata, attempt.classification, true
}

func rateLimitAttemptFromContext(ctx context.Context) (*RateLimitAccounting, *rateLimitAttemptContext, bool) {
	accounting, ok := RateLimitAccountingFromContext(ctx)
	if !ok {
		return nil, nil, false
	}
	attempt, ok := ctx.Value(rateLimitAttemptContextKey{}).(*rateLimitAttemptContext)
	if !ok || attempt == nil {
		return nil, nil, false
	}
	return accounting, attempt, true
}

// RecordRateLimitAttemptStarted records in-flight state for the annotated request in ctx.
func RecordRateLimitAttemptStarted(ctx context.Context, at time.Time) error {
	accounting, attempt, ok := rateLimitAttemptFromContext(ctx)
	if !ok {
		return errors.New("rate-limit attempt annotation is missing from request context")
	}
	attempt.touchPartitionSlots(at)
	if accounting.evidence == nil {
		return nil
	}
	accounting.evidence.recordAttemptStarted(attempt.evidenceKeys, at)
	return nil
}

// RecordRateLimitAttemptFinished removes in-flight state for the annotated request in ctx.
func RecordRateLimitAttemptFinished(ctx context.Context, at time.Time) error {
	accounting, attempt, ok := rateLimitAttemptFromContext(ctx)
	if !ok {
		return errors.New("rate-limit attempt annotation is missing from request context")
	}
	attempt.touchPartitionSlots(at)
	if accounting.evidence == nil {
		return nil
	}
	accounting.evidence.recordAttemptFinished(attempt.evidenceKeys, at)
	return nil
}

// RateLimitEndpointIdentity returns a sanitized endpoint identity without path,
// query, fragment, or credentials.
func RateLimitEndpointIdentity(rawURL string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Host == "" {
		return ""
	}
	return strings.ToLower(parsed.Host)
}

// RateLimitS3EndpointIdentity scopes S3-compatible observations to a bucket
// without retaining URL paths, query strings, or credentials.
func RateLimitS3EndpointIdentity(endpoint, bucket string) string {
	endpoint = strings.ToLower(strings.TrimSpace(endpoint))
	bucket = strings.TrimSpace(bucket)
	if endpoint == "" {
		return ""
	}
	if bucket == "" {
		return endpoint
	}
	return endpoint + "/" + bucket
}

// RateLimitBlobPartitionPrefix returns the Azure Blob partition prefix for a
// blob URL: the container and first virtual directory ("container/dir/"), or
// "container/" for a blob at the container root. The account, query, and
// credentials are never retained. It returns "" when the URL is not a blob URL.
func RateLimitBlobPartitionPrefix(rawURL string) string {
	parts, err := blob.ParseURL(rawURL)
	if err != nil || parts.ContainerName == "" {
		return ""
	}
	prefix := parts.ContainerName + "/"
	if slash := strings.IndexByte(parts.BlobName, '/'); slash > 0 {
		prefix += parts.BlobName[:slash+1]
	}
	return prefix
}

// rateLimitPrefixKey identifies one partition prefix on one side of an endpoint.
type rateLimitPrefixKey struct {
	endpoint string
	side     RateLimitSide
	prefix   string
}

// rateLimitPrefixSlot is one tracked partition prefix; lastSeen is in Unix
// nanoseconds.
type rateLimitPrefixSlot struct {
	lastSeen atomic.Int64
}

func (s *rateLimitPrefixSlot) touch(at time.Time) {
	if s != nil {
		s.lastSeen.Store(at.UnixNano())
	}
}

// boundPartitionPrefix returns prefix and its slot while a slot is free or
// already held, and the overflow group otherwise. Slots unused for
// rateLimitPartitionPrefixIdle are freed by releaseIdlePartitionPrefixes.
func (a *RateLimitAccounting) boundPartitionPrefix(endpoint string, side RateLimitSide, prefix string, at time.Time) (string, *rateLimitPrefixSlot) {
	if prefix == "" || endpoint == "" {
		return "", nil
	}
	key := rateLimitPrefixKey{endpoint: endpoint, side: side, prefix: prefix}
	if existing, ok := a.partitionPrefixes.Load(key); ok {
		slot := existing.(*rateLimitPrefixSlot)
		slot.touch(at)
		return prefix, slot
	}
	if a.partitionPrefixCount.Add(1) > rateLimitMaxPartitionPrefixes {
		a.partitionPrefixCount.Add(-1)
		return rateLimitOverflowPartitionPrefix, nil
	}
	slot := &rateLimitPrefixSlot{}
	slot.touch(at)
	if existing, loaded := a.partitionPrefixes.LoadOrStore(key, slot); loaded {
		a.partitionPrefixCount.Add(-1)
		slot = existing.(*rateLimitPrefixSlot)
		slot.touch(at)
	}
	return prefix, slot
}

// releaseIdlePartitionPrefixes frees slots whose prefix had no attempt for
// rateLimitPartitionPrefixIdle. Attempts already annotated keep recording
// under the prefix name; a returning prefix takes a new slot under that name.
func (a *RateLimitAccounting) releaseIdlePartitionPrefixes(now time.Time) {
	if a.partitionPrefixCount.Load() == 0 {
		return
	}
	cutoff := now.Add(-rateLimitPartitionPrefixIdle).UnixNano()
	a.partitionPrefixes.Range(func(key, value any) bool {
		if value.(*rateLimitPrefixSlot).lastSeen.Load() <= cutoff && a.partitionPrefixes.CompareAndDelete(key, value) {
			a.partitionPrefixCount.Add(-1)
		}
		return true
	})
}

// partitionPrefixTracked reports whether key currently holds a slot.
func (a *RateLimitAccounting) partitionPrefixTracked(key rateLimitPrefixKey) bool {
	_, ok := a.partitionPrefixes.Load(key)
	return ok
}

// rateLimitStreamPrefix keys the partition stream by the partition prefix when
// one is set; every other dimension keeps the observation prefix.
func rateLimitStreamPrefix(dimension RateLimitDimension, prefix, partitionPrefix string) string {
	if dimension == RateLimitPartition && partitionPrefix != "" {
		return partitionPrefix
	}
	return prefix
}

type rateLimitRoundTripper struct {
	next http.RoundTripper
}

type rateLimitRequestInferenceKey struct{}

// WithRateLimitRequestInference registers a fallback that NewRateLimitRoundTripper
// calls for requests without a WithRateLimitAttempt annotation. infer returns
// the request context, annotated only when the request should be accounted.
func WithRateLimitRequestInference(ctx context.Context, infer func(*http.Request) context.Context) context.Context {
	return context.WithValue(ctx, rateLimitRequestInferenceKey{}, infer)
}

// NewRateLimitRoundTripper wraps an HTTP transport and records requests
// annotated with WithRateLimitAttempt or by a WithRateLimitRequestInference
// fallback.
func NewRateLimitRoundTripper(next http.RoundTripper) http.RoundTripper {
	if next == nil {
		next = http.DefaultTransport
	}
	if _, ok := next.(rateLimitRoundTripper); ok {
		return next
	}
	return rateLimitRoundTripper{next: next}
}

// RoundTrip admits, forwards, and records an annotated request. Admission
// waits only in adaptive enforce mode, before the attempt is marked in flight.
func (t rateLimitRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	ctx := request.Context()
	_, metadata, _, annotated := RateLimitAttemptFromContext(ctx)
	if !annotated {
		if infer, ok := ctx.Value(rateLimitRequestInferenceKey{}).(func(*http.Request) context.Context); ok {
			ctx = infer(request)
			_, metadata, _, annotated = RateLimitAttemptFromContext(ctx)
		}
	}
	attemptStarted := false
	if annotated {
		if err := AdmitRateLimitAttempt(ctx); err != nil {
			// RoundTripper must close the request body even on errors.
			if request.Body != nil {
				_ = request.Body.Close()
			}
			return nil, err
		}
		if err := RecordRateLimitAttemptStarted(ctx, time.Now()); err != nil {
			LogRateLimitObservationError(nil, "S3 transport attempt start", metadata.Operation, err)
		} else {
			attemptStarted = true
		}
	}

	response, requestErr := t.next.RoundTrip(request)
	if !annotated {
		return response, requestErr
	}

	var observationErr error
	if response == nil {
		if requestErr != nil {
			observationErr = ObserveRateLimitTransportFailureFromContext(ctx)
		}
	} else {
		observationErr = ObserveRateLimitHTTPResponseFromContext(ctx, response)
	}
	if observationErr != nil {
		LogRateLimitObservationError(nil, "S3 transport observation", metadata.Operation, observationErr)
	}
	if attemptStarted {
		if err := RecordRateLimitAttemptFinished(ctx, time.Now()); err != nil {
			LogRateLimitObservationError(nil, "S3 transport attempt finish", metadata.Operation, err)
		}
	}
	return response, requestErr
}

// ObserveRateLimitHTTPResponse classifies and records one completed HTTP
// attempt. Eligible dimensions receive denominator samples; only the primary
// classified throttle dimension receives a throttle numerator.
func ObserveRateLimitHTTPResponse(accounting *RateLimitAccounting, metadata RateLimitAttemptMetadata, classificationContext RateLimitClassificationContext, response *http.Response) error {
	return observeRateLimitHTTPResponse(accounting, metadata, classificationContext, nil, response)
}

// ObserveRateLimitHTTPResponseFromContext observes the response using the precomputed streams on ctx.
func ObserveRateLimitHTTPResponseFromContext(ctx context.Context, response *http.Response) error {
	accounting, attempt, ok := rateLimitAttemptFromContext(ctx)
	if !ok {
		return errors.New("rate-limit attempt annotation is missing from request context")
	}
	return observeRateLimitHTTPResponse(accounting, attempt.metadata, attempt.classification, attempt.evidenceKeys, response)
}

func observeRateLimitHTTPResponse(
	accounting *RateLimitAccounting,
	metadata RateLimitAttemptMetadata,
	classificationContext RateLimitClassificationContext,
	preparedKeys []rateLimitEvidenceKey,
	response *http.Response,
) error {
	return observeRateLimitHTTPResponseAt(accounting, metadata, classificationContext, preparedKeys, response, time.Now())
}

// observeRateLimitHTTPResponseAt classifies and records a response and its work
// at the supplied completion timestamp.
func observeRateLimitHTTPResponseAt(
	accounting *RateLimitAccounting,
	metadata RateLimitAttemptMetadata,
	classificationContext RateLimitClassificationContext,
	preparedKeys []rateLimitEvidenceKey,
	response *http.Response,
	observedAt time.Time,
) error {
	if response == nil {
		return errors.New("cannot observe rate-limit response: response is nil")
	}
	if err := metadata.Validate(); err != nil {
		return err
	}
	parsed, parseErr := parseRateLimitHTTPResponse(response, rateLimitErrorBodyNeeded(response, metadata))
	classification := ClassifyRateLimitResponse(parsed, classificationContext)
	if parseErr != nil {
		classification.Outcome = RateLimitOutcomeUnknown
		classification.Dimension = RateLimitUnknown
	}
	workStorage, workCount := rateLimitAttemptWork(metadata, classificationContext, classification.Outcome)

	isSourceProxy := metadata.Path == RateLimitServerSideCopy && metadata.SourceEndpoint != ""
	if isSourceProxy {
		targetOutcome := classification.Outcome
		targetThrottleDimension := classification.Dimension
		if classification.Side == RateLimitSource {
			targetOutcome = RateLimitOutcomeFailure
			targetThrottleDimension = RateLimitUnknown
		}
		if parseErr != nil {
			targetOutcome = RateLimitOutcomeUnknown
			targetThrottleDimension = RateLimitUnknown
		}
		var sampleStorage [10]rateLimitResponseSample
		samples := appendRateLimitResponseSamples(
			sampleStorage[:0],
			metadata,
			classificationContext,
			metadata.Side,
			metadata.Endpoint,
			metadata.Prefix,
			metadata.PartitionPrefix,
			classificationContext.Provider,
			targetOutcome,
			targetThrottleDimension,
			parsed.StatusCode,
			preparedKeys,
		)

		sourceOutcome := classification.Outcome
		sourceThrottleDimension := classification.Dimension
		sourceStatusCode := parsed.CopySourceStatusCode
		if classification.Side != RateLimitSource {
			sourceOutcome = classification.Outcome
			if sourceOutcome == RateLimitOutcomeThrottle {
				sourceOutcome = RateLimitOutcomeFailure
			}
			sourceThrottleDimension = RateLimitUnknown
			sourceStatusCode = parsed.StatusCode
		}
		if sourceStatusCode == 0 {
			sourceStatusCode = parsed.StatusCode
		}
		if parseErr != nil {
			sourceOutcome = RateLimitOutcomeUnknown
			sourceThrottleDimension = RateLimitUnknown
		}
		sourceProvider := classificationContext.SourceProvider
		if sourceProvider == "" {
			sourceProvider = classificationContext.Provider
		}
		samples = appendRateLimitResponseSamples(
			samples,
			metadata,
			classificationContext,
			RateLimitSource,
			metadata.SourceEndpoint,
			metadata.SourcePrefix,
			metadata.SourcePartitionPrefix,
			sourceProvider,
			sourceOutcome,
			sourceThrottleDimension,
			sourceStatusCode,
			preparedKeys,
		)
		if err := accounting.recordResponseSamples(samples, observedAt, workStorage[:workCount]); err != nil {
			return err
		}
	} else {
		endpoint := metadata.Endpoint
		prefix := metadata.Prefix
		partitionPrefix := metadata.PartitionPrefix
		if classification.Side == RateLimitSource && metadata.SourceEndpoint != "" {
			endpoint = metadata.SourceEndpoint
			partitionPrefix = metadata.SourcePartitionPrefix
		}
		if classification.Side == RateLimitSource && metadata.SourcePrefix != "" {
			prefix = metadata.SourcePrefix
		}
		var sampleStorage [5]rateLimitResponseSample
		samples := appendRateLimitResponseSamples(
			sampleStorage[:0],
			metadata,
			classificationContext,
			classification.Side,
			endpoint,
			prefix,
			partitionPrefix,
			classificationContext.Provider,
			classification.Outcome,
			classification.Dimension,
			parsed.StatusCode,
			preparedKeys,
		)
		if err := accounting.recordResponseSamples(samples, observedAt, workStorage[:workCount]); err != nil {
			return err
		}
	}
	if parseErr != nil {
		return parseErr
	}
	accounting.recordRateLimitGoodput(metadata, classificationContext, classification.Outcome)
	return nil
}

// appendRateLimitResponseSamples builds one outcome sample per eligible
// dimension, reusing prepared evidence keys when available.
func appendRateLimitResponseSamples(
	samples []rateLimitResponseSample,
	metadata RateLimitAttemptMetadata,
	classificationContext RateLimitClassificationContext,
	side RateLimitSide,
	endpoint string,
	prefix string,
	partitionPrefix string,
	provider RateLimitProvider,
	outcome RateLimitOutcome,
	throttleDimension RateLimitDimension,
	statusCode int,
	preparedKeys []rateLimitEvidenceKey,
) []rateLimitResponseSample {
	context := classificationContext
	context.Side = side
	context.Provider = provider
	sideMetadata := metadata
	sideMetadata.Side = side
	sideMetadata.Prefix = prefix
	dimensions := rateLimitObservationDimensions(sideMetadata, context, side)
	for _, dimension := range dimensions {
		streamOutcome := outcome
		if streamOutcome == RateLimitOutcomeThrottle && dimension != throttleDimension {
			streamOutcome = RateLimitOutcomeFailure
		}
		key := RateLimitStreamKey{
			Endpoint:     endpoint,
			Side:         side,
			TrafficClass: metadata.TrafficClass,
			Path:         metadata.Path,
			Dimension:    dimension,
			Prefix:       rateLimitStreamPrefix(dimension, prefix, partitionPrefix),
		}
		var ref rateLimitEvidenceKey
		found := false
		for _, prepared := range preparedKeys {
			if prepared.stream == key {
				ref = prepared
				found = true
				break
			}
		}
		if !found {
			ref = rateLimitEvidenceKey{stream: key, shard: rateLimitEvidenceShardIndex(key), provider: provider}
		}
		sample := rateLimitResponseSample{key: key, evidenceKey: ref, outcome: streamOutcome}
		if statusCode > 0 {
			sample.diagnostic = RateLimitDiagnosticKey{
				Stream:     key,
				Operation:  metadata.Operation,
				StatusCode: statusCode,
			}
			sample.hasDiagnostic = true
		}
		samples = append(samples, sample)
	}
	return samples
}

// ObserveRateLimitTransportFailure records an attempt that failed without an
// HTTP response.
func ObserveRateLimitTransportFailure(accounting *RateLimitAccounting, metadata RateLimitAttemptMetadata, classificationContext RateLimitClassificationContext) error {
	return observeRateLimitTransportFailure(
		accounting,
		metadata,
		classificationContext,
		rateLimitEvidenceStreamKeys(metadata, classificationContext),
	)
}

// ObserveRateLimitTransportFailureFromContext records a transport error for the annotated request in ctx.
func ObserveRateLimitTransportFailureFromContext(ctx context.Context) error {
	accounting, attempt, ok := rateLimitAttemptFromContext(ctx)
	if !ok {
		return errors.New("rate-limit attempt annotation is missing from request context")
	}
	return observeRateLimitTransportFailure(accounting, attempt.metadata, attempt.classification, attempt.evidenceKeys)
}

func observeRateLimitTransportFailure(
	accounting *RateLimitAccounting,
	metadata RateLimitAttemptMetadata,
	classificationContext RateLimitClassificationContext,
	preparedKeys []rateLimitEvidenceKey,
) error {
	return observeRateLimitTransportFailureAt(accounting, metadata, classificationContext, preparedKeys, time.Now())
}

// observeRateLimitTransportFailureAt records a response-free attempt and its
// offered work at the supplied completion timestamp.
func observeRateLimitTransportFailureAt(
	accounting *RateLimitAccounting,
	metadata RateLimitAttemptMetadata,
	classificationContext RateLimitClassificationContext,
	preparedKeys []rateLimitEvidenceKey,
	observedAt time.Time,
) error {
	if accounting == nil {
		return errors.New("rate-limit accounting is nil")
	}
	dimensions := rateLimitObservationDimensions(metadata, classificationContext, metadata.Side)
	provider := classificationContext.Provider
	if metadata.Side == RateLimitSource && classificationContext.SourceProvider != "" {
		provider = classificationContext.SourceProvider
	}
	var sampleStorage [5]rateLimitResponseSample
	samples := sampleStorage[:0]
	for _, dimension := range dimensions {
		key := RateLimitStreamKey{
			Endpoint:     metadata.Endpoint,
			Side:         metadata.Side,
			TrafficClass: metadata.TrafficClass,
			Path:         metadata.Path,
			Dimension:    dimension,
			Prefix:       rateLimitStreamPrefix(dimension, metadata.Prefix, metadata.PartitionPrefix),
		}
		ref := rateLimitEvidenceKey{stream: key, shard: rateLimitEvidenceShardIndex(key), provider: provider}
		for _, prepared := range preparedKeys {
			if prepared.stream == key {
				ref = prepared
				break
			}
		}
		samples = append(samples, rateLimitResponseSample{
			key: key, evidenceKey: ref, outcome: RateLimitOutcomeTransportFailure,
		})
	}
	workStorage, workCount := rateLimitAttemptWork(metadata, classificationContext, RateLimitOutcomeTransportFailure)
	return accounting.recordResponseSamples(samples, observedAt, workStorage[:workCount])
}

// rateLimitObservationDimensions selects the dimensions eligible for a sample.
func rateLimitObservationDimensions(metadata RateLimitAttemptMetadata, classification RateLimitClassificationContext, side RateLimitSide) []RateLimitDimension {
	if len(metadata.Dimensions) > 0 {
		return metadata.Dimensions
	}
	provider := classification.Provider
	if side == RateLimitSource && classification.SourceProvider != "" {
		provider = classification.SourceProvider
	}
	if provider == RateLimitProviderAzureFiles {
		return []RateLimitDimension{RateLimitBandwidth, RateLimitOps, RateLimitTimeout}
	}
	if provider != RateLimitProviderAzureBlob {
		return []RateLimitDimension{RateLimitOps, RateLimitTimeout}
	}
	if metadata.TrafficClass == RateLimitEnumeration {
		return []RateLimitDimension{RateLimitOps, RateLimitPartition, RateLimitTimeout}
	}
	return []RateLimitDimension{RateLimitBandwidth, RateLimitOps, RateLimitPartition, RateLimitEgress, RateLimitTimeout}
}

// RateLimitStreamKey identifies an independent response denominator. Dimension
// is part of the key so, for example, listing ops and copy ops never share a
// sample pool.
type RateLimitStreamKey struct {
	Endpoint     string
	Side         RateLimitSide
	TrafficClass RateLimitTrafficClass
	Path         RateLimitPath
	Dimension    RateLimitDimension
	Prefix       string
}

type RateLimitDiagnosticKey struct {
	Stream     RateLimitStreamKey
	Operation  string
	StatusCode int
}

// RateLimitResponseClassification is the primary interpretation of one HTTP
// response. For wrapped server-side source failures, Side and Dimension identify
// the source signal; callers may separately record the outer response as a
// classified non-throttle in the target stream.
type RateLimitResponseClassification struct {
	Outcome   RateLimitOutcome
	Side      RateLimitSide
	Dimension RateLimitDimension
}

// RateLimitHTTPResponse contains the bounded error details extracted from an
// HTTP response. RawErrorBody is limited to maxRateLimitErrorBodyBytes.
type RateLimitHTTPResponse struct {
	StatusCode             int
	ErrorCode              string
	ErrorMessage           string
	RawErrorBody           string
	CopySourceStatusCode   int
	CopySourceErrorCode    string
	CopySourceErrorMessage string
	RetryAfter             string
	ErrorBodyTruncated     bool
}

type rateLimitXMLResponseError struct {
	Code                   string `xml:"Code"`
	Message                string `xml:"Message"`
	CopySourceStatusCode   int    `xml:"CopySourceStatusCode"`
	CopySourceErrorCode    string `xml:"CopySourceErrorCode"`
	CopySourceErrorMessage string `xml:"CopySourceErrorMessage"`
}

type rateLimitJSONResponseError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type rateLimitResponseBody struct {
	io.Reader
	closer io.Closer
}

// Close releases the original response body after its bytes have been replayed.
func (b *rateLimitResponseBody) Close() error {
	return b.closer.Close()
}

// LogRateLimitObservationError reports annotation or observation failures as
// non-fatal warnings, at most once per minute across all adapters. The next
// emitted warning includes the number suppressed. A nil logger uses the current
// job logger. Stage and operation are internal labels, not request data.
func LogRateLimitObservationError(logger ILogger, stage, operation string, err error) {
	if err == nil {
		return
	}
	useJobLogger := logger == nil
	if useJobLogger {
		logger = AzcopyCurrentJobLogger
	}
	if logger == nil || !logger.ShouldLog(LogWarning) {
		return
	}

	const traceInterval = time.Minute
	rateLimitObservationTraceState.Lock()
	now := time.Now()
	if !rateLimitObservationTraceState.lastLog.IsZero() &&
		now.Sub(rateLimitObservationTraceState.lastLog) < traceInterval {
		rateLimitObservationTraceState.suppressed++
		rateLimitObservationTraceState.Unlock()
		return
	}
	suppressed := rateLimitObservationTraceState.suppressed
	rateLimitObservationTraceState.suppressed = 0
	rateLimitObservationTraceState.lastLog = now
	rateLimitObservationTraceState.Unlock()

	// Body-read errors originate outside accounting and may contain request data.
	if errors.Is(err, errRateLimitErrorBodyRead) {
		err = errRateLimitErrorBodyRead
	}
	message := fmt.Sprintf("[ratelimit] %s failed (operation=%q): %v", stage, operation, err)
	if suppressed > 0 {
		message += fmt.Sprintf(" (suppressed %d additional observation error(s))", suppressed)
	}
	if useJobLogger {
		LogToJobLogWithPrefix(message, LogWarning)
	} else {
		logger.Log(LogWarning, message)
	}
}

// ParseRateLimitHTTPResponse reads only bounded error details and restores the
// response body for downstream SDK handling. A body-read error is returned
// alongside the response metadata; callers must not interpret it as evidence
// that the request was successful or quiet.
func ParseRateLimitHTTPResponse(response *http.Response) (RateLimitHTTPResponse, error) {
	return parseRateLimitHTTPResponse(response, true)
}

// rateLimitErrorBodyNeeded reports whether the error body can change how a
// response to this attempt is classified. Only 429 and 503 consult the message
// to pick a throttle dimension; every other error status is a plain failure
// whatever the body says. A server-side copy is the exception: the service
// can wrap a failure of the copy source, identified in the body or headers,
// inside any error status, so its error bodies are always read.
func rateLimitErrorBodyNeeded(response *http.Response, metadata RateLimitAttemptMetadata) bool {
	if metadata.Path == RateLimitServerSideCopy && metadata.SourceEndpoint != "" {
		return true
	}
	if response.StatusCode == http.StatusTooManyRequests || response.StatusCode == http.StatusServiceUnavailable {
		return true
	}
	return response.Header.Get("x-ms-copy-source-status-code") != "" ||
		strings.EqualFold(response.Header.Get("x-ms-error-code"), "CannotVerifyCopySource")
}

// parseRateLimitHTTPResponse is ParseRateLimitHTTPResponse that, when readBody
// is false, leaves the body unread and returns only status and header details.
func parseRateLimitHTTPResponse(response *http.Response, readBody bool) (RateLimitHTTPResponse, error) {
	if response == nil {
		return RateLimitHTTPResponse{}, errors.New("cannot parse rate-limit details from a nil HTTP response")
	}

	parsed := RateLimitHTTPResponse{
		StatusCode:             response.StatusCode,
		ErrorCode:              response.Header.Get("x-ms-error-code"),
		CopySourceErrorCode:    response.Header.Get("x-ms-copy-source-error-code"),
		CopySourceErrorMessage: "",
		RetryAfter:             response.Header.Get("Retry-After"),
	}
	if parsed.ErrorCode == "" {
		parsed.ErrorCode = response.Header.Get("x-amz-error-code")
	}
	if status := response.Header.Get("x-ms-copy-source-status-code"); status != "" {
		parsed.CopySourceStatusCode, _ = strconv.Atoi(status)
	}

	if response.StatusCode < http.StatusBadRequest || !readBody {
		return parsed, nil
	}
	if response.Body == nil || response.Body == http.NoBody {
		// Bodyless errors, such as HEAD responses, carry Azure's message only
		// in the status reason phrase.
		parsed.ErrorMessage = rateLimitReasonPhrase(response)
		return parsed, nil
	}

	raw, readErr := io.ReadAll(io.LimitReader(response.Body, maxRateLimitErrorBodyBytes+1))
	response.Body = &rateLimitResponseBody{
		Reader: io.MultiReader(bytes.NewReader(raw), response.Body),
		closer: response.Body,
	}

	if len(raw) > maxRateLimitErrorBodyBytes {
		parsed.ErrorBodyTruncated = true
		raw = raw[:maxRateLimitErrorBodyBytes]
	}
	parsed.RawErrorBody = string(raw)
	extractRateLimitHTTPError(&parsed, raw)
	if parsed.ErrorMessage == "" {
		parsed.ErrorMessage = rateLimitReasonPhrase(response)
	}
	if readErr != nil {
		return parsed, fmt.Errorf("%w: %w", errRateLimitErrorBodyRead, readErr)
	}
	return parsed, nil
}

// rateLimitReasonPhrase returns a service-specific status reason, ignoring the
// standard text for the code, which carries no throttle dimension.
func rateLimitReasonPhrase(response *http.Response) string {
	reason := strings.TrimSpace(strings.TrimPrefix(response.Status, strconv.Itoa(response.StatusCode)))
	if strings.EqualFold(reason, http.StatusText(response.StatusCode)) {
		return ""
	}
	return reason
}

// extractRateLimitHTTPError fills provider error details from an XML or JSON body.
func extractRateLimitHTTPError(parsed *RateLimitHTTPResponse, body []byte) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return
	}

	switch trimmed[0] {
	case '<':
		var details rateLimitXMLResponseError
		if err := xml.Unmarshal(trimmed, &details); err == nil {
			if parsed.ErrorCode == "" {
				parsed.ErrorCode = details.Code
			}
			parsed.ErrorMessage = details.Message
			if parsed.CopySourceStatusCode == 0 {
				parsed.CopySourceStatusCode = details.CopySourceStatusCode
			}
			if parsed.CopySourceErrorCode == "" {
				parsed.CopySourceErrorCode = details.CopySourceErrorCode
			}
			if parsed.CopySourceErrorMessage == "" {
				parsed.CopySourceErrorMessage = details.CopySourceErrorMessage
			}
		}
	case '{':
		var details rateLimitJSONResponseError
		if err := json.Unmarshal(trimmed, &details); err == nil {
			if parsed.ErrorCode == "" {
				parsed.ErrorCode = details.Code
			}
			parsed.ErrorMessage = details.Message
		}
	}

	if parsed.ErrorMessage == "" {
		parsed.ErrorMessage = strings.TrimSpace(string(trimmed))
	}
}

// RateLimitProvider selects the provider-specific interpretation of 429 and
// 503 responses. All S3 endpoints share one rate-limit profile.
type RateLimitProvider string

const (
	RateLimitProviderAzureBlob  RateLimitProvider = "azure-blob"
	RateLimitProviderAzureFiles RateLimitProvider = "azure-files"
	RateLimitProviderS3         RateLimitProvider = "s3"
)

// RateLimitClassificationContext describes who produced a response. Provider is
// the endpoint that received the request. SourceProvider interprets source
// status wrapped in an Azure CannotVerifyCopySource response; when empty, it
// defaults to Provider.
type RateLimitClassificationContext struct {
	Side           RateLimitSide
	Provider       RateLimitProvider
	SourceProvider RateLimitProvider
}

type rateLimitProviderProfile struct {
	// every503IsThrottle treats any 503 as a throttle. Otherwise only 503s with
	// a code in throttle503Codes qualify; other 503s are unknown outcomes.
	every503IsThrottle bool
	// messageClassifiedThrottle requires Azure Files throttle text to identify
	// a known bandwidth or ops dimension before treating 429/503 as a throttle.
	messageClassifiedThrottle bool
	throttle503Codes          []string
	throttleDimension         func(errorCode, message string) RateLimitDimension
}

// s3ThrottleErrorCodes is shared by every S3-compatible provider (AWS, GCS,
// OCI, IBM, Alibaba, MinIO and unrecognized endpoints). A 503 without one of
// these codes (for example ServiceUnavailable) may be an outage, so it is not
// evidence of a rate limit.
var s3ThrottleErrorCodes = []string{"SlowDown", "TooManyRequests", "RequestLimitExceeded", "Throttling", "ThrottlingException"}

var azureBlobRateLimitProfile = rateLimitProviderProfile{
	every503IsThrottle: true,
	throttleDimension:  azureBlobThrottleDimension,
}

var azureFilesRateLimitProfile = rateLimitProviderProfile{
	messageClassifiedThrottle: true,
	throttleDimension:         azureFilesThrottleDimension,
}

var s3RateLimitProfile = rateLimitProviderProfile{
	throttle503Codes: s3ThrottleErrorCodes,
	throttleDimension: func(string, string) RateLimitDimension {
		return RateLimitOps
	},
}

// rateLimitProfileFor returns the shared classification rules for a provider.
func rateLimitProfileFor(provider RateLimitProvider) rateLimitProviderProfile {
	switch provider {
	case RateLimitProviderAzureBlob:
		return azureBlobRateLimitProfile
	case RateLimitProviderAzureFiles:
		return azureFilesRateLimitProfile
	default:
		return s3RateLimitProfile
	}
}

// azureBlobThrottleDimension maps an Azure Blob throttle message to its dimension.
func azureBlobThrottleDimension(_ string, message string) RateLimitDimension {
	lowerMessage := strings.ToLower(message)
	switch {
	case strings.Contains(lowerMessage, "ingress is over the account"):
		return RateLimitBandwidth
	case strings.Contains(lowerMessage, "egress is over the account"):
		return RateLimitEgress
	case strings.Contains(lowerMessage, "operations per second"):
		return RateLimitOps
	default:
		return RateLimitPartition
	}
}

// azureFilesThrottleDimension maps the legacy Azure Files response messages to
// the ops or bandwidth dimension while leaving unrecognized messages unknown.
func azureFilesThrottleDimension(_ string, message string) RateLimitDimension {
	lowerMessage := strings.ToLower(message)
	switch {
	case strings.Contains(lowerMessage, "operations per second is over the account limit"):
		return RateLimitOps
	case strings.Contains(lowerMessage, "gress is over the account limit"):
		return RateLimitBandwidth
	default:
		return RateLimitUnknown
	}
}

// ClassifyRateLimitResponse applies common status rules and provider-specific
// throttle semantics:
//   - 2xx: success
//   - 429: throttle for every provider
//   - 503: throttle for Azure Blob; for S3-compatible providers only with a
//     throttle error code, otherwise unknown
//   - 500/504: failure with a timeout dimension (diagnostic only)
//   - other statuses: failure
//
// CannotVerifyCopySource responses are classified against the wrapped source
// status using SourceProvider. Operation and stream routing remain caller-owned.
func ClassifyRateLimitResponse(response RateLimitHTTPResponse, ctx RateLimitClassificationContext) RateLimitResponseClassification {
	side := ctx.Side
	if response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices {
		return RateLimitResponseClassification{Outcome: RateLimitOutcomeSuccess, Side: side}
	}

	statusCode := response.StatusCode
	errorCode := response.ErrorCode
	message := response.ErrorMessage
	provider := ctx.Provider

	if strings.EqualFold(errorCode, "CannotVerifyCopySource") {
		side = RateLimitSource
		statusCode = response.CopySourceStatusCode
		errorCode = response.CopySourceErrorCode
		message = response.CopySourceErrorMessage
		if ctx.SourceProvider != "" {
			provider = ctx.SourceProvider
		}
		if statusCode == 0 {
			return RateLimitResponseClassification{Outcome: RateLimitOutcomeUnknown, Side: side, Dimension: RateLimitUnknown}
		}
		if statusCode == http.StatusForbidden || statusCode == http.StatusNotFound {
			return RateLimitResponseClassification{Outcome: RateLimitOutcomeFailure, Side: side}
		}
	}

	profile := rateLimitProfileFor(provider)
	switch statusCode {
	case http.StatusTooManyRequests:
		dimension := profile.throttleDimension(errorCode, message)
		if profile.messageClassifiedThrottle && dimension == RateLimitUnknown {
			return RateLimitResponseClassification{Outcome: RateLimitOutcomeUnknown, Side: side, Dimension: RateLimitUnknown}
		}
		return RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: side, Dimension: dimension}
	case http.StatusServiceUnavailable:
		dimension := profile.throttleDimension(errorCode, message)
		if profile.every503IsThrottle ||
			rateLimitCodeIn(errorCode, profile.throttle503Codes) ||
			(profile.messageClassifiedThrottle && dimension != RateLimitUnknown) {
			return RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: side, Dimension: dimension}
		}
		return RateLimitResponseClassification{Outcome: RateLimitOutcomeUnknown, Side: side, Dimension: RateLimitUnknown}
	case http.StatusInternalServerError, http.StatusGatewayTimeout:
		return RateLimitResponseClassification{Outcome: RateLimitOutcomeFailure, Side: side, Dimension: RateLimitTimeout}
	default:
		return RateLimitResponseClassification{Outcome: RateLimitOutcomeFailure, Side: side}
	}
}

// rateLimitCodeIn reports whether code matches one of codes, ignoring case.
func rateLimitCodeIn(code string, codes []string) bool {
	for _, candidate := range codes {
		if strings.EqualFold(code, candidate) {
			return true
		}
	}
	return false
}

// ClassifyBlobRateLimitResponse applies Azure Blob semantics to both the
// request endpoint and any wrapped copy source.
func ClassifyBlobRateLimitResponse(response RateLimitHTTPResponse, requestSide RateLimitSide) RateLimitResponseClassification {
	return ClassifyRateLimitResponse(response, RateLimitClassificationContext{
		Side:     requestSide,
		Provider: RateLimitProviderAzureBlob,
	})
}

// ClassifyAzureFilesThrottle preserves the existing Azure Files response
// classification while making it available alongside shared HTTP parsing.
func ClassifyAzureFilesThrottle(statusCode int, message string) ThrottleKind {
	classification := ClassifyRateLimitResponse(RateLimitHTTPResponse{
		StatusCode:   statusCode,
		ErrorMessage: message,
	}, RateLimitClassificationContext{
		Side:     RateLimitTarget,
		Provider: RateLimitProviderAzureFiles,
	})
	if classification.Outcome == RateLimitOutcomeUnknown &&
		(statusCode == http.StatusTooManyRequests || statusCode == http.StatusServiceUnavailable) {
		return ThrottleUnknown
	}
	if classification.Outcome != RateLimitOutcomeThrottle {
		return ThrottleNone
	}
	switch classification.Dimension {
	case RateLimitOps:
		return ThrottleIops
	case RateLimitBandwidth:
		return ThrottleBandwidth
	default:
		return ThrottleUnknown
	}
}

type RateLimitResponseCounts struct {
	Responses         uint64
	Successes         uint64
	Throttles         uint64
	Unknown           uint64
	TransportFailures uint64
}

// RateLimitWorkDimension identifies the units controlled by a work-rate series.
type RateLimitWorkDimension string

const (
	RateLimitWorkBandwidth RateLimitWorkDimension = "bandwidth"
	RateLimitWorkOps       RateLimitWorkDimension = "ops"
	RateLimitWorkPrefix    RateLimitWorkDimension = "prefix"
	RateLimitWorkRequests  RateLimitWorkDimension = "requests"
)

// RateLimitWorkKey scopes work totals to the endpoint, side, traffic class,
// request path, controller dimension, and optional provider prefix.
type RateLimitWorkKey struct {
	Endpoint     string
	Side         RateLimitSide
	TrafficClass RateLimitTrafficClass
	Path         RateLimitPath
	Dimension    RateLimitWorkDimension
	Prefix       string
}

// RateLimitWorkCounts holds cumulative offered and successful units for a key.
type RateLimitWorkCounts struct {
	OfferedUnits uint64
	GoodputUnits uint64
}

type rateLimitResponseSample struct {
	key           RateLimitStreamKey
	evidenceKey   rateLimitEvidenceKey
	outcome       RateLimitOutcome
	diagnostic    RateLimitDiagnosticKey
	hasDiagnostic bool
}

// RateLimitAccounting stores classified response counts, cumulative work units,
// and bounded work-rate history. It is agnostic to scheduling and controller policy.
type RateLimitAccounting struct {
	traceActivationOnce sync.Once
	evidenceTickerOnce  sync.Once
	// The cumulative counters are lock-free: attempts to one endpoint all hit
	// the same few streams, so any mutex around them serializes every worker.
	// A snapshot may observe one attempt's counters partly applied.
	responses   rateLimitCounterMap[RateLimitStreamKey, rateLimitResponseTotals]
	diagnostics rateLimitCounterMap[RateLimitDiagnosticKey, atomic.Uint64]
	work        rateLimitCounterMap[RateLimitWorkKey, rateLimitWorkTotals]
	goodput     rateLimitCounterMap[rateLimitGoodputKey, atomic.Uint64]
	// workMu protects workHistory. Recording an attempt whose second and key
	// are already tracked takes the read lock; the one-second controller tick,
	// history advance and first-use paths take the write lock.
	workMu      sync.RWMutex
	workHistory rateLimitWorkHistory
	evidence    *rateLimitEvidenceCollector
	// partitionPrefixes maps tracked rateLimitPrefixKey groups to their
	// *rateLimitPrefixSlot; at most rateLimitMaxPartitionPrefixes at once.
	partitionPrefixes    sync.Map
	partitionPrefixCount atomic.Int64
	// adaptive is nil when AZCOPY_RATE_LIMIT_ADAPTIVE is off.
	adaptive *rateLimitAdaptive
}

// rateLimitResponseTotals is the atomic form of RateLimitResponseCounts.
type rateLimitResponseTotals struct {
	responses, successes, throttles, unknown, transportFailures atomic.Uint64
}

func (t *rateLimitResponseTotals) add(outcome RateLimitOutcome) {
	switch outcome {
	case RateLimitOutcomeSuccess:
		t.responses.Add(1)
		t.successes.Add(1)
	case RateLimitOutcomeFailure:
		t.responses.Add(1)
	case RateLimitOutcomeThrottle:
		t.responses.Add(1)
		t.throttles.Add(1)
	case RateLimitOutcomeUnknown:
		t.unknown.Add(1)
	case RateLimitOutcomeTransportFailure:
		t.transportFailures.Add(1)
	}
}

func (t *rateLimitResponseTotals) load() RateLimitResponseCounts {
	return RateLimitResponseCounts{
		Responses: t.responses.Load(), Successes: t.successes.Load(), Throttles: t.throttles.Load(),
		Unknown: t.unknown.Load(), TransportFailures: t.transportFailures.Load(),
	}
}

// rateLimitWorkTotals is the atomic form of RateLimitWorkCounts.
type rateLimitWorkTotals struct {
	offered, goodput atomic.Uint64
}

// rateLimitCounterMap maps a key to a counter that is created on first use and
// never removed, so a looked-up pointer stays valid and is updated atomically.
// Lookups of existing counters take only a read lock.
type rateLimitCounterMap[K comparable, V any] struct {
	mu sync.RWMutex
	m  map[K]*V
}

func (c *rateLimitCounterMap[K, V]) get(key K) *V {
	c.mu.RLock()
	counter := c.m[key]
	c.mu.RUnlock()
	if counter != nil {
		return counter
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if counter = c.m[key]; counter == nil {
		if c.m == nil {
			c.m = make(map[K]*V)
		}
		counter = new(V)
		c.m[key] = counter
	}
	return counter
}

func (c *rateLimitCounterMap[K, V]) each(visit func(K, *V)) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for key, counter := range c.m {
		visit(key, counter)
	}
}

// NewRateLimitAccounting creates empty passive-observation counters.
func NewRateLimitAccounting() *RateLimitAccounting {
	return &RateLimitAccounting{
		workHistory: newRateLimitWorkHistory(),
		evidence:    newRateLimitEvidenceCollector(),
	}
}

// RecordResponse adds one response outcome to the specified stream.
func (a *RateLimitAccounting) RecordResponse(key RateLimitStreamKey, outcome RateLimitOutcome) error {
	return a.RecordResponseAt(key, outcome, time.Now())
}

// RecordResponseAt adds one outcome using its observation time for evidence pooling.
func (a *RateLimitAccounting) RecordResponseAt(key RateLimitStreamKey, outcome RateLimitOutcome, observedAt time.Time) error {
	if a == nil {
		return errors.New("rate-limit accounting is nil")
	}
	if err := validateRateLimitStreamKey(key); err != nil {
		return err
	}
	return a.recordResponseSamples([]rateLimitResponseSample{{
		key:         key,
		evidenceKey: rateLimitEvidenceKey{stream: key, shard: rateLimitEvidenceShardIndex(key)},
		outcome:     outcome,
	}}, observedAt, nil)
}

// recordResponseSamples atomically updates cumulative response/work counters,
// then updates bounded evidence windows for the same response timestamp.
func (a *RateLimitAccounting) recordResponseSamples(samples []rateLimitResponseSample, observedAt time.Time, work []rateLimitWorkDelta) error {
	if a == nil {
		return errors.New("rate-limit accounting is nil")
	}
	for _, sample := range samples {
		if err := validateRateLimitStreamKey(sample.key); err != nil {
			return err
		}
		if sample.outcome < RateLimitOutcomeSuccess || sample.outcome > RateLimitOutcomeTransportFailure {
			return fmt.Errorf("invalid rate-limit response outcome %d", sample.outcome)
		}
		if sample.hasDiagnostic {
			if err := validateRateLimitStreamKey(sample.diagnostic.Stream); err != nil {
				return err
			}
			if sample.diagnostic.Operation == "" {
				return errors.New("rate-limit diagnostic operation is required")
			}
			if sample.diagnostic.StatusCode < http.StatusOK || sample.diagnostic.StatusCode > 999 {
				return fmt.Errorf("invalid rate-limit diagnostic status code %d", sample.diagnostic.StatusCode)
			}
		}
	}

	for _, sample := range samples {
		a.responses.get(sample.key).add(sample.outcome)
		if sample.hasDiagnostic {
			a.diagnostics.get(sample.diagnostic).Add(1)
		}
	}
	for _, delta := range work {
		totals := a.work.get(delta.key)
		totals.offered.Add(delta.offered)
		totals.goodput.Add(delta.goodput)
		a.recordWorkHistory(delta.key, delta.offered, delta.goodput, observedAt)
	}

	if a.evidence != nil {
		a.evidence.recordResponses(samples, observedAt)
	}
	return nil
}

// RecordDiagnostic increments the operation/status counter for one HTTP response.
func (a *RateLimitAccounting) RecordDiagnostic(key RateLimitDiagnosticKey) error {
	if a == nil {
		return errors.New("rate-limit accounting is nil")
	}
	if err := validateRateLimitStreamKey(key.Stream); err != nil {
		return err
	}
	if key.Operation == "" {
		return errors.New("rate-limit diagnostic operation is required")
	}
	if key.StatusCode < http.StatusOK || key.StatusCode > 999 {
		return fmt.Errorf("invalid rate-limit diagnostic status code %d", key.StatusCode)
	}
	a.diagnostics.get(key).Add(1)
	return nil
}

// RecordOfferedWork adds non-negative offered work units to the given work stream.
func (a *RateLimitAccounting) RecordOfferedWork(key RateLimitWorkKey, units int64) error {
	return a.recordWork(key, units, false)
}

// RecordGoodput adds non-negative successfully completed work units to a stream.
func (a *RateLimitAccounting) RecordGoodput(key RateLimitWorkKey, units int64) error {
	return a.recordWork(key, units, true)
}

// recordWork validates and atomically adds offered or completed work units.
// recordWork adds caller-supplied work to cumulative totals and the current
// history bucket.
func (a *RateLimitAccounting) recordWork(key RateLimitWorkKey, units int64, goodput bool) error {
	if a == nil {
		return errors.New("rate-limit accounting is nil")
	}
	if err := validateRateLimitWorkKey(key); err != nil {
		return err
	}
	if units < 0 {
		return fmt.Errorf("rate-limit work units must be non-negative, got %d", units)
	}

	totals := a.work.get(key)
	var delta rateLimitWorkDelta
	delta.key = key
	if goodput {
		totals.goodput.Add(uint64(units))
		delta.goodput = uint64(units)
	} else {
		totals.offered.Add(uint64(units))
		delta.offered = uint64(units)
	}
	a.recordWorkHistory(delta.key, delta.offered, delta.goodput, time.Now())
	return nil
}

// ResponseSnapshot returns a copy of the response counts grouped by stream.
func (a *RateLimitAccounting) ResponseSnapshot() map[RateLimitStreamKey]RateLimitResponseCounts {
	if a == nil {
		return nil
	}
	snapshot := make(map[RateLimitStreamKey]RateLimitResponseCounts)
	a.responses.each(func(key RateLimitStreamKey, totals *rateLimitResponseTotals) {
		snapshot[key] = totals.load()
	})
	return snapshot
}

// DiagnosticSnapshot returns a copy of the operation/status counts.
func (a *RateLimitAccounting) DiagnosticSnapshot() map[RateLimitDiagnosticKey]uint64 {
	if a == nil {
		return nil
	}
	snapshot := make(map[RateLimitDiagnosticKey]uint64)
	a.diagnostics.each(func(key RateLimitDiagnosticKey, count *atomic.Uint64) {
		snapshot[key] = count.Load()
	})
	return snapshot
}

// WorkSnapshot returns a copy of the offered-work and goodput counts.
func (a *RateLimitAccounting) WorkSnapshot() map[RateLimitWorkKey]RateLimitWorkCounts {
	if a == nil {
		return nil
	}
	snapshot := make(map[RateLimitWorkKey]RateLimitWorkCounts)
	a.work.each(func(key RateLimitWorkKey, totals *rateLimitWorkTotals) {
		snapshot[key] = RateLimitWorkCounts{OfferedUnits: totals.offered.Load(), GoodputUnits: totals.goodput.Load()}
	})
	return snapshot
}

// validateRateLimitStreamKey checks that a response stream has a complete identity.
func validateRateLimitStreamKey(key RateLimitStreamKey) error {
	if key.Endpoint == "" {
		return errors.New("rate-limit stream endpoint is required")
	}
	if key.Side != RateLimitSource && key.Side != RateLimitTarget {
		return fmt.Errorf("invalid rate-limit stream side %q", key.Side)
	}
	if key.TrafficClass != RateLimitCopy && key.TrafficClass != RateLimitEnumeration {
		return fmt.Errorf("invalid rate-limit traffic class %q", key.TrafficClass)
	}
	if key.Path == "" {
		return errors.New("rate-limit stream path is required")
	}
	if key.Dimension == "" {
		return errors.New("rate-limit stream dimension is required")
	}
	return nil
}

// validateRateLimitWorkKey checks that work dimensions and prefix fields agree.
func validateRateLimitWorkKey(key RateLimitWorkKey) error {
	switch key.Dimension {
	case RateLimitWorkBandwidth, RateLimitWorkOps:
		if key.Prefix != "" {
			return fmt.Errorf("prefix is only valid for prefix work, got %q", key.Prefix)
		}
	case RateLimitWorkPrefix:
		if key.Prefix == "" {
			return errors.New("prefix is required for prefix work")
		}
	case RateLimitWorkRequests:
	default:
		return fmt.Errorf("invalid rate-limit work dimension %q", key.Dimension)
	}
	return nil
}
