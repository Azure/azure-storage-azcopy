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
	"time"
)

const maxRateLimitErrorBodyBytes = 64 * 1024

type RateLimitSide string

const (
	RateLimitSource RateLimitSide = "src"
	RateLimitTarget RateLimitSide = "dst"
)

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
	Dimensions     []RateLimitDimension
	Bytes          int64
	Ops            int64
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
}

// WithRateLimitAccounting binds worker-local accounting to a job context.
func WithRateLimitAccounting(ctx context.Context, accounting *RateLimitAccounting) context.Context {
	return context.WithValue(ctx, rateLimitAccountingContextKey{}, accounting)
}

// WithRateLimitAttempt annotates an SDK call so its per-retry policy can record
// each HTTP attempt. The context must already carry job-local accounting.
// The first successful annotation logs that passive observation is active.
func WithRateLimitAttempt(ctx context.Context, metadata RateLimitAttemptMetadata, classification RateLimitClassificationContext) (context.Context, error) {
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
	accounting.traceActivationOnce.Do(func() {
		LogToJobLogWithPrefix("[ratelimit] passive observation active for "+string(metadata.TrafficClass)+" requests", LogInfo)
	})
	metadata.Dimensions = append([]RateLimitDimension(nil), metadata.Dimensions...)
	return context.WithValue(ctx, rateLimitAttemptContextKey{}, rateLimitAttemptContext{
		metadata:       metadata,
		classification: classification,
	}), nil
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
	accounting, ok := RateLimitAccountingFromContext(ctx)
	if !ok {
		return nil, RateLimitAttemptMetadata{}, RateLimitClassificationContext{}, false
	}
	attempt, ok := ctx.Value(rateLimitAttemptContextKey{}).(rateLimitAttemptContext)
	if !ok {
		return nil, RateLimitAttemptMetadata{}, RateLimitClassificationContext{}, false
	}
	return accounting, attempt.metadata, attempt.classification, true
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

// RateLimitS3Prefix returns an observation grouping prefix only for AWS, whose
// documented request scaling scope is prefix-based. Other providers remain
// grouped at their bucket/endpoint scope.
func RateLimitS3Prefix(provider S3ProviderKind, objectKey string) string {
	if provider != S3ProviderAWS {
		return ""
	}
	if slash := strings.IndexByte(objectKey, '/'); slash >= 0 {
		return objectKey[:slash+1]
	}
	return ""
}

type rateLimitRoundTripper struct {
	next http.RoundTripper
}

// NewRateLimitRoundTripper wraps an HTTP transport and records only requests
// explicitly annotated with WithRateLimitAttempt.
func NewRateLimitRoundTripper(next http.RoundTripper) http.RoundTripper {
	if next == nil {
		next = http.DefaultTransport
	}
	if _, ok := next.(rateLimitRoundTripper); ok {
		return next
	}
	return rateLimitRoundTripper{next: next}
}

// RoundTrip forwards the request and records its annotated HTTP outcome.
func (t rateLimitRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	response, requestErr := t.next.RoundTrip(request)
	accounting, metadata, classification, ok := RateLimitAttemptFromContext(request.Context())
	if !ok {
		return response, requestErr
	}

	var observationErr error
	if response == nil {
		if requestErr != nil {
			observationErr = ObserveRateLimitTransportFailure(accounting, metadata, classification)
		}
	} else {
		observationErr = ObserveRateLimitHTTPResponse(accounting, metadata, classification, response)
	}
	if observationErr != nil {
		LogRateLimitObservationError(nil, "S3 transport observation", metadata.Operation, observationErr)
	}
	return response, requestErr
}

// ObserveRateLimitHTTPResponse classifies and records one completed HTTP
// attempt. Eligible dimensions receive denominator samples; only the primary
// classified throttle dimension receives a throttle numerator.
func ObserveRateLimitHTTPResponse(accounting *RateLimitAccounting, metadata RateLimitAttemptMetadata, classificationContext RateLimitClassificationContext, response *http.Response) error {
	if response == nil {
		return errors.New("cannot observe rate-limit response: response is nil")
	}
	if err := metadata.Validate(); err != nil {
		return err
	}
	parsed, parseErr := ParseRateLimitHTTPResponse(response)
	classification := ClassifyRateLimitResponse(parsed, classificationContext)
	dimensions := rateLimitObservationDimensions(metadata, classificationContext, classification.Side)
	if parseErr != nil {
		classification.Outcome = RateLimitOutcomeUnknown
		classification.Dimension = RateLimitUnknown
	}

	endpoint := metadata.Endpoint
	prefix := metadata.Prefix
	if classification.Side == RateLimitSource && metadata.SourceEndpoint != "" {
		endpoint = metadata.SourceEndpoint
	}
	if classification.Side == RateLimitSource && metadata.SourcePrefix != "" {
		prefix = metadata.SourcePrefix
	}
	for _, dimension := range dimensions {
		outcome := classification.Outcome
		if outcome == RateLimitOutcomeThrottle && dimension != classification.Dimension {
			outcome = RateLimitOutcomeFailure
		}
		key := RateLimitStreamKey{
			Endpoint:     endpoint,
			Side:         classification.Side,
			TrafficClass: metadata.TrafficClass,
			Path:         metadata.Path,
			Dimension:    dimension,
			Prefix:       prefix,
		}
		if err := accounting.RecordResponse(key, outcome); err != nil {
			return err
		}
		if err := accounting.RecordDiagnostic(RateLimitDiagnosticKey{
			Stream:     key,
			Operation:  metadata.Operation,
			StatusCode: parsed.StatusCode,
		}); err != nil {
			return err
		}
	}
	if parseErr != nil {
		return parseErr
	}
	return nil
}

// ObserveRateLimitTransportFailure records an attempt that failed without an
// HTTP response.
func ObserveRateLimitTransportFailure(accounting *RateLimitAccounting, metadata RateLimitAttemptMetadata, classificationContext RateLimitClassificationContext) error {
	if accounting == nil {
		return errors.New("rate-limit accounting is nil")
	}
	for _, dimension := range rateLimitObservationDimensions(metadata, classificationContext, metadata.Side) {
		if err := accounting.RecordResponse(RateLimitStreamKey{
			Endpoint:     metadata.Endpoint,
			Side:         metadata.Side,
			TrafficClass: metadata.TrafficClass,
			Path:         metadata.Path,
			Dimension:    dimension,
			Prefix:       metadata.Prefix,
		}, RateLimitOutcomeTransportFailure); err != nil {
			return err
		}
	}
	return nil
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

	if response.StatusCode < http.StatusBadRequest || response.Body == nil || response.Body == http.NoBody {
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
	if readErr != nil {
		return parsed, fmt.Errorf("%w: %w", errRateLimitErrorBodyRead, readErr)
	}
	return parsed, nil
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

type RateLimitWorkDimension string

const (
	RateLimitWorkBandwidth RateLimitWorkDimension = "bandwidth"
	RateLimitWorkOps       RateLimitWorkDimension = "ops"
	RateLimitWorkPrefix    RateLimitWorkDimension = "prefix"
)

type RateLimitWorkKey struct {
	Dimension RateLimitWorkDimension
	Prefix    string
}

type RateLimitWorkCounts struct {
	OfferedUnits uint64
	GoodputUnits uint64
}

// RateLimitAccounting stores classified response counts and work rates' raw
// units. It is intentionally agnostic to scheduling and controller policy.
type RateLimitAccounting struct {
	traceActivationOnce sync.Once
	mu                  sync.Mutex
	responses           map[RateLimitStreamKey]RateLimitResponseCounts
	diagnostics         map[RateLimitDiagnosticKey]uint64
	work                map[RateLimitWorkKey]RateLimitWorkCounts
}

// NewRateLimitAccounting creates empty passive-observation counters.
func NewRateLimitAccounting() *RateLimitAccounting {
	return &RateLimitAccounting{
		responses:   make(map[RateLimitStreamKey]RateLimitResponseCounts),
		diagnostics: make(map[RateLimitDiagnosticKey]uint64),
		work:        make(map[RateLimitWorkKey]RateLimitWorkCounts),
	}
}

// RecordResponse adds one response outcome to the specified stream.
func (a *RateLimitAccounting) RecordResponse(key RateLimitStreamKey, outcome RateLimitOutcome) error {
	if a == nil {
		return errors.New("rate-limit accounting is nil")
	}
	if err := validateRateLimitStreamKey(key); err != nil {
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()
	counts := a.responses[key]
	switch outcome {
	case RateLimitOutcomeSuccess:
		counts.Responses++
		counts.Successes++
	case RateLimitOutcomeFailure:
		counts.Responses++
	case RateLimitOutcomeThrottle:
		counts.Responses++
		counts.Throttles++
	case RateLimitOutcomeUnknown:
		counts.Unknown++
	case RateLimitOutcomeTransportFailure:
		counts.TransportFailures++
	default:
		return fmt.Errorf("invalid rate-limit response outcome %d", outcome)
	}
	a.responses[key] = counts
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
	a.mu.Lock()
	defer a.mu.Unlock()
	a.diagnostics[key]++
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

	a.mu.Lock()
	defer a.mu.Unlock()
	counts := a.work[key]
	if goodput {
		counts.GoodputUnits += uint64(units)
	} else {
		counts.OfferedUnits += uint64(units)
	}
	a.work[key] = counts
	return nil
}

// ResponseSnapshot returns a copy of the response counts grouped by stream.
func (a *RateLimitAccounting) ResponseSnapshot() map[RateLimitStreamKey]RateLimitResponseCounts {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	snapshot := make(map[RateLimitStreamKey]RateLimitResponseCounts, len(a.responses))
	for key, counts := range a.responses {
		snapshot[key] = counts
	}
	return snapshot
}

// DiagnosticSnapshot returns a copy of the operation/status counts.
func (a *RateLimitAccounting) DiagnosticSnapshot() map[RateLimitDiagnosticKey]uint64 {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	snapshot := make(map[RateLimitDiagnosticKey]uint64, len(a.diagnostics))
	for key, count := range a.diagnostics {
		snapshot[key] = count
	}
	return snapshot
}

// WorkSnapshot returns a copy of the offered-work and goodput counts.
func (a *RateLimitAccounting) WorkSnapshot() map[RateLimitWorkKey]RateLimitWorkCounts {
	if a == nil {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	snapshot := make(map[RateLimitWorkKey]RateLimitWorkCounts, len(a.work))
	for key, counts := range a.work {
		snapshot[key] = counts
	}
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
	default:
		return fmt.Errorf("invalid rate-limit work dimension %q", key.Dimension)
	}
	return nil
}
