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
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-storage-azcopy/v10/common"
)

type rateLimitObservationPolicy struct{}

type rateLimitAzureRequestInferenceKey struct{}

// WithAzureRateLimitRequestInference registers a fallback that the Azure SDK
// per-retry policy calls for requests not annotated explicitly or by transfer
// inference. infer returns the request context, annotated only when the
// request should be accounted. It is separate from the common S3 transport
// hook so an S3 inference never classifies Azure requests.
func WithAzureRateLimitRequestInference(ctx context.Context, infer func(*http.Request) context.Context) context.Context {
	return context.WithValue(ctx, rateLimitAzureRequestInferenceKey{}, infer)
}

// newRateLimitObservationPolicy builds the Azure SDK per-retry accounting policy.
func newRateLimitObservationPolicy() policy.Policy {
	return rateLimitObservationPolicy{}
}

// Do admits and records an annotated HTTP attempt. Admission waits only in
// adaptive enforce mode and happens before the attempt is marked in flight;
// the response or error is returned to the SDK's retry policy unchanged.
func (rateLimitObservationPolicy) Do(req *policy.Request) (*http.Response, error) {
	requestContext := req.Raw().Context()
	_, metadata, _, annotated := common.RateLimitAttemptFromContext(requestContext)
	if !annotated {
		requestContext = withInferredBlobRateLimitAttempt(req.Raw())
		_, metadata, _, annotated = common.RateLimitAttemptFromContext(requestContext)
	}
	if !annotated {
		if infer, ok := requestContext.Value(rateLimitAzureRequestInferenceKey{}).(func(*http.Request) context.Context); ok {
			requestContext = infer(req.Raw())
			_, metadata, _, annotated = common.RateLimitAttemptFromContext(requestContext)
		}
	}
	attemptStarted := false
	if annotated {
		if requestContext.Value(rateLimitCleanupRequestKey{}) != true {
			if err := common.AdmitRateLimitAttempt(requestContext); err != nil {
				return nil, err
			}
		}
		if err := common.RecordRateLimitAttemptStarted(requestContext, time.Now()); err != nil {
			common.LogRateLimitObservationError(nil, "Azure SDK attempt start", metadata.Operation, err)
		} else {
			attemptStarted = true
		}
	}

	response, requestErr := req.Next()
	if !annotated {
		return response, requestErr
	}

	var observationErr error
	if response == nil {
		if requestErr != nil {
			observationErr = common.ObserveRateLimitTransportFailureFromContext(requestContext)
		}
	} else {
		observationErr = common.ObserveRateLimitHTTPResponseFromContext(requestContext, response)
	}
	if observationErr != nil {
		common.LogRateLimitObservationError(nil, "Azure SDK retry observation", metadata.Operation, observationErr)
	}
	if attemptStarted {
		if err := common.RecordRateLimitAttemptFinished(requestContext, time.Now()); err != nil {
			common.LogRateLimitObservationError(nil, "Azure SDK attempt finish", metadata.Operation, err)
		}
	}
	return response, requestErr
}
