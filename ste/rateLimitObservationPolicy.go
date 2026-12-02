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
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-storage-azcopy/v10/common"
)

type rateLimitObservationPolicy struct{}

// newRateLimitObservationPolicy builds a passive Azure SDK per-retry policy.
func newRateLimitObservationPolicy() policy.Policy {
	return rateLimitObservationPolicy{}
}

// Do records an annotated HTTP attempt without changing the response or error
// returned to the SDK's retry policy.
func (rateLimitObservationPolicy) Do(req *policy.Request) (*http.Response, error) {
	response, requestErr := req.Next()
	accounting, metadata, classification, ok := common.RateLimitAttemptFromContext(req.Raw().Context())
	if !ok {
		return response, requestErr
	}

	var observationErr error
	if response == nil {
		if requestErr != nil {
			observationErr = common.ObserveRateLimitTransportFailure(accounting, metadata, classification)
		}
	} else {
		observationErr = common.ObserveRateLimitHTTPResponse(accounting, metadata, classification, response)
	}
	if observationErr != nil {
		common.LogRateLimitObservationError(nil, "Azure SDK retry observation", metadata.Operation, observationErr)
	}
	return response, requestErr
}
