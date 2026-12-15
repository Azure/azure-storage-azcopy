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
	"strconv"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// azureFilesThrottlePolicy is a per-retry pipeline policy that feeds every
// Azure Files HTTP outcome into that share's RateLimitController fast path
// (HandleResponse). This is the real-time reactive signal that lets a share's
// bandwidth/IOPS targets drop before the next ~30s GetShareStats poll.
//
// It is shared across all clients (blob included) but is a cheap no-op for any
// request that is not an Azure Files endpoint, or whose share has no controller
// registered yet.
type azureFilesThrottlePolicy struct{}

func newAzureFilesThrottlePolicy() policy.Policy { return azureFilesThrottlePolicy{} }

type azureFilesDestinationPacing struct {
	shareKey string
	pacer    common.IOPSPacer
}

type azureFilesDestinationPacingKey struct{}

func withAzureFilesDestinationPacing(ctx context.Context, shareKey string, pacer common.IOPSPacer) context.Context {
	return context.WithValue(ctx, azureFilesDestinationPacingKey{}, azureFilesDestinationPacing{shareKey, pacer})
}

func (azureFilesThrottlePolicy) Do(req *policy.Request) (*http.Response, error) {
	raw := req.Raw()
	// Blob and DFS requests also pass through here; rule them out from the host
	// alone, which is the same test ShareKeyFromRawURL applies, before paying
	// for a URL string and a full parse.
	if !isAzureFilesHost(raw.URL.Host) {
		return req.Next()
	}
	shareKey := common.ShareKeyFromRawURL(raw.URL.String())
	if shareKey == "" {
		return req.Next()
	}

	var sourceKey string
	if scope, ok := raw.Context().Value(azureFilesDestinationPacingKey{}).(azureFilesDestinationPacing); ok && scope.shareKey == shareKey {
		if raw.Method == http.MethodPut && raw.URL.Query().Get("comp") == "range" {
			// Copy data is already charged by the sender.
			if sourceURL := rawHeader(raw.Header, "x-ms-copy-source"); sourceURL != "" {
				sourceKey = common.ShareKeyFromRawURL(sourceURL)
			}
		} else if err := common.ScanPacerAcquire(raw.Context(), scope.pacer, 1); err != nil {
			return nil, err
		}
	}

	response, err := req.Next()
	if response == nil {
		return response, err
	}

	feedbackShare, kind := azureFilesThrottleFeedback(response, raw.Method, shareKey, sourceKey)
	common.HandleShareResponse(feedbackShare, kind, parseRetryAfterSeconds(response))
	if sourceKey != "" && sourceKey != shareKey && response.StatusCode >= http.StatusOK && response.StatusCode < http.StatusMultipleChoices {
		common.HandleShareResponse(sourceKey, common.ThrottleNone, 0)
	}
	return response, err
}

// isAzureFilesHost reports whether host names an Azure Files endpoint. It is
// the host test ShareKeyFromRawURL applies (a ".file." label, case-insensitive),
// without parsing the URL; strings.ToLower does not allocate for hosts that are
// already lower case.
func isAzureFilesHost(host string) bool {
	return strings.Contains(strings.ToLower(host), ".file.")
}

func azureFilesThrottleFeedback(response *http.Response, method, targetKey, sourceKey string) (string, common.ThrottleKind) {
	if !isAzureFilesThrottleResponse(response.StatusCode) && (sourceKey == "" || response.StatusCode < http.StatusBadRequest) {
		return targetKey, common.ThrottleNone
	}
	parsed, err := common.ParseRateLimitHTTPResponse(response)
	if err != nil {
		common.LogRateLimitObservationError(nil, "Azure Files throttle response parsing", method, err)
	}
	if sourceKey != "" && (parsed.CopySourceStatusCode != 0 || strings.EqualFold(parsed.ErrorCode, "CannotVerifyCopySource")) {
		// FileREST includes the source HTTP status when the source request failed.
		kind := classifyAzureFilesThrottle(parsed.CopySourceStatusCode, parsed.CopySourceErrorMessage)
		if kind == common.ThrottleNone {
			return "", kind
		}
		return sourceKey, kind
	}
	message := parsed.RawErrorBody
	if message == "" {
		message = parsed.ErrorMessage
	}
	return targetKey, classifyAzureFilesThrottle(response.StatusCode, message)
}

// parseRetryAfterSeconds returns the Retry-After header value in seconds, or 0
// when absent/unparseable. Only the delta-seconds form is honored (the
// HTTP-date form is uncommon for Azure Storage throttling responses).
func parseRetryAfterSeconds(resp *http.Response) float64 {
	if resp == nil {
		return 0
	}
	v := resp.Header.Get("Retry-After")
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(v, 64); err == nil && secs > 0 {
		return secs
	}
	return 0
}
