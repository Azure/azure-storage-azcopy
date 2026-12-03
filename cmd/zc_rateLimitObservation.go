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

	"github.com/Azure/azure-storage-azcopy/v10/common"
)

// ensureRateLimitAccounting reuses the enumeration context's counters or
// creates them once before traversers add listing observations.
func ensureRateLimitAccounting(ctx context.Context) context.Context {
	if _, ok := common.RateLimitAccountingFromContext(ctx); ok {
		return ctx
	}
	return common.WithRateLimitAccounting(ctx, common.NewRateLimitAccounting())
}

// ensureJobRateLimitAccounting binds the job's shared accounting so listing
// and transfers in this process feed the same adaptive controllers.
func ensureJobRateLimitAccounting(ctx context.Context, jobID common.JobID) context.Context {
	if _, ok := common.RateLimitAccountingFromContext(ctx); ok {
		return ctx
	}
	return common.WithRateLimitAccounting(ctx, common.RateLimitAccountingForJob(jobID))
}

// withEnumerationRateLimitAttempt tags a listing call as one enumeration
// operation, keeping its response samples separate from copy traffic.
func withEnumerationRateLimitAttempt(
	ctx context.Context,
	endpoint string,
	side common.RateLimitSide,
	provider common.RateLimitProvider,
	operation string,
	prefix string,
) context.Context {
	if _, ok := common.RateLimitAccountingFromContext(ctx); !ok {
		return ctx
	}
	dimensions := []common.RateLimitDimension{common.RateLimitOps, common.RateLimitTimeout}
	if provider == common.RateLimitProviderAzureBlob {
		// Azure Blob does not scale by virtual directory; per-directory keys
		// would fragment evidence and exhaust the stream cap on wide trees.
		prefix = ""
		dimensions = []common.RateLimitDimension{
			common.RateLimitBandwidth,
			common.RateLimitOps,
			common.RateLimitPartition,
			common.RateLimitEgress,
			common.RateLimitTimeout,
		}
	}
	metadata := common.RateLimitAttemptMetadata{
		Endpoint:     endpoint,
		Side:         side,
		TrafficClass: common.RateLimitEnumeration,
		Path:         common.RateLimitDirectListing,
		Operation:    operation,
		Prefix:       prefix,
		Dimensions:   dimensions,
		Ops:          1,
	}
	ctx, err := common.WithRateLimitAttempt(ctx, metadata, common.RateLimitClassificationContext{
		Side:     side,
		Provider: provider,
	})
	if err != nil {
		common.LogRateLimitObservationError(nil, "enumeration annotation", operation, err)
	}
	return ctx
}
