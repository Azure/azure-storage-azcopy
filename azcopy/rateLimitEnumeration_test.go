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

package azcopy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/ste"
	"github.com/Azure/azure-storage-azcopy/v10/traverser"
	"github.com/stretchr/testify/require"
)

const (
	enumerationTestAccount = "acct.blob.core.windows.net"
	// Same account and container on both sides: only an explicit side can
	// tell source enumeration from destination preparation.
	enumerationTestSource      = "https://" + enumerationTestAccount + "/shared/src?sv=2020-08-04&sig=source"
	enumerationTestDestination = "https://" + enumerationTestAccount + "/shared/dst?sv=2020-08-04&sig=target"
)

// redirectTransport sends requests to a local server after the per-retry
// policies have seen the original account URL.
type redirectTransport struct{ target *url.URL }

func (r redirectTransport) Do(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.URL.Scheme, req.URL.Host, req.Host = r.target.Scheme, r.target.Host, ""
	return http.DefaultTransport.RoundTrip(req)
}

func newEnumerationTestServer(t *testing.T) (policy.Transporter, func(string) *container.Client) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(server.Close)
	target, err := url.Parse(server.URL)
	require.NoError(t, err)
	transport := redirectTransport{target: target}
	options := &container.ClientOptions{ClientOptions: ste.NewClientOptions(policy.RetryOptions{MaxRetries: -1},
		policy.TelemetryOptions{}, transport, ste.LogOptions{}, nil, nil)}
	return transport, func(name string) *container.Client {
		client, err := container.NewClientWithNoCredential("https://"+enumerationTestAccount+"/"+name, options)
		require.NoError(t, err)
		return client
	}
}

func enumerationOps(accounting *common.RateLimitAccounting, side common.RateLimitSide) uint64 {
	return accounting.WorkSnapshot()[common.RateLimitWorkKey{
		Endpoint: enumerationTestAccount, Side: side, TrafficClass: common.RateLimitEnumeration,
		Path: common.RateLimitDirectListing, Dimension: common.RateLimitWorkOps,
	}].OfferedUnits
}

func TestCopyEnumerationContextUsesJobRateLimiting(t *testing.T) {
	jobID := common.NewJobID()
	defer common.ReleaseRateLimitAccounting(jobID)
	executor, err := newCopyExecutor(context.Background(), jobID, enumerationTestSource, enumerationTestDestination, CopyOptions{
		Recursive:    true,
		ErrorChannel: make(chan traverser.TraverserErrorItemInfo),
	}, nil)
	require.NoError(t, err)

	ctx := executor.enumerationContext(context.Background())
	accounting, ok := common.RateLimitAccountingFromContext(ctx)
	require.True(t, ok)
	require.Same(t, common.RateLimitAccountingForJob(jobID), accounting, "listing must share the job's controllers")
	require.Equal(t, ctx, ste.WithJobEnumerationRateLimiting(ctx, common.NewJobID(), executor.opts.source, executor.opts.destination, executor.opts.fromTo),
		"a second wrap must not rebind the scope")

	transport, newContainer := newEnumerationTestServer(t)
	_, err = newContainer("shared").GetProperties(ctx, nil)
	require.NoError(t, err)
	serviceClient, err := service.NewClientWithNoCredential("https://"+enumerationTestAccount+"/",
		&service.ClientOptions{ClientOptions: ste.NewClientOptions(policy.RetryOptions{MaxRetries: -1},
			policy.TelemetryOptions{}, transport, ste.LogOptions{}, nil, nil)})
	require.NoError(t, err)
	// The container exists, so createContainer issues only GetContainerProperties,
	// which must be charged to the destination despite sharing the source container.
	require.NoError(t, createContainer(ctx, "shared", executor.opts.destination, common.NewServiceClient(serviceClient, nil, nil),
		executor.opts.fromTo, map[string]bool{}))

	require.EqualValues(t, 1, enumerationOps(accounting, common.RateLimitSource))
	require.EqualValues(t, 1, enumerationOps(accounting, common.RateLimitTarget))
}

func TestSyncEnumerationContextUsesJobRateLimiting(t *testing.T) {
	jobID := common.NewJobID()
	defer common.ReleaseRateLimitAccounting(jobID)
	executor, err := newSyncExecutor(context.Background(), jobID, enumerationTestSource, enumerationTestDestination, SyncOptions{
		ErrorChannel: make(chan traverser.TraverserErrorItemInfo),
	}, nil)
	require.NoError(t, err)

	ctx := executor.enumerationContext(context.Background())
	accounting, ok := common.RateLimitAccountingFromContext(ctx)
	require.True(t, ok)
	require.Same(t, common.RateLimitAccountingForJob(jobID), accounting)

	_, newContainer := newEnumerationTestServer(t)
	_, err = newContainer("shared").GetProperties(ctx, nil)
	require.NoError(t, err)
	// Destination traversers and the remote deleter mark their side explicitly.
	_, err = newContainer("shared").GetProperties(common.WithEnumerationRateLimitSide(ctx, common.RateLimitTarget), nil)
	require.NoError(t, err)

	require.EqualValues(t, 1, enumerationOps(accounting, common.RateLimitSource))
	require.EqualValues(t, 1, enumerationOps(accounting, common.RateLimitTarget))
}
