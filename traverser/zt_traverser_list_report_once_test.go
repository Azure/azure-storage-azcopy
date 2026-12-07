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

package traverser

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/stretchr/testify/assert"
)

// traverseOneListEntry runs a list traverser over one entry against a real
// child blob traverser, and returns the errors sent to the error channel and
// the number of enumeration failures counted.
func traverseOneListEntry(a *assert.Assertions, tr lookupTransport, reportEntryErrors bool, processErr error) ([]TraverserErrorItemInfo, int64) {
	sc, err := service.NewClientWithNoCredential("https://acct.blob.core.windows.net/", &service.ClientOptions{
		ClientOptions: azcore.ClientOptions{Transport: tr, Retry: policy.RetryOptions{MaxRetries: -1}},
	})
	a.NoError(err)

	entries := make(chan string, 1)
	entries <- "dir/entry"
	close(entries)
	errorChannel := make(chan TraverserErrorItemInfo, 16)
	var failures int64

	lt := newListTraverser(common.ResourceString{Value: "https://acct.blob.core.windows.net/c"}, common.ELocation.Blob(), context.Background(),
		InitResourceTraverserOptions{
			Client:                       common.NewServiceClient(sc, nil, nil),
			ListOfFiles:                  entries,
			Recursive:                    true,
			ErrorChannel:                 errorChannel,
			ReportListOfFilesEntryErrors: reportEntryErrors,
			IncrementEnumeration:         enumerationCounterFuncNoop,
			IncrementEnumerationFailure:  func(common.EntityType) { atomic.AddInt64(&failures, 1) },
		})
	a.NoError(lt.Traverse(NoPreProccessor, func(StoredObject) error { return processErr }, nil))

	close(errorChannel)
	var got []TraverserErrorItemInfo
	for item := range errorChannel {
		got = append(got, item)
	}
	return got, atomic.LoadInt64(&failures)
}

// A list entry that fails is reported and counted once, whichever layer
// fails: the entry's lookup, listing a listed directory, or processing a
// listed blob. Child traversers report failures themselves too, so without
// care an entry would be reported twice.
func TestListEntryFailureReportedAndCountedOnce(t *testing.T) {
	scheduleFailed := errors.New("schedule failed")
	for _, tc := range []struct {
		name       string
		tr         lookupTransport
		processErr error
		status     int // the service error the report must carry, if any
	}{
		{name: "lookup forbidden", tr: lookupTransport{status: http.StatusForbidden, code: "AuthorizationPermissionMismatch"},
			status: http.StatusForbidden},
		{name: "listing a listed directory fails", tr: lookupTransport{status: http.StatusNotFound, code: "BlobNotFound",
			listStatus: http.StatusServiceUnavailable, listCode: "ServerBusy"}, status: http.StatusServiceUnavailable},
		{name: "processing a listed blob fails", tr: lookupTransport{status: http.StatusOK}, processErr: scheduleFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("entry errors reported", func(t *testing.T) {
				a := assert.New(t)
				got, failures := traverseOneListEntry(a, tc.tr, true, tc.processErr)
				if !a.Len(got, 1, "errors sent") {
					return
				}
				a.Equal(int64(1), failures, "failures counted")
				entry, ok := got[0].(ListEntryErrorInfo)
				if !a.True(ok, "sent %T, want ListEntryErrorInfo", got[0]) {
					return
				}
				a.Equal("dir/entry", entry.EntryPath)
				if tc.status != 0 {
					var respErr *azcore.ResponseError
					if a.ErrorAs(entry.ErrorMessage(), &respErr) {
						a.Equal(tc.status, respErr.StatusCode)
					}
				}
				if tc.processErr != nil {
					a.ErrorIs(entry.ErrorMessage(), tc.processErr)
				}
			})
			t.Run("default", func(t *testing.T) {
				a := assert.New(t)
				got, failures := traverseOneListEntry(a, tc.tr, false, tc.processErr)
				a.LessOrEqual(len(got), 1, "errors sent")
				a.Equal(int64(len(got)), failures, "each sent error counted once")
			})
		})
	}
}
