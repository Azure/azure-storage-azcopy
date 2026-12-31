//go:build smslidingwindow
// +build smslidingwindow

package traverser

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/stretchr/testify/require"
)

// TestBlobSyncDestinationInvalidNameIsNotReported pins that a sync destination path whose name the target
// rejects is returned as an absent destination without a scan error, while other traversals still report it.
func TestBlobSyncDestinationInvalidNameIsNotReported(t *testing.T) {
	for _, isSyncDestination := range []bool{true, false} {
		for _, isDFS := range []bool{false, true} {
			t.Run(fmt.Sprintf("isSyncDestination=%t/isDFS=%t", isSyncDestination, isDFS), func(t *testing.T) {
				ch := make(chan TraverserErrorItemInfo, 4)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("x-ms-error-code", "InvalidResourceName")
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusBadRequest)
					if r.Method != http.MethodHead {
						fmt.Fprint(w, `<?xml version="1.0" encoding="utf-8"?><Error><Code>InvalidResourceName</Code><Message>The specified resource name contains invalid characters.</Message></Error>`)
					}
				}))
				t.Cleanup(server.Close)
				endpoint := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
				client, err := service.NewClientWithNoCredential(endpoint, &service.ClientOptions{
					ClientOptions: azcore.ClientOptions{Retry: policy.RetryOptions{MaxRetries: -1}},
				})
				require.NoError(t, err)
				traversal := NewBlobTraverser(endpoint+"/c/bad", client, context.Background(),
					InitResourceTraverserOptions{IsSyncDestination: isSyncDestination, ErrorChannel: ch}, BlobTraverserOptions{IsDFS: to.Ptr(isDFS)})

				err = traversal.Traverse(NoPreProccessor, func(StoredObject) error { return nil }, nil)
				require.Error(t, err)
				require.True(t, IsDestinationNotFoundDuringSync(err))
				if isSyncDestination {
					require.Empty(t, ch, "an invalid destination name must not be reported as a scan error")
					return
				}
				require.Len(t, ch, 1)
			})
		}
	}
}

// TestIsDestinationNotFoundDuringSyncInvalidName keeps the absent-destination classification limited to
// the explicit invalid-name code; other 400s remain destination failures.
func TestIsDestinationNotFoundDuringSyncInvalidName(t *testing.T) {
	require.True(t, IsDestinationNotFoundDuringSync(errors.New("RESPONSE 400 ERROR CODE: InvalidResourceName")))
	for _, code := range []string{"InvalidUri", "OutOfRangeInput", "InvalidQueryParameterValue", "AuthorizationFailure"} {
		require.False(t, IsDestinationNotFoundDuringSync(errors.New("RESPONSE 400 ERROR CODE: "+code)), code)
	}
}
