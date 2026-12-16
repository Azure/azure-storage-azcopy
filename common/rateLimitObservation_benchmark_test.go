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
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"
)

func BenchmarkRateLimitServerSideCopyObservation(b *testing.B) {
	for _, streamCount := range []int{10, 4000} {
		b.Run(fmt.Sprintf("streams-%d", streamCount), func(b *testing.B) {
			accounting := NewRateLimitAccounting()
			now := time.Now()
			for i := 0; i < streamCount-10; i++ {
				key := RateLimitStreamKey{
					Endpoint:     fmt.Sprintf("other-%d.blob.core.windows.net", i),
					Side:         RateLimitTarget,
					TrafficClass: RateLimitCopy,
					Path:         RateLimitClientSideCopy,
					Dimension:    RateLimitOps,
				}
				if err := accounting.RecordResponseAt(key, RateLimitOutcomeSuccess, now); err != nil {
					b.Fatal(err)
				}
			}

			metadata := RateLimitAttemptMetadata{
				Endpoint:       "target.blob.core.windows.net",
				Side:           RateLimitTarget,
				TrafficClass:   RateLimitCopy,
				Path:           RateLimitServerSideCopy,
				Operation:      "StageBlockFromURL",
				SourceEndpoint: "source.blob.core.windows.net",
				Bytes:          8 << 20,
				Ops:            1,
			}
			classification := RateLimitClassificationContext{
				Side:           RateLimitTarget,
				Provider:       RateLimitProviderAzureBlob,
				SourceProvider: RateLimitProviderAzureBlob,
			}
			ctx := WithRateLimitAccounting(context.Background(), accounting)
			ctx, err := WithRateLimitAttempt(ctx, metadata, classification)
			if err != nil {
				b.Fatal(err)
			}
			response := &http.Response{
				StatusCode: http.StatusCreated,
				Header:     make(http.Header),
				Body:       http.NoBody,
			}

			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					if err := RecordRateLimitAttemptStarted(ctx, time.Now()); err != nil {
						b.Error(err)
						return
					}
					if err := ObserveRateLimitHTTPResponseFromContext(ctx, response); err != nil {
						b.Error(err)
						return
					}
					if err := RecordRateLimitAttemptFinished(ctx, time.Now()); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
