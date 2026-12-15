package common

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The controller tick measures work once per capped controller each second.
// These benchmarks show its cost, and how long it blocks response counting,
// when the work history holds the maximum number of keys.
func newBenchmarkWorkAccounting(b *testing.B, keys int) (*RateLimitAccounting, time.Time) {
	b.Helper()
	accounting := NewRateLimitAccounting()
	for i := 0; i < keys; i++ {
		key := RateLimitWorkKey{
			Endpoint: fmt.Sprintf("s3.amazonaws.com/bucket-%d", i), Side: RateLimitSource,
			TrafficClass: RateLimitCopy, Path: RateLimitClientSideCopy, Dimension: RateLimitWorkRequests,
		}
		if err := accounting.RecordOfferedWork(key, 1); err != nil {
			b.Fatal(err)
		}
	}
	accounting.workMu.Lock()
	second := time.Unix(accounting.workHistory.latestSecond, 0)
	accounting.workMu.Unlock()
	return accounting, second
}

func BenchmarkRateLimitWorkMeasure(b *testing.B) {
	for _, keys := range []int{64, maxRateLimitWorkStreams} {
		accounting, start := newBenchmarkWorkAccounting(b, keys)
		end, now := start.Add(time.Second), start.Add(time.Second)
		controller := newRateLimitAdaptiveController("s3:bench", rateLimitControllerS3, "s3.amazonaws.com/bucket-0", rateLimitAdaptiveS3Floor)
		b.Run(fmt.Sprintf("snapshot-%d-keys", keys), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				snapshot, err := accounting.RateLimitWorkRatesAt(start, end, now)
				if err != nil || !snapshot.Complete {
					b.Fatalf("snapshot: %v complete=%v", err, snapshot.Complete)
				}
				var offered float64
				for key, rate := range snapshot.Rates {
					if controller.ownsWork(key) {
						offered += rate.OfferedUnitsPerSecond
					}
				}
			}
		})
		b.Run(fmt.Sprintf("measure-%d-keys", keys), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, _, ok := controller.measure(accounting, start, end, now); !ok {
					b.Fatal("history incomplete")
				}
			}
		})
	}
}

// Response counting must keep scaling while the tick scans the work history.
func BenchmarkRateLimitObservationDuringMeasure(b *testing.B) {
	accounting, start := newBenchmarkWorkAccounting(b, maxRateLimitWorkStreams)
	end, now := start.Add(time.Second), start.Add(time.Second)
	controller := newRateLimitAdaptiveController("s3:bench", rateLimitControllerS3, "s3.amazonaws.com/bucket-0", rateLimitAdaptiveS3Floor)

	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			controller.measure(accounting, start, end, now)
		}
	}()

	key := RateLimitStreamKey{Endpoint: "acct.blob.core.windows.net", Side: RateLimitTarget,
		TrafficClass: RateLimitCopy, Path: RateLimitClientSideCopy, Dimension: RateLimitOps}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := accounting.RecordResponse(key, RateLimitOutcomeSuccess); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.StopTimer()
	stop.Store(true)
	wg.Wait()
}
