package common

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"
)

// Attempts record under shared read locks with atomic counters while the tick
// closes windows and snapshots history. No count may be lost or doubled across
// those closes, and no attempt may stay in flight.
func TestRateLimitConcurrentAttemptsWhileAdvancing(t *testing.T) {
	const workers, attemptsPerWorker, bytesPerAttempt = 16, 20000, 1000
	accounting := NewRateLimitAccounting()
	ctx := WithRateLimitAccounting(context.Background(), accounting)
	metadata := RateLimitAttemptMetadata{
		Endpoint: "target.blob.core.windows.net", Side: RateLimitTarget, TrafficClass: RateLimitCopy,
		Path: RateLimitClientSideCopy, Operation: "PUT block", PartitionPrefix: "c/dir/",
		Bytes: bytesPerAttempt, Ops: 1,
	}
	ctx, err := WithRateLimitAttempt(ctx, metadata, RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob})
	if err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var ticker sync.WaitGroup
	ticker.Add(1)
	go func() {
		defer ticker.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			now := time.Now()
			accounting.AdvanceRateLimitEvidence(now)
			_, _ = accounting.RateLimitWorkRatesAt(rateLimitSecondStart(now), rateLimitSecondStart(now).Add(time.Second), now)
			_ = accounting.ResponseSnapshot()
			_ = accounting.WorkSnapshot()
			time.Sleep(time.Millisecond)
		}
	}()

	var workersDone sync.WaitGroup
	for w := 0; w < workers; w++ {
		workersDone.Add(1)
		go func() {
			defer workersDone.Done()
			response := &http.Response{StatusCode: http.StatusCreated, Header: http.Header{}, Body: http.NoBody}
			for i := 0; i < attemptsPerWorker; i++ {
				if err := RecordRateLimitAttemptStarted(ctx, time.Now()); err != nil {
					t.Error(err)
					return
				}
				if err := ObserveRateLimitHTTPResponseFromContext(ctx, response); err != nil {
					t.Error(err)
					return
				}
				if err := RecordRateLimitAttemptFinished(ctx, time.Now()); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	workersDone.Wait()
	close(stop)
	ticker.Wait()

	const total = workers * attemptsPerWorker
	opsStream := RateLimitStreamKey{
		Endpoint: metadata.Endpoint, Side: RateLimitTarget, TrafficClass: RateLimitCopy,
		Path: RateLimitClientSideCopy, Dimension: RateLimitOps,
	}
	if got := accounting.ResponseSnapshot()[opsStream]; got.Responses != total || got.Successes != total {
		t.Errorf("cumulative responses = %+v, want %d successes", got, total)
	}
	work := accounting.WorkSnapshot()
	for dimension, want := range map[RateLimitWorkDimension]uint64{RateLimitWorkOps: total, RateLimitWorkBandwidth: total * bytesPerAttempt} {
		key := RateLimitWorkKey{
			Endpoint: metadata.Endpoint, Side: RateLimitTarget, TrafficClass: RateLimitCopy,
			Path: RateLimitClientSideCopy, Dimension: dimension,
		}
		if got := work[key]; got.OfferedUnits != want || got.GoodputUnits != want {
			t.Errorf("%s work = %+v, want %d", dimension, got, want)
		}
	}

	// Window closes must neither drop nor repeat counts.
	snapshot := accounting.AdvanceRateLimitEvidence(time.Now())
	var eligible uint64
	for _, windows := range [][]RateLimitEvidenceWindow{snapshot.ClosedPools, snapshot.OpenPools} {
		for _, window := range windows {
			if window.Stream == opsStream {
				eligible += window.EligibleResponses
			}
			if window.Stream.Endpoint == metadata.Endpoint && window.InFlightAtClose != 0 && window.ClosedAt.IsZero() {
				t.Errorf("open window %+v still has attempts in flight", window.Stream)
			}
		}
	}
	if eligible != total {
		t.Errorf("evidence windows hold %d eligible responses, want %d (dropped=%d)", eligible, total, snapshot.DroppedObservations)
	}
}
