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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type rateLimitTraceTestLogger struct {
	mu       sync.Mutex
	level    LogLevel
	messages []string
}

func (l *rateLimitTraceTestLogger) ShouldLog(level LogLevel) bool { return level <= l.level }
func (l *rateLimitTraceTestLogger) Log(_ LogLevel, message string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.messages = append(l.messages, message)
}
func (*rateLimitTraceTestLogger) Panic(err error)             { panic(err) }
func (*rateLimitTraceTestLogger) OpenLog()                    {}
func (*rateLimitTraceTestLogger) CloseLog()                   {}
func (l *rateLimitTraceTestLogger) MinimumLogLevel() LogLevel { return l.level }
func (l *rateLimitTraceTestLogger) ChangeLogLevel(level LogLevel) {
	l.level = level
}

// manualTestClock is a controllable pacerClock for deterministic tests.
type manualTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func newManualTestClock(start time.Time) *manualTestClock { return &manualTestClock{now: start} }

func (c *manualTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d > 0 {
		c.now = c.now.Add(d)
	}
}

// recordingSink captures the most recent rates pushed by the controller.
type recordingSink struct {
	mu   sync.Mutex
	bw   int64
	iops int64
}

type observedRecordingSink struct {
	recordingSink
	observedBw   int64
	observedIops int64
}

func (s *observedRecordingSink) ObservedBandwidthRate() int64 { return s.observedBw }
func (s *observedRecordingSink) ObservedIOPSRate() int64      { return s.observedIops }

func (r *recordingSink) UpdateTargetBytesPerSecond(v int64) {
	r.mu.Lock()
	r.bw = v
	r.mu.Unlock()
}

func (r *recordingSink) UpdateTargetIOPS(v int64) {
	r.mu.Lock()
	r.iops = v
	r.mu.Unlock()
}

func (r *recordingSink) rates() (bw, iops int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.bw, r.iops
}

var _ RateLimitSink = (*recordingSink)(nil)

// fakeStatsSource is a controllable ResourceStatsSource for deterministic tests.
type fakeStatsSource struct{ stats ResourceStats }

func (f *fakeStatsSource) PollStats() (ResourceStats, error) { return f.stats, nil }

func TestDualResource_ProactiveEqualShareBothDimensions(t *testing.T) {
	numofWorkers := 1
	iopsLimit := int64(1000)
	bwLimit := int64(100 * 1024 * 1024)
	perWorkerIops := iopsLimit / int64(numofWorkers)
	perWorkerBw := bwLimit / int64(numofWorkers)

	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	sink := &recordingSink{}

	d := newRateLimitControllerWithClock(sink, src, clk, numofWorkers, DefaultRateLimitConfig(), true) // 1 active worker
	t.Logf("setup: workers=%d iopsLimit=%d bwLimit=%d", numofWorkers, src.stats.IopsLimit, src.stats.BandwidthLimitBytesPerSec)

	if _, err := d.Refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	t.Logf("after refresh: mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if d.Mode() != ModeProactive {
		t.Fatalf("expected proactive mode, got %s", d.Mode())
	}
	t.Logf("Running in : mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if got := d.IopsRate(); got != perWorkerIops { // 1000 / 1
		t.Fatalf("IOPs share: want %d, got %d", perWorkerIops, got)
	}
	t.Logf("Validated the IOPs in Proactive Mode")
	wantBw := (bwLimit / int64(numofWorkers))
	if got := d.BandwidthRate(); got != wantBw {
		t.Fatalf("bandwidth share: want %d, got %d", wantBw, got)
	}
	t.Logf("Validated the bandwidth in Proactive Mode")
	// The controller must have driven the sink with the same equal-share rates.
	if bw, iops := sink.rates(); bw != perWorkerBw || iops != perWorkerIops {
		t.Fatalf("sink not driven: bw=%d iops=%d, want bw=%d iops=%d", bw, iops, perWorkerBw, perWorkerIops)
	}
}

func TestDualResource_UpdateIopsBwLimits(t *testing.T) {
	numofWorkers := 1
	iopsLimit := int64(1000)
	bwLimit := int64(100 * 1024 * 1024)
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, DefaultRateLimitConfig(), true)

	// Prime the baseline (no delta yet).
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	t.Logf("after refresh: mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if d.Mode() != ModeProactive {
		t.Fatalf("expected proactive mode, got %s", d.Mode())
	}
	t.Logf("Running in : mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	src.stats.IopsLimit = iopsLimit * 10
	src.stats.BandwidthLimitBytesPerSec = bwLimit * 10
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	t.Logf("after increasing IOPs Rate 10 times: mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if d.Mode() != ModeProactive {
		t.Fatalf("expected proactive mode, got %s", d.Mode())
	}
	t.Logf("Running in : mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if got := d.IopsRate(); got != (iopsLimit * 10) { // 1000 / 1
		t.Fatalf("IOPs share: want %d, got %d", iopsLimit*10, got)
	}
	if got := d.BandwidthRate(); got != (bwLimit * 10) { // 100 * 1024 * 1024
		t.Fatalf("Bandwidth share: want %d, got %d", bwLimit*10, got)
	}

	src.stats.IopsLimit = iopsLimit / 5
	src.stats.BandwidthLimitBytesPerSec = bwLimit / 5
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	t.Logf("after decreasing IOPs Rate 5 times: mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if d.Mode() != ModeProactive {
		t.Fatalf("expected proactive mode, got %s", d.Mode())
	}
	t.Logf("Running in : mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if got := d.IopsRate(); got != (iopsLimit / 5) { // 1000 / 1
		t.Fatalf("IOPs share: want %d, got %d", iopsLimit/5, got)
	}
	if got := d.BandwidthRate(); got != (bwLimit / 5) { // 100 * 1024 * 1024
		t.Fatalf("Bandwidth share: want %d, got %d", bwLimit/5, got)
	}
}

// Real-time sustained 429s must switch to reactive AIMD before any poll
// delta is observed (the fast path), independent of the 30s poll.
func TestDualResource_ResponseSignalTriggersReactive(t *testing.T) {
	numofWorkers := 1
	iopsLimit := int64(1000)
	bwLimit := int64(100 * 1024 * 1024)
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	cfg := DefaultRateLimitConfig()
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, true)

	// Prime proactive baseline; no throttles yet.
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	if d.Mode() != ModeProactive {
		t.Fatalf("want proactive after prime, got %s", d.Mode())
	}

	// Feed a burst of IOPS 429s inside the response window. The gate needs
	// ResponseMinEvents (5) throttles at >= ResponseMinRatio (0.2).
	var lastBackoff time.Duration
	for i := 0; i < cfg.ResponseMinEvents; i++ {
		lastBackoff = d.HandleResponse(ThrottleIops, 0)
		clk.Advance(100 * time.Millisecond)
		t.Logf("429 burst i=%d: mode=%s backoff=%v", i, d.Mode(), lastBackoff)
	}

	if d.Mode() != ModeReactive {
		t.Fatalf("want reactive after sustained 429s, got %s", d.Mode())
	}
	if got := d.IopsRate(); got != iopsLimit/2 { // IopsLimit/2, seeded from lastStats
		t.Fatalf("iops target after fast-path halving: want %d, got %d", iopsLimit/2, got)
	}
	if lastBackoff <= 0 {
		t.Fatal("want positive backoff on sustained response throttle")
	}
	// Bandwidth was never throttled and the fast path must not ramp it.
	if got := d.BandwidthRate(); got != bwLimit {
		t.Fatalf("bandwidth should stay at proactive share, got %d", got)
	}
}

func TestUncappedControllerStartsUnlimitedAndSeedsReactiveRates(t *testing.T) {
	cfg := DefaultRateLimitConfig()
	sink := &observedRecordingSink{observedBw: 100 * 1024 * 1024, observedIops: 2000}
	controller := NewUncappedAzureFilesController(sink, &fakeStatsSource{}, 1, cfg).(*RateLimitController)
	if controller.Mode() != ModeUncapped {
		t.Fatalf("want uncapped at startup, got %s", controller.Mode())
	}
	if controller.IopsRate() != 0 || controller.BandwidthRate() != 0 {
		t.Fatalf("uncapped controller must start without pacing, got iops=%d bw=%d",
			controller.IopsRate(), controller.BandwidthRate())
	}

	for i := 0; i < cfg.ResponseMinEvents; i++ {
		controller.HandleResponse(ThrottleUnknown, 0)
	}
	if controller.Mode() != ModeReactive {
		t.Fatalf("want reactive after sustained throttling, got %s", controller.Mode())
	}
	if got, want := controller.IopsRate(), sink.observedIops/2; got != want {
		t.Fatalf("iops target after first decrease: want %d from observed rate, got %d", want, got)
	}
	if got, want := controller.BandwidthRate(), sink.observedBw/2; got != want {
		t.Fatalf("bandwidth target after first decrease: want %d from observed rate, got %d", want, got)
	}
}

func TestAzureFilesBandwidthFloorFitsLargestRange(t *testing.T) {
	cfg := DefaultRateLimitConfig()
	cfg.MinBandwidth = 1 * 1024 * 1024
	source := &fakeStatsSource{stats: ResourceStats{
		BandwidthLimitBytesPerSec: 2 * 1024 * 1024,
	}}
	controller := NewAzureFilesController(&recordingSink{}, source, 2, cfg).(*RateLimitController)

	if _, err := controller.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}
	if got, want := controller.BandwidthRate(), int64(DefaultAzureFileChunkSize); got < want {
		t.Fatalf("proactive bandwidth target must fit the largest range: want at least %d, got %d", want, got)
	}

	for i := 0; i < cfg.ResponseMinEvents; i++ {
		controller.HandleResponse(ThrottleBandwidth, 0)
	}
	if controller.Mode() != ModeReactive {
		t.Fatalf("want reactive after sustained bandwidth throttling, got %s", controller.Mode())
	}
	if got, want := controller.BandwidthRate(), int64(DefaultAzureFileChunkSize); got < want {
		t.Fatalf("reactive bandwidth target must fit the largest range: want at least %d, got %d", want, got)
	}
}

type countingShareStatsSource struct {
	calls int
}

func (s *countingShareStatsSource) PollStats() (ResourceStats, error) {
	s.calls++
	return ResourceStats{}, nil
}

func TestUncappedControllerRefreshDoesNotPoll(t *testing.T) {
	source := &countingShareStatsSource{}
	controller := NewRateLimitController(&recordingSink{}, source, 1, DefaultRateLimitConfig())
	controller.UseUncappedMode()
	for i := 0; i < 3; i++ {
		if _, err := controller.Refresh(); !errors.Is(err, ErrShareStatsUnsupported) {
			t.Fatalf("want unsupported stats result, got %v", err)
		}
	}
	controller.SetActiveWorkerCount(2)
	if source.calls != 0 {
		t.Fatalf("uncapped controller polled stats %d times", source.calls)
	}
	if controller.Mode() != ModeUncapped {
		t.Fatalf("refresh changed uncapped mode to %s", controller.Mode())
	}
}

// An unsupported share has no stats poller, so RecoverWithoutStats must undo a
// reactive decrease: additive steps while not quiet, then back to uncapped
// once quiet, all without calling the stats source.
func TestUncappedControllerRecoversWithoutStats(t *testing.T) {
	cfg := DefaultRateLimitConfig()
	clk := newManualTestClock(time.Unix(0, 0))
	source := &countingShareStatsSource{}
	sink := &observedRecordingSink{observedBw: 100 * 1024 * 1024, observedIops: 2000}
	d := newRateLimitControllerWithClock(sink, source, clk, 1, cfg, true)
	d.UseUncappedMode()

	for i := 0; i < cfg.ResponseMinEvents; i++ {
		d.HandleResponse(ThrottleUnknown, 0)
	}
	if d.Mode() != ModeReactive {
		t.Fatalf("want reactive after sustained throttling, got %s", d.Mode())
	}
	iops, bw := d.IopsRate(), d.BandwidthRate()

	// Still throttling inside the response window: no increase.
	d.RecoverWithoutStats()
	if d.IopsRate() != iops || d.BandwidthRate() != bw {
		t.Fatalf("must not increase while throttling is sustained, got iops=%d bw=%d", d.IopsRate(), d.BandwidthRate())
	}

	// Window expired but not yet quiet: one additive step per dimension.
	clk.Advance(cfg.ResponseWindow + time.Second)
	d.RecoverWithoutStats()
	if got, want := d.IopsRate(), iops+cfg.IopsStep; got != want {
		t.Fatalf("iops after recovery step: want %d, got %d", want, got)
	}
	if got, want := d.BandwidthRate(), bw+cfg.BandwidthStep; got != want {
		t.Fatalf("bandwidth after recovery step: want %d, got %d", want, got)
	}
	if d.Mode() != ModeReactive {
		t.Fatalf("want reactive before quiet window, got %s", d.Mode())
	}

	// Quiet window elapsed: pacing removed, back to uncapped.
	clk.Advance(cfg.QuietForProactiveReturn)
	d.RecoverWithoutStats()
	if d.Mode() != ModeUncapped {
		t.Fatalf("want uncapped after quiet window, got %s", d.Mode())
	}
	if d.IopsRate() != 0 || d.BandwidthRate() != 0 {
		t.Fatalf("uncapped must not pace, got iops=%d bw=%d", d.IopsRate(), d.BandwidthRate())
	}

	// Renewed throttling re-seeds from observed rates, not stale targets.
	for i := 0; i < cfg.ResponseMinEvents; i++ {
		d.HandleResponse(ThrottleUnknown, 0)
	}
	if d.Mode() != ModeReactive || d.IopsRate() != sink.observedIops/2 {
		t.Fatalf("want reactive re-seeded at %d iops, got mode=%s iops=%d", sink.observedIops/2, d.Mode(), d.IopsRate())
	}

	// Refresh stays stats-free after leaving uncapped mode.
	if _, err := d.Refresh(); !errors.Is(err, ErrShareStatsUnsupported) {
		t.Fatalf("want unsupported from Refresh in reactive mode, got %v", err)
	}
	if source.calls != 0 {
		t.Fatalf("unsupported share polled stats %d times", source.calls)
	}
}

func TestRecoverWithoutStatsIgnoresSupportedShares(t *testing.T) {
	cfg := DefaultRateLimitConfig()
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: 1000, BandwidthLimitBytesPerSec: 100 * 1024 * 1024}}
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, 1, cfg, true)
	if _, err := d.Refresh(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < cfg.ResponseMinEvents; i++ {
		d.HandleResponse(ThrottleIops, 0)
	}
	iops := d.IopsRate()
	clk.Advance(cfg.ResponseWindow + time.Second)
	d.RecoverWithoutStats()
	if d.Mode() != ModeReactive || d.IopsRate() != iops {
		t.Fatalf("supported share must recover only via Refresh, got mode=%s iops=%d", d.Mode(), d.IopsRate())
	}
}

// Real-time sustained bandwidth 429s must switch to reactive AIMD before any
// poll delta is observed (the fast path) and halve the bandwidth target,
// leaving IOPS at its proactive share.
func TestDualResource_ResponseSignalTriggersReactiveBandwidth(t *testing.T) {
	numofWorkers := 1
	iopsLimit := int64(1000)
	bwLimit := int64(100 * 1024 * 1024)
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	cfg := DefaultRateLimitConfig()
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, true)

	// Prime proactive baseline; no throttles yet.
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}
	if d.Mode() != ModeProactive {
		t.Fatalf("want proactive after prime, got %s", d.Mode())
	}

	// Feed a burst of bandwidth 429s inside the response window. The gate needs
	// ResponseMinEvents (5) throttles at >= ResponseMinRatio (0.2).
	var lastBackoff time.Duration
	for i := 0; i < cfg.ResponseMinEvents; i++ {
		lastBackoff = d.HandleResponse(ThrottleBandwidth, 0)
		clk.Advance(100 * time.Millisecond)
		t.Logf("429 burst i=%d: mode=%s backoff=%v", i, d.Mode(), lastBackoff)
	}

	if d.Mode() != ModeReactive {
		t.Fatalf("want reactive after sustained 429s, got %s", d.Mode())
	}
	if got := d.BandwidthRate(); got != bwLimit/2 { // BandwidthLimit/2, seeded from lastStats
		t.Fatalf("bandwidth target after fast-path halving: want %d, got %d", bwLimit/2, got)
	}
	if lastBackoff <= 0 {
		t.Fatal("want positive backoff on sustained response throttle")
	}
	// IOPS was never throttled and the fast path must not ramp it.
	if got := d.IopsRate(); got != iopsLimit/(int64(numofWorkers)) { // IopsLimit/2, seeded from lastStats
		t.Fatalf("iops should stay at proactive share, got %d", got)
	}
}

// Retry-After from the response overrides the computed backoff on the fast path.
func TestDualResource_ResponseRetryAfterOverridesBackoff(t *testing.T) {
	numofWorkers := 1
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: 1000, BandwidthLimitBytesPerSec: 100 * 1024 * 1024}}
	cfg := DefaultRateLimitConfig()
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, true)
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	var backoff time.Duration
	for i := 0; i < cfg.ResponseMinEvents; i++ {
		backoff = d.HandleResponse(ThrottleIops, 3.0) // Retry-After: 3s
		clk.Advance(100 * time.Millisecond)
	}
	t.Logf("final backoff with Retry-After=3s: %v", backoff)
	if backoff != 3*time.Second {
		t.Fatalf("want Retry-After backoff of 3s, got %v", backoff)
	}
}

// Return to proactive requires BOTH the poll delta signal and the
// real-time response signal to be quiet.
func TestDualResource_ReturnToProactiveRequiresBothQuiet(t *testing.T) {
	clk := newManualTestClock(time.Unix(0, 0))
	numofWorkers := 1
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: 1000, BandwidthLimitBytesPerSec: 100 * 1024 * 1024}}
	cfg := DefaultRateLimitConfig()
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, true)
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	// Drive reactive via a stats IOPS delta.
	src.stats.IopsThrottleCount = 5
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	t.Logf("after stats delta: mode=%s", d.Mode())
	if d.Mode() != ModeReactive {
		t.Fatalf("want reactive after stats delta, got %s", d.Mode())
	}

	// Stats now quiet (no further delta), but a fresh sustained 429 burst keeps
	// the response signal hot. A poll must NOT return to proactive.
	for i := 0; i < cfg.ResponseMinEvents; i++ {
		d.HandleResponse(ThrottleIops, 0)
		clk.Advance(100 * time.Millisecond)
	}
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if d.Mode() != ModeReactive {
		t.Fatalf("response signal still hot: want reactive, got %s", d.Mode())
	}

	// Let BOTH signals go quiet past the quiet window, then poll: proactive.
	clk.Advance(cfg.QuietForProactiveReturn + time.Second)
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	t.Logf("after quiet window: mode=%s iopsRate=%d", d.Mode(), d.IopsRate())
	if d.Mode() != ModeProactive {
		t.Fatalf("both signals quiet: want proactive, got %s", d.Mode())
	}
	if got := d.IopsRate(); got != 1000 { // equal share restored: IopsLimit/numofWorkers
		t.Fatalf("want restored proactive share 1000, got %d", got)
	}
}

// A Blob-style controller (pollStatsSignal=false, e.g. NewBlobController) must
// IGNORE poll-based throttle-counter deltas entirely, and switch to reactive
// only on sustained real-time 429/503 responses.
func TestDualResource_BlobIgnoresStatsSignal(t *testing.T) {
	numofWorkers := 1
	clk := newManualTestClock(time.Unix(0, 0))
	// Blob is bandwidth-only: IopsLimit 0 (unlimited), bandwidth from job rate.
	src := &fakeStatsSource{stats: ResourceStats{BandwidthLimitBytesPerSec: 100 * 1024 * 1024}}
	cfg := DefaultRateLimitConfig()
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, false) // no poll-based stats signal

	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}
	if d.Mode() != ModeProactive {
		t.Fatalf("want proactive after prime, got %s", d.Mode())
	}

	// A poll-based throttle-counter delta must be ignored for Blob.
	src.stats.BandwidthThrottleCount = 10
	src.stats.IopsThrottleCount = 10
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	t.Logf("blob after stats delta (should stay proactive): mode=%s", d.Mode())
	if d.Mode() != ModeProactive {
		t.Fatalf("Blob must ignore stats deltas: want proactive, got %s", d.Mode())
	}

	// Sustained real-time 429s must still drive it reactive on bandwidth.
	for i := 0; i < cfg.ResponseMinEvents; i++ {
		d.HandleResponse(ThrottleBandwidth, 0)
		clk.Advance(100 * time.Millisecond)
	}
	if d.Mode() != ModeReactive {
		t.Fatalf("Blob must react to sustained responses: want reactive, got %s", d.Mode())
	}
}

// SetActiveWorkerCount updates the number of active workers, which is used to
// compute the equal-share target rates in proactive mode. It does not trigger a
// refresh, so the caller must call Refresh() to update the rates after changing
// the active worker count.
func TestDualResource_MultiWorker(t *testing.T) {
	numofWorkers := 2
	iopsLimit := int64(1000)
	bwLimit := int64(100 * 1024 * 1024)
	perWorkerIops := iopsLimit / int64(numofWorkers)
	perWorkerBw := bwLimit / int64(numofWorkers)

	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	sink := &recordingSink{}

	d := newRateLimitControllerWithClock(sink, src, clk, numofWorkers, DefaultRateLimitConfig(), true) // 1 active worker
	t.Logf("setup: workers=%d iopsLimit=%d bwLimit=%d", numofWorkers, src.stats.IopsLimit, src.stats.BandwidthLimitBytesPerSec)

	if _, err := d.Refresh(); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	t.Logf("after refresh: mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if d.Mode() != ModeProactive {
		t.Fatalf("expected proactive mode, got %s", d.Mode())
	}
	t.Logf("Running in : mode=%s iopsRate=%d bwRate=%d", d.Mode(), d.IopsRate(), d.BandwidthRate())
	if got := d.IopsRate(); got != perWorkerIops { // 1000 / 1
		t.Fatalf("IOPs share: want %d, got %d", perWorkerIops, got)
	}
	t.Logf("Validated the IOPs in Proactive Mode")
	wantBw := (bwLimit / int64(numofWorkers))
	if got := d.BandwidthRate(); got != wantBw {
		t.Fatalf("bandwidth share: want %d, got %d", wantBw, got)
	}
	t.Logf("Validated the bandwidth in Proactive Mode")
	// The controller must have driven the sink with the same equal-share rates.
	if bw, iops := sink.rates(); bw != perWorkerBw || iops != perWorkerIops {
		t.Fatalf("sink not driven: bw=%d iops=%d, want bw=%d iops=%d", bw, iops, perWorkerBw, perWorkerIops)
	}
	numofWorkers = 4
	d.SetActiveWorkerCount(numofWorkers)
	t.Logf("Worker count got updated to : %d", numofWorkers)
	perWorkerIops = iopsLimit / int64(numofWorkers)
	perWorkerBw = bwLimit / int64(numofWorkers)
	if got := d.IopsRate(); got != perWorkerIops { // 1000 / 4
		t.Fatalf("IOPs share: want %d, got %d with workers:%d", perWorkerIops, got, numofWorkers)
	}
	if got := d.BandwidthRate(); got != perWorkerBw { // 100 * 1024 * 1024 / 4
		t.Fatalf("bandwidth share: want %d, got %d with workers:%d", perWorkerBw, got, numofWorkers)
	}

	t.Logf("Equal share validation after increasing worker count in Proactive Mode is successful")
	numofWorkers = 1
	d.SetActiveWorkerCount(numofWorkers)
	t.Logf("Worker count got updated to : %d", numofWorkers)
	perWorkerIops = iopsLimit / int64(numofWorkers)
	perWorkerBw = bwLimit / int64(numofWorkers)
	if got := d.IopsRate(); got != perWorkerIops { // 1000 / 1
		t.Fatalf("IOPs share: want %d, got %d with workers:%d", perWorkerIops, got, numofWorkers)
	}
	if got := d.BandwidthRate(); got != perWorkerBw { // 100 * 1024 * 1024 / 1
		t.Fatalf("bandwidth share: want %d, got %d with workers:%d", perWorkerBw, got, numofWorkers)
	}

	t.Logf("Equal share validation after decreasing worker count in Proactive Mode is successful")
}

// Reactive AIMD must multiplicatively HALVE both the IOPS and bandwidth targets
// on each fresh poll throttle delta (debounced by the backoff window), driving
// them down toward their configured minimums.
func TestDualResource_ReactiveMultiplicativeDecrease(t *testing.T) {
	const iopsLimit = int64(1000)
	const bwLimit = int64(100 * 1024 * 1024)
	numofWorkers := 1
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, DefaultRateLimitConfig(), true)

	// Prime the baseline; the first poll never counts as a throttle.
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	// Each step advances the clock past the debounce window and reports a fresh
	// throttle delta on BOTH dimensions, so both targets must halve once.
	wantIops := iopsLimit
	wantBw := bwLimit
	for step := 1; step <= 3; step++ {
		clk.Advance(5 * time.Second)
		src.stats.IopsThrottleCount = int64(step)
		src.stats.BandwidthThrottleCount = int64(step)
		if _, err := d.Refresh(); err != nil {
			t.Fatalf("refresh step %d: %v", step, err)
		}
		wantIops /= 2
		wantBw /= 2
		t.Logf("step %d: mode=%s iopsRate=%d bwRate=%d", step, d.Mode(), d.IopsRate(), d.BandwidthRate())
		if d.Mode() != ModeReactive {
			t.Fatalf("step %d: want reactive, got %s", step, d.Mode())
		}
		if got := d.IopsRate(); got != wantIops {
			t.Fatalf("step %d: IOPS after halving: want %d, got %d", step, wantIops, got)
		}
		if got := d.BandwidthRate(); got != wantBw {
			t.Fatalf("step %d: bandwidth after halving: want %d, got %d", step, wantBw, got)
		}
	}
}

// Reactive AIMD must additively INCREASE a non-throttled resource by exactly one
// step per poll while the controller is still reactive (held there by throttling
// on the OTHER dimension), ramping it back toward its limit. One step is
// IncreaseFraction of the reported limit.
func TestDualResource_ReactiveAdditiveIncrease(t *testing.T) {
	const iopsLimit = int64(1000)
	const bwLimit = int64(100 * 1024 * 1024)
	numofWorkers := 1

	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	cfg := DefaultRateLimitConfig()
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, true)

	wantIopsStep := additiveStep(iopsLimit, cfg.IncreaseFraction, cfg.IopsStep)
	wantBwStep := additiveStep(bwLimit, cfg.IncreaseFraction, cfg.BandwidthStep)

	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	// Establish reactive targets by throttling BOTH dimensions once: IOPS -> 500,
	// bandwidth -> 50 MiB.
	throttleCount := int64(1)
	clk.Advance(5 * time.Second)
	src.stats.IopsThrottleCount = throttleCount
	src.stats.BandwidthThrottleCount = throttleCount
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("seed reactive: %v", err)
	}
	if d.Mode() != ModeReactive {
		t.Fatalf("want reactive after seed, got %s", d.Mode())
	}
	wantBw := bwLimit / 2
	if got := d.BandwidthRate(); got != wantBw {
		t.Fatalf("seed bandwidth: want %d, got %d", wantBw, got)
	}

	// Keep throttling ONLY IOPS on each poll; bandwidth stays quiet and must ramp
	// up by exactly BandwidthStep per Refresh.
	for step := 1; step <= 3; step++ {
		clk.Advance(10 * time.Second)
		throttleCount++
		src.stats.IopsThrottleCount = throttleCount // fresh IOPS delta holds reactive
		if _, err := d.Refresh(); err != nil {
			t.Fatalf("bw increase step %d: %v", step, err)
		}
		wantBw += wantBwStep
		t.Logf("bw step %d: mode=%s bwRate=%d", step, d.Mode(), d.BandwidthRate())
		if got := d.BandwidthRate(); got != wantBw {
			t.Fatalf("bw step %d: additive increase: want %d, got %d", step, wantBw, got)
		}
	}

	// Now hold reactive by throttling ONLY bandwidth; IOPS stays quiet and must
	// ramp up by exactly IopsStep per Refresh.
	wantIops := d.IopsRate()
	for step := 1; step <= 3; step++ {
		clk.Advance(10 * time.Second)
		src.stats.BandwidthThrottleCount++ // fresh bandwidth delta holds reactive
		if _, err := d.Refresh(); err != nil {
			t.Fatalf("iops increase step %d: %v", step, err)
		}
		wantIops += wantIopsStep
		t.Logf("iops step %d: mode=%s iopsRate=%d", step, d.Mode(), d.IopsRate())
		if got := d.IopsRate(); got != wantIops {
			t.Fatalf("iops step %d: additive increase: want %d, got %d", step, wantIops, got)
		}
	}
}

// DisableBandwidth must force the bandwidth dimension to a permanent 0
// (unlimited) target in proactive equal-share, while IOPS keeps its normal
// per-worker share. Used for Azure Files File-to-File jobs that want IOPS
// throttling only.
func TestDualResource_DisableBandwidthProactiveShareForcedToZero(t *testing.T) {
	numofWorkers := 1
	iopsLimit := int64(1000)
	bwLimit := int64(100 * 1024 * 1024)
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	sink := &recordingSink{}
	cfg := DefaultRateLimitConfig()
	cfg.DisableBandwidth = true
	d := newRateLimitControllerWithClock(sink, src, clk, numofWorkers, cfg, true)

	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}
	if d.Mode() != ModeProactive {
		t.Fatalf("expected proactive mode, got %s", d.Mode())
	}
	if got := d.BandwidthRate(); got != 0 {
		t.Fatalf("bandwidth must stay 0 with DisableBandwidth, got %d", got)
	}
	if got := d.IopsRate(); got != iopsLimit {
		t.Fatalf("IOPS share unaffected: want %d, got %d", iopsLimit, got)
	}
	if bw, iops := sink.rates(); bw != 0 || iops != iopsLimit {
		t.Fatalf("sink not driven correctly: bw=%d iops=%d, want bw=0 iops=%d", bw, iops, iopsLimit)
	}
}

// A poll-based throttle delta on BOTH dimensions must still halve IOPS
// normally while leaving bandwidth pinned at 0 when DisableBandwidth is set.
func TestDualResource_DisableBandwidthIgnoresPollThrottleDelta(t *testing.T) {
	const iopsLimit = int64(1000)
	const bwLimit = int64(100 * 1024 * 1024)
	numofWorkers := 1
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	cfg := DefaultRateLimitConfig()
	cfg.DisableBandwidth = true
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, true)

	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	wantIops := iopsLimit
	for step := 1; step <= 3; step++ {
		clk.Advance(5 * time.Second)
		src.stats.IopsThrottleCount = int64(step)
		src.stats.BandwidthThrottleCount = int64(step)
		if _, err := d.Refresh(); err != nil {
			t.Fatalf("refresh step %d: %v", step, err)
		}
		wantIops /= 2
		if d.Mode() != ModeReactive {
			t.Fatalf("step %d: want reactive, got %s", step, d.Mode())
		}
		if got := d.IopsRate(); got != wantIops {
			t.Fatalf("step %d: IOPS after halving: want %d, got %d", step, wantIops, got)
		}
		if got := d.BandwidthRate(); got != 0 {
			t.Fatalf("step %d: bandwidth must stay 0, got %d", step, got)
		}
	}
}

// Sustained real-time bandwidth 429/503 responses must not move the
// bandwidth target at all when DisableBandwidth is set.
func TestDualResource_DisableBandwidthIgnoresResponseSignal(t *testing.T) {
	numofWorkers := 1
	iopsLimit := int64(1000)
	bwLimit := int64(100 * 1024 * 1024)
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	cfg := DefaultRateLimitConfig()
	cfg.DisableBandwidth = true
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, true)

	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	for i := 0; i < cfg.ResponseMinEvents; i++ {
		d.HandleResponse(ThrottleBandwidth, 0)
		clk.Advance(100 * time.Millisecond)
	}

	if got := d.BandwidthRate(); got != 0 {
		t.Fatalf("bandwidth must stay 0 despite sustained bandwidth 429s, got %d", got)
	}
	if got := d.IopsRate(); got != iopsLimit {
		t.Fatalf("IOPS must be untouched by bandwidth-only responses: want %d, got %d", iopsLimit, got)
	}
}

// While reactive mode is held open by ongoing IOPS throttling, the bandwidth
// dimension's additive-increase recovery must never move it off 0 when
// DisableBandwidth is set.
func TestDualResource_DisableBandwidthNeverRampsViaAdditiveIncrease(t *testing.T) {
	const iopsLimit = int64(1000)
	const bwLimit = int64(100 * 1024 * 1024)
	numofWorkers := 1
	clk := newManualTestClock(time.Unix(0, 0))
	src := &fakeStatsSource{stats: ResourceStats{IopsLimit: iopsLimit, BandwidthLimitBytesPerSec: bwLimit}}
	cfg := DefaultRateLimitConfig()
	cfg.DisableBandwidth = true
	d := newRateLimitControllerWithClock(&recordingSink{}, src, clk, numofWorkers, cfg, true)

	if _, err := d.Refresh(); err != nil {
		t.Fatalf("prime: %v", err)
	}

	// Seed reactive mode via an IOPS delta only; bandwidth stays quiet from the start.
	throttleCount := int64(1)
	clk.Advance(5 * time.Second)
	src.stats.IopsThrottleCount = throttleCount
	if _, err := d.Refresh(); err != nil {
		t.Fatalf("seed reactive: %v", err)
	}
	if d.Mode() != ModeReactive {
		t.Fatalf("want reactive after seed, got %s", d.Mode())
	}
	if got := d.BandwidthRate(); got != 0 {
		t.Fatalf("bandwidth must stay 0 after seeding reactive via IOPS, got %d", got)
	}

	// Keep throttling ONLY IOPS on each poll (holds reactive mode open); bandwidth
	// stays quiet throughout, which would normally trigger its additive-increase
	// recovery toward bwLimit. It must instead stay pinned at 0.
	for step := 1; step <= 3; step++ {
		clk.Advance(10 * time.Second)
		throttleCount++
		src.stats.IopsThrottleCount = throttleCount
		if _, err := d.Refresh(); err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		if d.Mode() != ModeReactive {
			t.Fatalf("step %d: want reactive, got %s", step, d.Mode())
		}
		if got := d.BandwidthRate(); got != 0 {
			t.Fatalf("step %d: bandwidth must stay 0, got %d", step, got)
		}
	}
}

func TestParseRateLimitHTTPResponseExtractsWrappedSourceAndRestoresBody(t *testing.T) {
	body := `<?xml version="1.0"?><Error><Code>CannotVerifyCopySource</Code><Message>Could not verify</Message><CopySourceStatusCode>503</CopySourceStatusCode><CopySourceErrorCode>ServerBusy</CopySourceErrorCode><CopySourceErrorMessage>Egress is over the account limit.</CopySourceErrorMessage></Error>`
	response := &http.Response{
		StatusCode: http.StatusInternalServerError,
		Header: http.Header{
			"Retry-After": []string{"2"},
		},
		Body: io.NopCloser(strings.NewReader(body)),
	}

	got, err := ParseRateLimitHTTPResponse(response)
	if err != nil {
		t.Fatalf("ParseRateLimitHTTPResponse returned error: %v", err)
	}
	if got.ErrorCode != "CannotVerifyCopySource" {
		t.Fatalf("error code: got %q", got.ErrorCode)
	}
	if got.CopySourceStatusCode != http.StatusServiceUnavailable {
		t.Fatalf("copy source status: got %d", got.CopySourceStatusCode)
	}
	if got.CopySourceErrorCode != "ServerBusy" || got.CopySourceErrorMessage != "Egress is over the account limit." {
		t.Fatalf("copy source error: code=%q message=%q", got.CopySourceErrorCode, got.CopySourceErrorMessage)
	}
	if got.RetryAfter != "2" {
		t.Fatalf("Retry-After: got %q", got.RetryAfter)
	}

	restored, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read restored response body: %v", err)
	}
	if string(restored) != body {
		t.Fatalf("restored body mismatch: got %q", restored)
	}

	classification := ClassifyBlobRateLimitResponse(got, RateLimitTarget)
	if classification.Outcome != RateLimitOutcomeThrottle ||
		classification.Side != RateLimitSource ||
		classification.Dimension != RateLimitEgress {
		t.Fatalf("wrapped source classification: got %+v", classification)
	}
}

func TestParseRateLimitHTTPResponseBoundsParsingAndPreservesEntireBody(t *testing.T) {
	body := `<Error><Code>ServerBusy</Code><Message>Ingress is over the account limit.</Message></Error>` +
		strings.Repeat("x", maxRateLimitErrorBodyBytes)
	response := &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
	}

	got, err := ParseRateLimitHTTPResponse(response)
	if err != nil {
		t.Fatalf("ParseRateLimitHTTPResponse returned error: %v", err)
	}
	if !got.ErrorBodyTruncated {
		t.Fatal("expected long error body to be marked truncated")
	}
	if len(got.RawErrorBody) != maxRateLimitErrorBodyBytes {
		t.Fatalf("parsed body size: got %d", len(got.RawErrorBody))
	}

	restored, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read restored response body: %v", err)
	}
	if string(restored) != body {
		t.Fatal("truncated parsing changed the body seen by the downstream SDK")
	}
}

func TestParseRateLimitHTTPResponseDoesNotReadSuccessBody(t *testing.T) {
	body := &rateLimitReadCounter{Reader: strings.NewReader("success payload")}
	response := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       body,
	}

	got, err := ParseRateLimitHTTPResponse(response)
	if err != nil {
		t.Fatalf("ParseRateLimitHTTPResponse returned error: %v", err)
	}
	if body.reads != 0 {
		t.Fatalf("success body read %d times, want none", body.reads)
	}
	if got.RawErrorBody != "" {
		t.Fatalf("success response has parsed error body %q", got.RawErrorBody)
	}
}

func TestParseRateLimitHTTPResponseUsesReasonPhraseForBodylessError(t *testing.T) {
	head := func(status string) RateLimitResponseClassification {
		header := make(http.Header)
		header.Set("x-ms-error-code", "ServerBusy")
		parsed, err := ParseRateLimitHTTPResponse(&http.Response{
			StatusCode: http.StatusServiceUnavailable, Status: status, Header: header, Body: http.NoBody,
		})
		if err != nil {
			t.Fatalf("ParseRateLimitHTTPResponse(%q): %v", status, err)
		}
		return ClassifyBlobRateLimitResponse(parsed, RateLimitTarget)
	}

	if got := head("503 Operations per second is over the account limit."); got.Outcome != RateLimitOutcomeThrottle || got.Dimension != RateLimitOps {
		t.Fatalf("Azure reason phrase classification=%+v, want ops throttle", got)
	}
	if got := head("503 Service Unavailable"); got.Outcome != RateLimitOutcomeThrottle || got.Dimension != RateLimitPartition {
		t.Fatalf("standard reason phrase classification=%+v, want partition throttle", got)
	}
}

type rateLimitReadCounter struct {
	io.Reader
	reads int
}

func (r *rateLimitReadCounter) Read(p []byte) (int, error) {
	r.reads++
	return r.Reader.Read(p)
}

func (r *rateLimitReadCounter) Close() error { return nil }

func TestClassifyBlobRateLimitResponse(t *testing.T) {
	tests := []struct {
		name     string
		response RateLimitHTTPResponse
		side     RateLimitSide
		want     RateLimitResponseClassification
	}{
		{
			name: "success",
			response: RateLimitHTTPResponse{
				StatusCode: http.StatusOK,
			},
			side: RateLimitTarget,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeSuccess, Side: RateLimitTarget},
		},
		{
			name: "target ingress",
			response: RateLimitHTTPResponse{
				StatusCode:   http.StatusServiceUnavailable,
				ErrorMessage: "Ingress is over the account limit.",
			},
			side: RateLimitTarget,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitTarget, Dimension: RateLimitBandwidth},
		},
		{
			name: "target egress is not bandwidth",
			response: RateLimitHTTPResponse{
				StatusCode:   http.StatusServiceUnavailable,
				ErrorMessage: "Egress is over the account limit.",
			},
			side: RateLimitTarget,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitTarget, Dimension: RateLimitEgress},
		},
		{
			name: "ops",
			response: RateLimitHTTPResponse{
				StatusCode:   http.StatusTooManyRequests,
				ErrorMessage: "Operations per second is over the account limit.",
			},
			side: RateLimitTarget,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitTarget, Dimension: RateLimitOps},
		},
		{
			name: "generic server busy is partition",
			response: RateLimitHTTPResponse{
				StatusCode: http.StatusServiceUnavailable,
			},
			side: RateLimitSource,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitSource, Dimension: RateLimitPartition},
		},
		{
			name: "wrapped source without source status is unknown",
			response: RateLimitHTTPResponse{
				StatusCode: http.StatusInternalServerError,
				ErrorCode:  "CannotVerifyCopySource",
			},
			side: RateLimitTarget,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeUnknown, Side: RateLimitSource, Dimension: RateLimitUnknown},
		},
		{
			name: "wrapped source forbidden is classified failure",
			response: RateLimitHTTPResponse{
				StatusCode:           http.StatusInternalServerError,
				ErrorCode:            "CannotVerifyCopySource",
				CopySourceStatusCode: http.StatusForbidden,
			},
			side: RateLimitTarget,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeFailure, Side: RateLimitSource},
		},
		{
			name: "operation timeout",
			response: RateLimitHTTPResponse{
				StatusCode: http.StatusInternalServerError,
				ErrorCode:  "OperationTimedOut",
			},
			side: RateLimitTarget,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeFailure, Side: RateLimitTarget, Dimension: RateLimitTimeout},
		},
		{
			name: "unrelated failure",
			response: RateLimitHTTPResponse{
				StatusCode: http.StatusBadRequest,
			},
			side: RateLimitTarget,
			want: RateLimitResponseClassification{Outcome: RateLimitOutcomeFailure, Side: RateLimitTarget},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := ClassifyBlobRateLimitResponse(test.response, test.side)
			if got != test.want {
				t.Fatalf("classification: got %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestClassifyRateLimitResponseByProvider(t *testing.T) {
	src := func(provider RateLimitProvider) RateLimitClassificationContext {
		return RateLimitClassificationContext{Side: RateLimitSource, Provider: provider}
	}
	throttleOps := RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitSource, Dimension: RateLimitOps}
	unknown := RateLimitResponseClassification{Outcome: RateLimitOutcomeUnknown, Side: RateLimitSource, Dimension: RateLimitUnknown}

	tests := []struct {
		name     string
		response RateLimitHTTPResponse
		ctx      RateLimitClassificationContext
		want     RateLimitResponseClassification
	}{
		{"s3 503 SlowDown", RateLimitHTTPResponse{StatusCode: 503, ErrorCode: "SlowDown"}, src(RateLimitProviderS3), throttleOps},
		{"s3 503 code is case-insensitive", RateLimitHTTPResponse{StatusCode: 503, ErrorCode: "slowdown"}, src(RateLimitProviderS3), throttleOps},
		{"s3 503 ServiceUnavailable is unknown", RateLimitHTTPResponse{StatusCode: 503, ErrorCode: "ServiceUnavailable"}, src(RateLimitProviderS3), unknown},
		{"s3 429", RateLimitHTTPResponse{StatusCode: 429}, src(RateLimitProviderS3), throttleOps},
		{"s3 503 without code is unknown", RateLimitHTTPResponse{StatusCode: 503}, src(RateLimitProviderS3), unknown},
		{"s3 429 TooManyRequests", RateLimitHTTPResponse{StatusCode: 429, ErrorCode: "TooManyRequests"}, src(RateLimitProviderS3), throttleOps},
		{"s3 503 provider-specific error is unknown", RateLimitHTTPResponse{StatusCode: 503, ErrorCode: "XMinioServerNotInitialized"}, src(RateLimitProviderS3), unknown},
		{"unrecognized provider uses default S3 rules", RateLimitHTTPResponse{StatusCode: 503}, src("other"), unknown},
		{"s3 504 is timeout", RateLimitHTTPResponse{StatusCode: 504}, src(RateLimitProviderS3), RateLimitResponseClassification{Outcome: RateLimitOutcomeFailure, Side: RateLimitSource, Dimension: RateLimitTimeout}},
		{
			"azure 503 without code stays partition throttle",
			RateLimitHTTPResponse{StatusCode: 503},
			src(RateLimitProviderAzureBlob),
			RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitSource, Dimension: RateLimitPartition},
		},
		{
			"wrapped s3 SlowDown uses source provider",
			RateLimitHTTPResponse{StatusCode: 500, ErrorCode: "CannotVerifyCopySource", CopySourceStatusCode: 503, CopySourceErrorCode: "SlowDown"},
			RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob, SourceProvider: RateLimitProviderS3},
			throttleOps,
		},
		{
			"wrapped s3 generic 503 is unknown",
			RateLimitHTTPResponse{StatusCode: 500, ErrorCode: "CannotVerifyCopySource", CopySourceStatusCode: 503, CopySourceErrorCode: "ServiceUnavailable"},
			RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob, SourceProvider: RateLimitProviderS3},
			unknown,
		},
		{
			"target 503 still uses azure rules when source is s3",
			RateLimitHTTPResponse{StatusCode: 503, ErrorMessage: "Ingress is over the account limit."},
			RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob, SourceProvider: RateLimitProviderS3},
			RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitTarget, Dimension: RateLimitBandwidth},
		},
		{
			"azure files 429 maps ops from its message",
			RateLimitHTTPResponse{StatusCode: 429, ErrorMessage: "Operations per second is over the account limit."},
			RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureFiles},
			RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitTarget, Dimension: RateLimitOps},
		},
		{
			"azure files 503 maps ingress to bandwidth",
			RateLimitHTTPResponse{StatusCode: 503, ErrorMessage: "Ingress is over the account limit."},
			RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureFiles},
			RateLimitResponseClassification{Outcome: RateLimitOutcomeThrottle, Side: RateLimitTarget, Dimension: RateLimitBandwidth},
		},
		{
			"azure files 503 without known message is unknown",
			RateLimitHTTPResponse{StatusCode: 503, ErrorMessage: "Server busy."},
			RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureFiles},
			RateLimitResponseClassification{Outcome: RateLimitOutcomeUnknown, Side: RateLimitTarget, Dimension: RateLimitUnknown},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ClassifyRateLimitResponse(test.response, test.ctx); got != test.want {
				t.Fatalf("classification: got %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestObserveAzureFilesResponseKeepsThrottleDimensionSeparate(t *testing.T) {
	accounting := NewRateLimitAccounting()
	response := &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Body:       io.NopCloser(strings.NewReader("<Error><Message>Egress is over the account limit.</Message></Error>")),
	}
	metadata := RateLimitAttemptMetadata{
		Endpoint:     "account.file.core.windows.net/share",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Operation:    "UploadRangeFromURL",
		Dimensions:   []RateLimitDimension{RateLimitBandwidth, RateLimitOps},
		Bytes:        4 * 1024 * 1024,
		Ops:          1,
	}
	if err := ObserveRateLimitHTTPResponse(accounting, metadata, RateLimitClassificationContext{
		Side:     RateLimitTarget,
		Provider: RateLimitProviderAzureFiles,
	}, response); err != nil {
		t.Fatal(err)
	}

	snapshot := accounting.ResponseSnapshot()
	bandwidth := snapshot[RateLimitStreamKey{
		Endpoint:     metadata.Endpoint,
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Dimension:    RateLimitBandwidth,
	}]
	ops := snapshot[RateLimitStreamKey{
		Endpoint:     metadata.Endpoint,
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Dimension:    RateLimitOps,
	}]
	if bandwidth.Responses != 1 || bandwidth.Throttles != 1 {
		t.Fatalf("bandwidth stream = %+v, want one throttled response", bandwidth)
	}
	if ops.Responses != 1 || ops.Throttles != 0 {
		t.Fatalf("ops stream = %+v, want one non-throttle response", ops)
	}
}

func TestRateLimitObservationWarningsAreBoundedAndRedactBodyReadErrors(t *testing.T) {
	rateLimitObservationTraceState.Lock()
	oldLastLog := rateLimitObservationTraceState.lastLog
	oldSuppressed := rateLimitObservationTraceState.suppressed
	rateLimitObservationTraceState.lastLog = time.Time{}
	rateLimitObservationTraceState.suppressed = 0
	rateLimitObservationTraceState.Unlock()
	t.Cleanup(func() {
		rateLimitObservationTraceState.Lock()
		rateLimitObservationTraceState.lastLog = oldLastLog
		rateLimitObservationTraceState.suppressed = oldSuppressed
		rateLimitObservationTraceState.Unlock()
	})

	logger := &rateLimitTraceTestLogger{level: LogInfo}
	bodyReadErr := errors.Join(errRateLimitErrorBodyRead, errors.New("SAS=secret"))
	LogRateLimitObservationError(logger, "Azure Files response parsing", "UploadRangeFromURL", bodyReadErr)

	var wg sync.WaitGroup
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			LogRateLimitObservationError(logger, "Azure SDK retry observation", "UploadRangeFromURL", errors.New("invalid metadata"))
		}()
	}
	wg.Wait()
	if got := len(logger.messages); got != 1 {
		t.Fatalf("want one warning within the interval, got %d: %v", got, logger.messages)
	}
	if strings.Contains(logger.messages[0], "SAS=secret") ||
		!strings.Contains(logger.messages[0], "read rate-limit HTTP error body") {
		t.Fatalf("body read warning was not safely summarized: %q", logger.messages[0])
	}

	rateLimitObservationTraceState.Lock()
	rateLimitObservationTraceState.lastLog = time.Now().Add(-time.Minute)
	rateLimitObservationTraceState.Unlock()
	LogRateLimitObservationError(logger, "enumeration annotation", "ListObjects", errors.New("invalid metadata"))
	if got := len(logger.messages); got != 2 || !strings.Contains(logger.messages[1], "suppressed 200 additional observation error(s)") {
		t.Fatalf("want suppression count in the next warning, got %v", logger.messages)
	}
}

func TestRateLimitObservationActivationIsOncePerAccounting(t *testing.T) {
	oldLogger := AzcopyCurrentJobLogger
	logger := &rateLimitTraceTestLogger{level: LogInfo}
	AzcopyCurrentJobLogger = logger
	t.Cleanup(func() { AzcopyCurrentJobLogger = oldLogger })

	accounting := NewRateLimitAccounting()
	ctx := WithRateLimitAccounting(context.Background(), accounting)
	for range 10 {
		_, err := WithRateLimitAttempt(ctx, RateLimitAttemptMetadata{
			Endpoint:     "account.file.core.windows.net/share",
			Side:         RateLimitTarget,
			TrafficClass: RateLimitCopy,
			Path:         RateLimitServerSideCopy,
			Operation:    "UploadRangeFromURL",
		}, RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureFiles})
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := len(logger.messages); got != 1 ||
		logger.messages[0] != "[ratelimit] passive observation active for copy requests" {
		t.Fatalf("want one activation trace per accounting instance, got %v", logger.messages)
	}
}

func TestRateLimitGoodputTracesKeepDirectionsAndUnitsSeparate(t *testing.T) {
	oldLogger := AzcopyCurrentJobLogger
	logger := &rateLimitTraceTestLogger{level: LogInfo}
	AzcopyCurrentJobLogger = logger
	t.Cleanup(func() { AzcopyCurrentJobLogger = oldLogger })

	accounting := NewRateLimitAccounting()
	metadata := RateLimitAttemptMetadata{
		Endpoint: "target.blob.core.windows.net", Side: RateLimitTarget,
		TrafficClass: RateLimitCopy, Path: RateLimitServerSideCopy,
		Operation: "PutBlockFromURL", SourceEndpoint: "source.blob.core.windows.net",
		Bytes: 6000, Ops: 1,
	}
	classification := RateLimitClassificationContext{
		Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob, SourceProvider: RateLimitProviderAzureBlob,
	}
	observe := func(metadata RateLimitAttemptMetadata, classification RateLimitClassificationContext, status int) {
		t.Helper()
		err := ObserveRateLimitHTTPResponse(accounting, metadata, classification, &http.Response{
			StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("")),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	observe(metadata, classification, http.StatusCreated)
	observe(metadata, classification, http.StatusInternalServerError)
	observe(RateLimitAttemptMetadata{
		Endpoint: "s3.amazonaws.com/bucket", Side: RateLimitSource,
		TrafficClass: RateLimitCopy, Path: RateLimitClientSideCopy, Operation: "GetObject", Bytes: 9000, Ops: 1,
	}, RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderS3}, http.StatusOK)
	observe(RateLimitAttemptMetadata{
		Endpoint: "s3.amazonaws.com/bucket", Side: RateLimitSource,
		TrafficClass: RateLimitCopy, Path: RateLimitClientSideCopy, Operation: "StatObject", Ops: 1,
	}, RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderS3}, http.StatusOK)
	enumeration := metadata
	enumeration.TrafficClass, enumeration.Bytes = RateLimitEnumeration, 0
	observe(enumeration, classification, http.StatusOK)

	start := time.Now()
	accounting.logRateLimitGoodput(start, start.Add(30*time.Second), make(map[rateLimitGoodputKey]uint64))
	if len(logger.messages) != 0 {
		t.Fatalf("unexpected goodput traces at Info level: %v", logger.messages)
	}
	logger.ChangeLogLevel(LogDebug)
	previous := make(map[rateLimitGoodputKey]uint64)
	accounting.logRateLimitGoodput(start, start.Add(30*time.Second), previous)
	if len(logger.messages) != 3 {
		t.Fatalf("want target bytes, source-proxy bytes, and source requests; got %v", logger.messages)
	}
	for _, message := range logger.messages {
		switch {
		case strings.Contains(message, "endpoint=target.blob.core.windows.net"):
			if !strings.Contains(message, "side=dst direction=ingress") || !strings.Contains(message, "measurement=response") ||
				!strings.Contains(message, "goodput=200.000 unit=B/s") {
				t.Errorf("incorrect target trace: %s", message)
			}
		case strings.Contains(message, "endpoint=source.blob.core.windows.net"):
			if !strings.Contains(message, "side=src direction=egress") || !strings.Contains(message, "measurement=server_side_proxy") ||
				!strings.Contains(message, "goodput=200.000 unit=B/s") {
				t.Errorf("incorrect source-proxy trace: %s", message)
			}
		case strings.Contains(message, "endpoint=s3.amazonaws.com/bucket"):
			if !strings.Contains(message, "side=src direction=egress") ||
				!strings.Contains(message, "goodput=0.033 unit=requests/s") {
				t.Errorf("incorrect S3 trace: %s", message)
			}
		default:
			t.Errorf("unexpected trace: %s", message)
		}
	}
	accounting.logRateLimitGoodput(start.Add(30*time.Second), start.Add(60*time.Second), previous)
	if len(logger.messages) != 3 {
		t.Fatalf("unexpected goodput traces for idle interval: %v", logger.messages[3:])
	}
}

func TestParseRateLimitHTTPResponseExtractsS3ErrorCode(t *testing.T) {
	response := &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(`<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>`)),
	}
	parsed, err := ParseRateLimitHTTPResponse(response)
	if err != nil {
		t.Fatal(err)
	}
	got := ClassifyRateLimitResponse(parsed, RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderS3})
	if got.Outcome != RateLimitOutcomeThrottle || got.Dimension != RateLimitOps {
		t.Fatalf("classification: got %+v", got)
	}
}

func TestObserveRateLimitHTTPResponseRecordsPerDimensionSamples(t *testing.T) {
	accounting := NewRateLimitAccounting()
	metadata := RateLimitAttemptMetadata{
		Endpoint:       "target.blob.core.windows.net",
		Side:           RateLimitTarget,
		TrafficClass:   RateLimitCopy,
		Path:           RateLimitServerSideCopy,
		Operation:      "StageBlockFromURL",
		SourceEndpoint: "source.blob.core.windows.net",
		Bytes:          8 * 1024 * 1024,
		Ops:            1,
	}
	classification := RateLimitClassificationContext{
		Side:           RateLimitTarget,
		Provider:       RateLimitProviderAzureBlob,
		SourceProvider: RateLimitProviderAzureBlob,
	}
	response := &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(`<Error><Code>ServerBusy</Code><Message>Ingress is over the account limit.</Message></Error>`)),
	}

	if err := ObserveRateLimitHTTPResponse(accounting, metadata, classification, response); err != nil {
		t.Fatal(err)
	}

	snapshot := accounting.ResponseSnapshot()
	want := map[RateLimitDimension]RateLimitResponseCounts{
		RateLimitBandwidth: {Responses: 1, Throttles: 1},
		RateLimitOps:       {Responses: 1},
		RateLimitPartition: {Responses: 1},
		RateLimitEgress:    {Responses: 1},
		RateLimitTimeout:   {Responses: 1},
	}
	if len(snapshot) != 2*len(want) {
		t.Fatalf("got %d streams, want target and source-proxy dimensions: %+v", len(snapshot), snapshot)
	}
	for dimension, wantCounts := range want {
		targetKey := RateLimitStreamKey{
			Endpoint:     metadata.Endpoint,
			Side:         RateLimitTarget,
			TrafficClass: RateLimitCopy,
			Path:         RateLimitServerSideCopy,
			Dimension:    dimension,
		}
		if got := snapshot[targetKey]; got != wantCounts {
			t.Errorf("%s counts: got %+v, want %+v", dimension, got, wantCounts)
		}
		sourceKey := targetKey
		sourceKey.Endpoint = metadata.SourceEndpoint
		sourceKey.Side = RateLimitSource
		if got, want := snapshot[sourceKey], (RateLimitResponseCounts{Responses: 1}); got != want {
			t.Errorf("%s source-proxy counts: got %+v, want %+v", dimension, got, want)
		}
	}
	diagnostics := accounting.DiagnosticSnapshot()
	if got := diagnostics[RateLimitDiagnosticKey{
		Stream: RateLimitStreamKey{
			Endpoint:     metadata.Endpoint,
			Side:         RateLimitTarget,
			TrafficClass: RateLimitCopy,
			Path:         RateLimitServerSideCopy,
			Dimension:    RateLimitBandwidth,
		},
		Operation:  "StageBlockFromURL",
		StatusCode: http.StatusServiceUnavailable,
	}]; got != 1 {
		t.Fatalf("diagnostic count: got %d, want 1", got)
	}
}

func TestObserveRateLimitHTTPResponseUsesProviderForWrappedSource(t *testing.T) {
	accounting := NewRateLimitAccounting()
	metadata := RateLimitAttemptMetadata{
		Endpoint:       "target.blob.core.windows.net",
		SourceEndpoint: "s3.example.test/bucket",
		SourcePrefix:   "logs/",
		Side:           RateLimitTarget,
		TrafficClass:   RateLimitCopy,
		Path:           RateLimitServerSideCopy,
		Operation:      "StageBlockFromURL",
	}
	classification := RateLimitClassificationContext{
		Side:           RateLimitTarget,
		Provider:       RateLimitProviderAzureBlob,
		SourceProvider: RateLimitProviderS3,
	}
	response := &http.Response{
		StatusCode: http.StatusInternalServerError,
		Header:     http.Header{},
		Body: io.NopCloser(strings.NewReader(
			`<Error><Code>CannotVerifyCopySource</Code><CopySourceStatusCode>503</CopySourceStatusCode><CopySourceErrorCode>SlowDown</CopySourceErrorCode><CopySourceErrorMessage>Slow Down</CopySourceErrorMessage></Error>`)),
	}

	if err := ObserveRateLimitHTTPResponse(accounting, metadata, classification, response); err != nil {
		t.Fatal(err)
	}
	snapshot := accounting.ResponseSnapshot()
	if got := snapshot[RateLimitStreamKey{
		Endpoint:     metadata.SourceEndpoint,
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Dimension:    RateLimitOps,
		Prefix:       "logs/",
	}]; got != (RateLimitResponseCounts{Responses: 1, Throttles: 1}) {
		t.Fatalf("source S3 counts: got %+v", got)
	}
	if got := snapshot[RateLimitStreamKey{
		Endpoint:     metadata.SourceEndpoint,
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Dimension:    RateLimitTimeout,
		Prefix:       "logs/",
	}]; got != (RateLimitResponseCounts{Responses: 1}) {
		t.Fatalf("source timeout denominator: got %+v", got)
	}
	if got := snapshot[RateLimitStreamKey{
		Endpoint:     metadata.Endpoint,
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Dimension:    RateLimitOps,
	}]; got != (RateLimitResponseCounts{Responses: 1}) {
		t.Fatalf("target denominator: got %+v, want one classified response", got)
	}
	if len(snapshot) != 7 {
		t.Fatalf("got %d streams, want target streams and source request-rate/timeout streams", len(snapshot))
	}
}

func TestRateLimitAttemptContextRequiresAndCarriesAccounting(t *testing.T) {
	ctx := context.Background()
	metadata := RateLimitAttemptMetadata{
		Endpoint:     "source.example.test/bucket",
		Side:         RateLimitSource,
		TrafficClass: RateLimitEnumeration,
		Path:         RateLimitDirectListing,
		Operation:    "ListObjects",
	}
	classification := RateLimitClassificationContext{
		Side:     RateLimitSource,
		Provider: RateLimitProviderS3,
	}
	if _, err := WithRateLimitAttempt(ctx, metadata, classification); err == nil {
		t.Fatal("expected missing accounting error")
	}

	accounting := NewRateLimitAccounting()
	ctx = WithRateLimitAccounting(ctx, accounting)
	ctx, err := WithRateLimitAttempt(ctx, metadata, classification)
	if err != nil {
		t.Fatal(err)
	}
	gotAccounting, gotMetadata, gotClassification, ok := RateLimitAttemptFromContext(ctx)
	if !ok || gotAccounting != accounting || gotMetadata.Operation != metadata.Operation || gotClassification != classification {
		t.Fatalf("context attempt: got (%p, %+v, %+v, %t)", gotAccounting, gotMetadata, gotClassification, ok)
	}
}

func TestObserveRateLimitTransportFailureDoesNotEnterResponseDenominator(t *testing.T) {
	accounting := NewRateLimitAccounting()
	metadata := RateLimitAttemptMetadata{
		Endpoint:     "source.example.test/bucket",
		Side:         RateLimitSource,
		TrafficClass: RateLimitEnumeration,
		Path:         RateLimitDirectListing,
		Operation:    "ListObjects",
	}
	classification := RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderS3}
	if err := ObserveRateLimitTransportFailure(accounting, metadata, classification); err != nil {
		t.Fatal(err)
	}
	got := accounting.ResponseSnapshot()[RateLimitStreamKey{
		Endpoint:     metadata.Endpoint,
		Side:         metadata.Side,
		TrafficClass: metadata.TrafficClass,
		Path:         metadata.Path,
		Dimension:    RateLimitOps,
	}]
	if got.Responses != 0 || got.TransportFailures != 1 {
		t.Fatalf("transport counts: got %+v", got)
	}
}

func TestRateLimitRoundTripperRecordsAttemptAndPreservesBody(t *testing.T) {
	const errorBody = `<Error><Code>SlowDown</Code><Message>reduce request rate</Message></Error>`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, errorBody)
	}))
	defer server.Close()

	accounting := NewRateLimitAccounting()
	ctx := WithRateLimitAccounting(context.Background(), accounting)
	ctx, err := WithRateLimitAttempt(ctx, RateLimitAttemptMetadata{
		Endpoint:     "s3.example.test/bucket",
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Operation:    "GetObject",
		Ops:          1,
	}, RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderS3})
	if err != nil {
		t.Fatal(err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := NewRateLimitRoundTripper(nil).RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	gotBody, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotBody) != errorBody {
		t.Fatalf("response body: got %q, want %q", gotBody, errorBody)
	}

	counts := accounting.ResponseSnapshot()[RateLimitStreamKey{
		Endpoint:     "s3.example.test/bucket",
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Dimension:    RateLimitOps,
	}]
	if counts != (RateLimitResponseCounts{Responses: 1, Throttles: 1}) {
		t.Fatalf("response counts: got %+v", counts)
	}
}

func TestRateLimitEndpointIdentityDoesNotRetainPathOrQuery(t *testing.T) {
	got := RateLimitEndpointIdentity("https://Account.blob.core.windows.net/container/blob?sig=secret#fragment")
	if got != "account.blob.core.windows.net" {
		t.Fatalf("endpoint identity: got %q", got)
	}
}

func TestClassifyAzureFilesThrottle(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		message    string
		want       ThrottleKind
	}{
		{"success", http.StatusOK, "", ThrottleNone},
		{"iops", http.StatusTooManyRequests, "Operations per second is over the account limit.", ThrottleIops},
		{"egress", http.StatusServiceUnavailable, "Egress is over the account limit.", ThrottleBandwidth},
		{"ingress", http.StatusTooManyRequests, "Ingress is over the account limit.", ThrottleBandwidth},
		{"unknown", http.StatusServiceUnavailable, "Server busy.", ThrottleUnknown},
		{"unknown empty", http.StatusTooManyRequests, "", ThrottleUnknown},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := ClassifyAzureFilesThrottle(test.statusCode, test.message); got != test.want {
				t.Fatalf("classification: got %v, want %v", got, test.want)
			}
		})
	}
}

func TestRateLimitAccountingSeparatesResponseStreamsAndWork(t *testing.T) {
	accounting := NewRateLimitAccounting()
	copyStream := RateLimitStreamKey{
		Endpoint:     "account-a",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Dimension:    RateLimitBandwidth,
	}
	listingStream := RateLimitStreamKey{
		Endpoint:     "account-a",
		Side:         RateLimitSource,
		TrafficClass: RateLimitEnumeration,
		Path:         RateLimitDirectListing,
		Dimension:    RateLimitOps,
	}

	for _, outcome := range []RateLimitOutcome{
		RateLimitOutcomeSuccess,
		RateLimitOutcomeFailure,
		RateLimitOutcomeThrottle,
		RateLimitOutcomeUnknown,
		RateLimitOutcomeTransportFailure,
	} {
		if err := accounting.RecordResponse(copyStream, outcome); err != nil {
			t.Fatalf("RecordResponse(%d): %v", outcome, err)
		}
	}
	if err := accounting.RecordResponse(listingStream, RateLimitOutcomeThrottle); err != nil {
		t.Fatalf("RecordResponse(listing): %v", err)
	}

	if err := accounting.RecordOfferedWork(RateLimitWorkKey{Dimension: RateLimitWorkBandwidth}, 8*1024*1024); err != nil {
		t.Fatalf("RecordOfferedWork(bytes): %v", err)
	}
	if err := accounting.RecordGoodput(RateLimitWorkKey{Dimension: RateLimitWorkBandwidth}, 8*1024*1024); err != nil {
		t.Fatalf("RecordGoodput(bytes): %v", err)
	}
	if err := accounting.RecordOfferedWork(RateLimitWorkKey{Dimension: RateLimitWorkOps}, 2); err != nil {
		t.Fatalf("RecordOfferedWork(ops): %v", err)
	}
	if err := accounting.RecordGoodput(RateLimitWorkKey{Dimension: RateLimitWorkPrefix, Prefix: "hot/"}, 1); err != nil {
		t.Fatalf("RecordGoodput(prefix): %v", err)
	}

	responses := accounting.ResponseSnapshot()
	if got, want := responses[copyStream], (RateLimitResponseCounts{
		Responses:         3,
		Successes:         1,
		Throttles:         1,
		Unknown:           1,
		TransportFailures: 1,
	}); got != want {
		t.Fatalf("copy response counts: got %+v, want %+v", got, want)
	}
	if got, want := responses[listingStream], (RateLimitResponseCounts{Responses: 1, Throttles: 1}); got != want {
		t.Fatalf("listing response counts: got %+v, want %+v", got, want)
	}

	work := accounting.WorkSnapshot()
	if got, want := work[RateLimitWorkKey{Dimension: RateLimitWorkBandwidth}],
		(RateLimitWorkCounts{OfferedUnits: 8 * 1024 * 1024, GoodputUnits: 8 * 1024 * 1024}); got != want {
		t.Fatalf("bandwidth work counts: got %+v, want %+v", got, want)
	}
	if got, want := work[RateLimitWorkKey{Dimension: RateLimitWorkOps}],
		(RateLimitWorkCounts{OfferedUnits: 2}); got != want {
		t.Fatalf("ops work counts: got %+v, want %+v", got, want)
	}
}

func TestRateLimitWorkRatesAssignRetriesToCompletionSecond(t *testing.T) {
	accounting := NewRateLimitAccounting()
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	metadata := RateLimitAttemptMetadata{
		Endpoint:     "target.blob.core.windows.net",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Operation:    "StageBlock",
		Bytes:        8 * 1024 * 1024,
		Ops:          1,
	}
	classification := RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob}

	for _, attempt := range []struct {
		at     time.Time
		status int
	}{
		{at: start.Add(900 * time.Millisecond), status: http.StatusServiceUnavailable},
		{at: start.Add(2300 * time.Millisecond), status: http.StatusCreated},
	} {
		response := &http.Response{
			StatusCode: attempt.status,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("")),
		}
		if err := observeRateLimitHTTPResponseAt(accounting, metadata, classification, nil, response, attempt.at); err != nil {
			t.Fatalf("observe response at %s: %v", attempt.at, err)
		}
	}

	bandwidthKey := RateLimitWorkKey{
		Endpoint:     metadata.Endpoint,
		Side:         metadata.Side,
		TrafficClass: metadata.TrafficClass,
		Path:         metadata.Path,
		Dimension:    RateLimitWorkBandwidth,
	}
	opsKey := bandwidthKey
	opsKey.Dimension = RateLimitWorkOps
	for _, test := range []struct {
		name        string
		start       time.Time
		wantOffered float64
		wantGoodput float64
	}{
		{"initial failed attempt", start, 8 * 1024 * 1024, 0},
		{"empty intervening second", start.Add(time.Second), 0, 0},
		{"successful retry", start.Add(2 * time.Second), 8 * 1024 * 1024, 8 * 1024 * 1024},
	} {
		t.Run(test.name, func(t *testing.T) {
			snapshot, err := accounting.RateLimitWorkRatesAt(test.start, test.start.Add(time.Second), start.Add(3*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			if !snapshot.Complete {
				t.Fatal("expected a complete one-second work interval")
			}
			if got := snapshot.Rates[bandwidthKey]; got.OfferedUnitsPerSecond != test.wantOffered || got.GoodputUnitsPerSecond != test.wantGoodput {
				t.Errorf("bandwidth rate: got %+v, want offered=%v goodput=%v", got, test.wantOffered, test.wantGoodput)
			}
			wantOpsOffered, wantOpsGoodput := float64(1), float64(0)
			if test.name == "empty intervening second" {
				wantOpsOffered = 0
			}
			if test.name == "successful retry" {
				wantOpsGoodput = 1
			}
			if got := snapshot.Rates[opsKey]; got.OfferedUnitsPerSecond != wantOpsOffered || got.GoodputUnitsPerSecond != wantOpsGoodput {
				t.Errorf("ops rate: got %+v, want offered=%v goodput=%v", got, wantOpsOffered, wantOpsGoodput)
			}
		})
	}
}

func TestRateLimitWorkRatesClientSideCopyKeepsLegsSeparate(t *testing.T) {
	accounting := NewRateLimitAccounting()
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	sourceMetadata := RateLimitAttemptMetadata{
		Endpoint:     "s3.example.test/bucket",
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Operation:    "GetObject",
		Prefix:       "folder/",
		Bytes:        8 * 1024 * 1024,
		Ops:          1,
	}
	sourceResponse := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}
	if err := observeRateLimitHTTPResponseAt(
		accounting,
		sourceMetadata,
		RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderS3},
		nil,
		sourceResponse,
		start.Add(800*time.Millisecond),
	); err != nil {
		t.Fatal(err)
	}

	targetMetadata := RateLimitAttemptMetadata{
		Endpoint:     "target.blob.core.windows.net",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Operation:    "StageBlock",
		Bytes:        8 * 1024 * 1024,
		Ops:          1,
	}
	targetResponse := &http.Response{StatusCode: http.StatusCreated, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}
	if err := observeRateLimitHTTPResponseAt(
		accounting,
		targetMetadata,
		RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob},
		nil,
		targetResponse,
		start.Add(2200*time.Millisecond),
	); err != nil {
		t.Fatal(err)
	}

	sourceKey := RateLimitWorkKey{
		Endpoint:     sourceMetadata.Endpoint,
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Dimension:    RateLimitWorkRequests,
		Prefix:       sourceMetadata.Prefix,
	}
	targetBandwidthKey := RateLimitWorkKey{
		Endpoint:     targetMetadata.Endpoint,
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Dimension:    RateLimitWorkBandwidth,
	}
	source, err := accounting.RateLimitWorkRatesAt(start, start.Add(time.Second), start.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if got := source.Rates[sourceKey]; got.OfferedUnitsPerSecond != 1 || got.GoodputUnitsPerSecond != 1 {
		t.Fatalf("source request rate: got %+v, want one offered and successful request", got)
	}
	if _, exists := source.Rates[targetBandwidthKey]; exists {
		t.Fatal("target write work was mixed into the source request interval")
	}

	target, err := accounting.RateLimitWorkRatesAt(start.Add(2*time.Second), start.Add(3*time.Second), start.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if got := target.Rates[targetBandwidthKey]; got.OfferedUnitsPerSecond != 8*1024*1024 || got.GoodputUnitsPerSecond != 8*1024*1024 {
		t.Fatalf("target bandwidth rate: got %+v", got)
	}
	if _, exists := target.Rates[sourceKey]; exists {
		t.Fatal("source request work was mixed into the target bandwidth interval")
	}
	for key := range accounting.WorkSnapshot() {
		if key.Endpoint == sourceMetadata.Endpoint && key.Dimension != RateLimitWorkRequests {
			t.Fatalf("source GET contributed non-request work: %+v", key)
		}
	}
}

func TestRateLimitWorkRatesCommitAndListingCountOpsOnly(t *testing.T) {
	accounting := NewRateLimitAccounting()
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	attempts := []struct {
		metadata       RateLimitAttemptMetadata
		classification RateLimitClassificationContext
	}{
		{
			metadata: RateLimitAttemptMetadata{
				Endpoint:     "target.blob.core.windows.net",
				Side:         RateLimitTarget,
				TrafficClass: RateLimitCopy,
				Path:         RateLimitClientSideCopy,
				Operation:    "CommitBlockList",
				Ops:          1,
			},
			classification: RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob},
		},
		{
			metadata: RateLimitAttemptMetadata{
				Endpoint:     "source.blob.core.windows.net",
				Side:         RateLimitSource,
				TrafficClass: RateLimitEnumeration,
				Path:         RateLimitDirectListing,
				Operation:    "ListBlobs",
				Ops:          1,
			},
			classification: RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderAzureBlob},
		},
	}
	for i, attempt := range attempts {
		response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}
		if err := observeRateLimitHTTPResponseAt(
			accounting,
			attempt.metadata,
			attempt.classification,
			nil,
			response,
			start.Add(time.Duration(i)*100*time.Millisecond),
		); err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := accounting.RateLimitWorkRatesAt(start, start.Add(time.Second), start.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range attempts {
		key := RateLimitWorkKey{
			Endpoint:     attempt.metadata.Endpoint,
			Side:         attempt.metadata.Side,
			TrafficClass: attempt.metadata.TrafficClass,
			Path:         attempt.metadata.Path,
			Dimension:    RateLimitWorkOps,
		}
		if got := snapshot.Rates[key]; got.OfferedUnitsPerSecond != 1 || got.GoodputUnitsPerSecond != 1 {
			t.Errorf("%s work: got %+v, want one offered and successful op", attempt.metadata.Operation, got)
		}
		bandwidthKey := key
		bandwidthKey.Dimension = RateLimitWorkBandwidth
		if _, exists := snapshot.Rates[bandwidthKey]; exists {
			t.Errorf("%s unexpectedly contributed bandwidth work", attempt.metadata.Operation)
		}
	}
}

func TestRateLimitWorkRatesServerSideCopyCountsTargetOnce(t *testing.T) {
	accounting := NewRateLimitAccounting()
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	metadata := RateLimitAttemptMetadata{
		Endpoint:       "target.blob.core.windows.net",
		Side:           RateLimitTarget,
		TrafficClass:   RateLimitCopy,
		Path:           RateLimitServerSideCopy,
		Operation:      "PutBlockFromURL",
		SourceEndpoint: "source.blob.core.windows.net",
		Bytes:          4096,
		Ops:            1,
	}
	response := &http.Response{StatusCode: http.StatusCreated, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}
	if err := observeRateLimitHTTPResponseAt(
		accounting,
		metadata,
		RateLimitClassificationContext{
			Side:           RateLimitTarget,
			Provider:       RateLimitProviderAzureBlob,
			SourceProvider: RateLimitProviderAzureBlob,
		},
		nil,
		response,
		start.Add(100*time.Millisecond),
	); err != nil {
		t.Fatal(err)
	}
	if got, want := len(accounting.WorkSnapshot()), 2; got != want {
		t.Fatalf("server-side copy work streams: got %d, want target bandwidth and ops only", got)
	}
	for key := range accounting.WorkSnapshot() {
		if key.Endpoint != metadata.Endpoint || key.Side != RateLimitTarget {
			t.Fatalf("server-side source proxy was double-counted as work: %+v", key)
		}
	}
}

func TestRateLimitWorkRatesTransportFailureAndRetention(t *testing.T) {
	accounting := NewRateLimitAccounting()
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	metadata := RateLimitAttemptMetadata{
		Endpoint:     "target.blob.core.windows.net",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Operation:    "StageBlock",
		Bytes:        1024,
		Ops:          1,
	}
	if err := observeRateLimitTransportFailureAt(
		accounting,
		metadata,
		RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob},
		nil,
		start.Add(500*time.Millisecond),
	); err != nil {
		t.Fatal(err)
	}
	bandwidthKey := RateLimitWorkKey{
		Endpoint:     metadata.Endpoint,
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Dimension:    RateLimitWorkBandwidth,
	}
	snapshot, err := accounting.RateLimitWorkRatesAt(start, start.Add(time.Second), start.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if got := snapshot.Rates[bandwidthKey]; got.OfferedUnitsPerSecond != 1024 || got.GoodputUnitsPerSecond != 0 {
		t.Fatalf("transport failure work: got %+v, want offered only", got)
	}

	accounting.AdvanceRateLimitEvidence(start.Add(33 * time.Second))
	empty, err := accounting.RateLimitWorkRatesAt(start.Add(32*time.Second), start.Add(33*time.Second), start.Add(33*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if !empty.Complete || len(empty.Rates) != 0 {
		t.Fatalf("known-empty interval was not reported as complete zero: %+v", empty)
	}
	expired, err := accounting.RateLimitWorkRatesAt(start, start.Add(time.Second), start.Add(33*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if expired.Complete {
		t.Fatal("overwritten work history was reported as complete")
	}
}

func TestRateLimitAccountingRejectsInvalidInputWithoutRecording(t *testing.T) {
	accounting := NewRateLimitAccounting()
	validStream := RateLimitStreamKey{
		Endpoint:     "account-a",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Dimension:    RateLimitBandwidth,
	}

	if err := accounting.RecordResponse(validStream, RateLimitOutcome(0)); err == nil {
		t.Fatal("invalid response outcome was accepted")
	}
	if err := accounting.RecordResponse(RateLimitStreamKey{}, RateLimitOutcomeSuccess); err == nil {
		t.Fatal("invalid response stream was accepted")
	}
	if err := accounting.RecordOfferedWork(RateLimitWorkKey{Dimension: RateLimitWorkOps}, -1); err == nil {
		t.Fatal("negative work units were accepted")
	}
	if err := accounting.RecordGoodput(RateLimitWorkKey{Dimension: RateLimitWorkPrefix}, 1); err == nil {
		t.Fatal("prefix work without a prefix was accepted")
	}
	if len(accounting.ResponseSnapshot()) != 0 || len(accounting.WorkSnapshot()) != 0 {
		t.Fatal("invalid inputs changed accounting state")
	}
}

func TestRateLimitAttemptMetadataValidation(t *testing.T) {
	valid := RateLimitAttemptMetadata{
		Endpoint:     "account-a",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitEnumeration,
		Path:         RateLimitDirectListing,
		Operation:    "ListBlobs",
		Ops:          1,
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid metadata rejected: %v", err)
	}

	invalid := valid
	invalid.Bytes = -1
	if err := invalid.Validate(); err == nil {
		t.Fatal("negative attempt cost was accepted")
	}
}

func TestRateLimitAccountingConcurrentUpdates(t *testing.T) {
	accounting := NewRateLimitAccounting()
	key := RateLimitStreamKey{
		Endpoint:     "account-a",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitServerSideCopy,
		Dimension:    RateLimitOps,
	}
	const workers = 8
	const updates = 100
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range updates {
				if err := accounting.RecordResponse(key, RateLimitOutcomeSuccess); err != nil {
					t.Errorf("RecordResponse: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	if got, want := accounting.ResponseSnapshot()[key].Successes, uint64(workers*updates); got != want {
		t.Fatalf("concurrent success count: got %d, want %d", got, want)
	}
}

func TestRateLimitEvidenceClosesAndQualifiesOnWorkerTick(t *testing.T) {
	accounting := NewRateLimitAccounting()
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	key := RateLimitStreamKey{
		Endpoint:     "s3.example.test/bucket",
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Dimension:    RateLimitOps,
	}

	for i := range 20 {
		outcome := RateLimitOutcomeSuccess
		if i < 3 {
			outcome = RateLimitOutcomeThrottle
		}
		if err := accounting.RecordResponseAt(key, outcome, start.Add(100*time.Millisecond)); err != nil {
			t.Fatal(err)
		}
	}

	snapshot := accounting.AdvanceRateLimitEvidence(start.Add(time.Second))
	if len(snapshot.ClosedPools) != 1 {
		t.Fatalf("closed pools: got %d, want 1", len(snapshot.ClosedPools))
	}
	window := snapshot.ClosedPools[0]
	if window.Stream != key ||
		!window.StartedAt.Equal(start) ||
		!window.ClosedAt.Equal(start.Add(time.Second)) ||
		window.EligibleResponses != 20 ||
		window.Throttles != 3 ||
		!window.Sufficient ||
		!window.Qualified ||
		window.Quiet {
		t.Fatalf("unexpected evidence window or unaligned interval: %+v", window)
	}
}

func TestRateLimitEvidenceUnknownAndPendingCannotEstablishQuiet(t *testing.T) {
	accounting := NewRateLimitAccounting()
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	metadata := RateLimitAttemptMetadata{
		Endpoint:     "s3.example.test/bucket",
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Operation:    "GetObject",
		Ops:          1,
	}
	classification := RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderS3}
	if err := accounting.RecordAttemptStarted(metadata, classification, start); err != nil {
		t.Fatal(err)
	}
	key := RateLimitStreamKey{
		Endpoint:     metadata.Endpoint,
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Dimension:    RateLimitOps,
	}
	if err := accounting.RecordResponseAt(key, RateLimitOutcomeUnknown, start.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	snapshot := accounting.AdvanceRateLimitEvidence(start.Add(5 * time.Second))
	var window *RateLimitEvidenceWindow
	for i := range snapshot.ClosedPools {
		if snapshot.ClosedPools[i].Stream == key {
			window = &snapshot.ClosedPools[i]
			break
		}
	}
	if window == nil {
		t.Fatalf("missing closed evidence window for %+v", key)
	}
	if window.EligibleResponses != 0 ||
		window.Unknown != 1 ||
		window.InFlightAtClose != 1 ||
		window.Sufficient ||
		window.Qualified ||
		window.Quiet {
		t.Fatalf("unknown/pending window incorrectly supplied evidence: %+v", window)
	}

	if err := accounting.RecordAttemptFinished(metadata, classification, start.Add(6*time.Second)); err != nil {
		t.Fatal(err)
	}
}

func TestRateLimitEvidenceStrictRatioAndStreamIsolation(t *testing.T) {
	accounting := NewRateLimitAccounting()
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	copyKey := RateLimitStreamKey{
		Endpoint:     "account-a",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Dimension:    RateLimitOps,
	}
	listingKey := copyKey
	listingKey.TrafficClass = RateLimitEnumeration
	listingKey.Path = RateLimitDirectListing

	for i := range 300 {
		outcome := RateLimitOutcomeSuccess
		if i < 3 {
			outcome = RateLimitOutcomeThrottle
		}
		if err := accounting.RecordResponseAt(copyKey, outcome, start); err != nil {
			t.Fatal(err)
		}
	}
	for range 20 {
		if err := accounting.RecordResponseAt(listingKey, RateLimitOutcomeSuccess, start); err != nil {
			t.Fatal(err)
		}
	}

	snapshot := accounting.AdvanceRateLimitEvidence(start.Add(time.Second))
	if len(snapshot.ClosedPools) != 2 {
		t.Fatalf("closed pools: got %d, want separate copy and listing windows", len(snapshot.ClosedPools))
	}
	for _, window := range snapshot.ClosedPools {
		switch window.Stream.TrafficClass {
		case RateLimitCopy:
			if window.Throttles != 3 || window.Qualified || !window.Quiet {
				t.Fatalf("exact 1%% ratio must not qualify: %+v", window)
			}
		case RateLimitEnumeration:
			if window.EligibleResponses != 20 || window.Throttles != 0 || !window.Quiet {
				t.Fatalf("unexpected enumeration window: %+v", window)
			}
		default:
			t.Fatalf("unexpected traffic class: %+v", window.Stream)
		}
	}
}

func TestRateLimitEvidenceSourceStreamsOnlyForServerSideCopy(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	classification := RateLimitClassificationContext{
		Side:           RateLimitTarget,
		Provider:       RateLimitProviderAzureBlob,
		SourceProvider: RateLimitProviderAzureBlob,
	}
	for _, path := range []RateLimitPath{RateLimitClientSideCopy, RateLimitServerSideCopy} {
		accounting := NewRateLimitAccounting()
		metadata := RateLimitAttemptMetadata{
			Endpoint:       "dstacct.blob.core.windows.net",
			Side:           RateLimitTarget,
			TrafficClass:   RateLimitCopy,
			Path:           path,
			Operation:      "CommitBlockList",
			SourceEndpoint: "srcacct.blob.core.windows.net",
			Ops:            1,
		}
		if err := accounting.RecordAttemptStarted(metadata, classification, start); err != nil {
			t.Fatal(err)
		}
		sourceStreams := 0
		for _, window := range accounting.AdvanceRateLimitEvidence(start).OpenPools {
			if window.Stream.Side == RateLimitSource {
				sourceStreams++
			}
		}
		wantSource := 0
		if path == RateLimitServerSideCopy {
			wantSource = 5
		}
		if sourceStreams != wantSource {
			t.Errorf("%s: source in-flight streams got %d, want %d", path, sourceStreams, wantSource)
		}
	}
}

func TestRateLimitResponseBodyRestorationUsesOriginalReader(t *testing.T) {
	body := bytes.NewBufferString("payload")
	response := &http.Response{StatusCode: http.StatusInternalServerError, Header: make(http.Header), Body: io.NopCloser(body)}
	if _, err := ParseRateLimitHTTPResponse(response); err != nil {
		t.Fatalf("ParseRateLimitHTTPResponse returned error: %v", err)
	}
	got, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read restored body: %v", err)
	}
	if string(got) != "payload" {
		t.Fatalf("restored body: got %q", got)
	}
}

type adaptiveTestStream struct {
	stream   RateLimitStreamKey
	provider RateLimitProvider
	work     RateLimitWorkKey
}

func newAdaptiveTestStream(dimension RateLimitDimension) adaptiveTestStream {
	stream := RateLimitStreamKey{
		Endpoint:     "target.blob.core.windows.net",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Dimension:    dimension,
	}
	return adaptiveTestStream{
		stream:   stream,
		provider: RateLimitProviderAzureBlob,
		work: RateLimitWorkKey{
			Endpoint:     stream.Endpoint,
			Side:         stream.Side,
			TrafficClass: stream.TrafficClass,
			Path:         stream.Path,
			Dimension:    RateLimitWorkBandwidth,
		},
	}
}

// newAdaptiveTestAccounting uses scripted random draws (0 once exhausted) and a
// fixed admission clock so controller decisions are deterministic.
func newAdaptiveTestAccounting(mode RateLimitAdaptiveMode, draws ...float64) *RateLimitAccounting {
	accounting := NewRateLimitAccounting()
	accounting.adaptive = newRateLimitAdaptive(mode, func() float64 {
		if len(draws) == 0 {
			return 0
		}
		draw := draws[0]
		draws = draws[1:]
		return draw
	})
	accounting.adaptive.logf = func(string) {}
	accounting.adaptive.clock = func() time.Time { return time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC) }
	return accounting
}

// recordAdaptiveTestResponses records total responses at at; the first
// throttles are throttles and each response offers units of work.
func recordAdaptiveTestResponses(t *testing.T, accounting *RateLimitAccounting, s adaptiveTestStream, units uint64, total, throttles int, at time.Time) {
	t.Helper()
	ref := rateLimitEvidenceKey{stream: s.stream, shard: rateLimitEvidenceShardIndex(s.stream), provider: s.provider}
	for i := 0; i < total; i++ {
		outcome, goodput := RateLimitOutcomeSuccess, units
		if i < throttles {
			outcome, goodput = RateLimitOutcomeThrottle, 0
		}
		var work []rateLimitWorkDelta
		if units > 0 {
			work = []rateLimitWorkDelta{{key: s.work, offered: units, goodput: goodput}}
		}
		sample := rateLimitResponseSample{key: s.stream, evidenceKey: ref, outcome: outcome}
		if err := accounting.recordResponseSamples([]rateLimitResponseSample{sample}, at, work); err != nil {
			t.Fatal(err)
		}
	}
}

func adaptiveTestTick(accounting *RateLimitAccounting, now time.Time) {
	accounting.AdvanceRateLimitEvidence(now)
	accounting.adaptive.tick(accounting, now)
}

func assertRateLimitRate(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1 {
		t.Fatalf("%s: got %.1f, want %.1f", name, got, want)
	}
}

func TestParseRateLimitAdaptiveMode(t *testing.T) {
	for _, test := range []struct {
		value   string
		want    RateLimitAdaptiveMode
		wantErr bool
	}{
		{"", RateLimitAdaptiveOff, false},
		{"off", RateLimitAdaptiveOff, false},
		{" Shadow ", RateLimitAdaptiveShadow, false},
		{"ENFORCE", RateLimitAdaptiveEnforce, false},
		{"on", RateLimitAdaptiveOff, true},
	} {
		got, err := ParseRateLimitAdaptiveMode(test.value)
		if got != test.want || (err != nil) != test.wantErr {
			t.Errorf("ParseRateLimitAdaptiveMode(%q) = %q, %v", test.value, got, err)
		}
	}
	if NewRateLimitAccounting().RateLimitAdaptiveSnapshot().Mode != RateLimitAdaptiveOff {
		t.Fatal("default accounting must keep adaptive control off")
	}
}

func TestRateLimitAdaptiveTripRequiresSufficientPoolAndSeverity(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	s := newAdaptiveTestStream(RateLimitBandwidth)

	t.Run("19 responses with 3 throttles are insufficient", func(t *testing.T) {
		accounting := newAdaptiveTestAccounting(RateLimitAdaptiveShadow)
		recordAdaptiveTestResponses(t, accounting, s, 10e6, 19, 3, start.Add(100*time.Millisecond))
		for second := 1; second <= 6; second++ {
			adaptiveTestTick(accounting, start.Add(time.Duration(second)*time.Second))
		}
		if accounting.adaptive.bandwidth.capped {
			t.Fatal("an insufficient pool must not trip the controller")
		}
	})

	t.Run("20 responses with 3 throttles over 3 seconds trip severely", func(t *testing.T) {
		accounting := newAdaptiveTestAccounting(RateLimitAdaptiveShadow)
		for second, batch := range []int{7, 7, 6} {
			at := start.Add(time.Duration(second)*time.Second + 100*time.Millisecond)
			recordAdaptiveTestResponses(t, accounting, s, 10e6, batch, 1, at)
			adaptiveTestTick(accounting, start.Add(time.Duration(second+1)*time.Second))
		}
		c := accounting.adaptive.bandwidth
		if !c.capped || c.trips != 1 {
			t.Fatalf("expected one trip, got capped=%v trips=%d", c.capped, c.trips)
		}
		goodput := 17 * 10e6 / 3
		assertRateLimitRate(t, "severe seed", c.rate, 0.95*goodput)
		assertRateLimitRate(t, "wmax", c.wmax, goodput)
	})

	t.Run("one second above 50 percent trips and zero goodput uses the floor", func(t *testing.T) {
		accounting := newAdaptiveTestAccounting(RateLimitAdaptiveShadow)
		recordAdaptiveTestResponses(t, accounting, s, 10e6, 20, 20, start.Add(100*time.Millisecond))
		adaptiveTestTick(accounting, start.Add(time.Second))
		c := accounting.adaptive.bandwidth
		if !c.capped {
			t.Fatal("a >50% pool must fast-trip")
		}
		assertRateLimitRate(t, "floor seed", c.rate, rateLimitAdaptiveBandwidthFloor)
		assertRateLimitRate(t, "floor wmax", c.wmax, rateLimitAdaptiveBandwidthFloor)
	})

	t.Run("sustained mild throttling trips after 24 covered seconds", func(t *testing.T) {
		accounting := newAdaptiveTestAccounting(RateLimitAdaptiveShadow)
		for second := 0; second < 24; second++ {
			if accounting.adaptive.bandwidth.capped {
				t.Fatalf("tripped after only %d covered seconds", second)
			}
			recordAdaptiveTestResponses(t, accounting, s, 1e6, 100, 3, start.Add(time.Duration(second)*time.Second+100*time.Millisecond))
			adaptiveTestTick(accounting, start.Add(time.Duration(second+1)*time.Second))
		}
		c := accounting.adaptive.bandwidth
		if !c.capped {
			t.Fatal("24 covered seconds must trip the sustained gate")
		}
		assertRateLimitRate(t, "non-severe seed", c.rate, 100e6*0.9)
	})

	t.Run("incomplete work history defers the trip", func(t *testing.T) {
		accounting := newAdaptiveTestAccounting(RateLimitAdaptiveShadow)
		// Evidence without work leaves the pool's first second outside history.
		for i := 0; i < 20; i++ {
			if err := accounting.RecordResponseAt(s.stream, RateLimitOutcomeThrottle, start.Add(100*time.Millisecond)); err != nil {
				t.Fatal(err)
			}
		}
		accounting.workHistory = newRateLimitWorkHistory()
		adaptiveTestTick(accounting, start.Add(time.Second))
		c := accounting.adaptive.bandwidth
		if c.capped || c.deferrals != 1 {
			t.Fatalf("expected a deferred trip, got capped=%v deferrals=%d", c.capped, c.deferrals)
		}
	})
}

func TestRateLimitAdaptiveDecreaseIsProbabilisticGuardedAndDebounced(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	bandwidth := newAdaptiveTestStream(RateLimitBandwidth)
	egress := newAdaptiveTestStream(RateLimitEgress)
	// Draws: trip jitter, then a 2% cut (0.3 < 0.4), then a 2% no-cut (0.7).
	accounting := newAdaptiveTestAccounting(RateLimitAdaptiveEnforce, 0, 0.3, 0.7)
	c := accounting.adaptive.bandwidth

	recordAdaptiveTestResponses(t, accounting, bandwidth, 50e6, 20, 11, start.Add(100*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(time.Second))
	assertRateLimitRate(t, "trip rate", c.rate, 0.95*9*50e6)
	assertRateLimitRate(t, "enforced bucket", c.bucket.rate(), c.rate)

	recordAdaptiveTestResponses(t, accounting, bandwidth, 2e6, 200, 4, start.Add(time.Second+100*time.Millisecond))
	recordAdaptiveTestResponses(t, accounting, egress, 0, 10, 0, start.Add(time.Second+200*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(2*time.Second))
	if c.decreases != 1 || c.quietNeeded != 10 {
		t.Fatalf("expected a selected 2%% cut, got decreases=%d quietNeeded=%d", c.decreases, c.quietNeeded)
	}
	assertRateLimitRate(t, "mild cut", c.rate, 400e6*0.9)
	assertRateLimitRate(t, "wmax is goodput", c.wmax, 196*2e6)

	// The egress pool started before the cut, so it is the same congestion event.
	recordAdaptiveTestResponses(t, accounting, egress, 0, 10, 3, start.Add(2*time.Second+100*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(3*time.Second))
	if c.decreases != 1 || c.debounced != 1 || c.quiet != 0 {
		t.Fatalf("expected debounce, got decreases=%d debounced=%d quiet=%d", c.decreases, c.debounced, c.quiet)
	}

	recordAdaptiveTestResponses(t, accounting, bandwidth, 2e6, 200, 4, start.Add(3*time.Second+100*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(4*time.Second))
	if c.decreases != 1 || !strings.HasPrefix(c.lastDecision, "no-cut") {
		t.Fatalf("expected an unselected 2%% cut, got decreases=%d decision=%q", c.decreases, c.lastDecision)
	}
	assertRateLimitRate(t, "unchanged rate", c.rate, 400e6*0.9)

	// A severe pool whose goodput exceeds the current rate must not raise it.
	recordAdaptiveTestResponses(t, accounting, bandwidth, 100e6, 20, 3, start.Add(4*time.Second+100*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(5*time.Second))
	if c.decreases != 2 {
		t.Fatalf("expected a severe cut, got decreases=%d", c.decreases)
	}
	assertRateLimitRate(t, "no increase on decrease", c.rate, 400e6*0.9)
}

func TestRateLimitAdaptiveRecoveryProbeAndAntiWindup(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	s := newAdaptiveTestStream(RateLimitBandwidth)
	accounting := newAdaptiveTestAccounting(RateLimitAdaptiveEnforce)
	c := accounting.adaptive.bandwidth
	feed := func(second int, units uint64) {
		recordAdaptiveTestResponses(t, accounting, s, units, 20, 0, start.Add(time.Duration(second)*time.Second+100*time.Millisecond))
		adaptiveTestTick(accounting, start.Add(time.Duration(second+1)*time.Second))
	}
	for second := 0; second < 5; second++ {
		feed(second, 30e6)
	}
	c.capped, c.rate, c.wmax, c.uncapQuiet = true, 570e6, 600e6, 1000
	c.quietFrom = start.Add(5 * time.Second)

	// Additive recovery: max(5 MB/s, 40 MB/s × (1 − rate/wmax)) per tick.
	for i, want := range []float64{575e6, 580e6, 585e6, 590e6, 595e6, 600e6} {
		feed(5+i, 30e6)
		assertRateLimitRate(t, "additive recovery", c.rate, want)
	}
	// At wmax with quiet ≥ quietNeeded, probe ×1.1 up to 1.25 × offered.
	for i, want := range []float64{660e6, 726e6, 750e6} {
		feed(11+i, 30e6)
		assertRateLimitRate(t, "probe", c.rate, want)
	}
	if c.probes != 3 || c.quiet != 9 {
		t.Fatalf("expected 3 probes after 9 quiet seconds, got probes=%d quiet=%d", c.probes, c.quiet)
	}
	assertRateLimitRate(t, "enforced bucket", c.bucket.rate(), 750e6)

	// Anti-windup follows offered load down when the worker supplies less work.
	for second := 14; second < 19; second++ {
		feed(second, 1e6)
	}
	assertRateLimitRate(t, "anti-windup", c.rate, 1.25*20e6)
}

func TestRateLimitAdaptivePendingPoolsDelayUncap(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	s := newAdaptiveTestStream(RateLimitBandwidth)
	accounting := newAdaptiveTestAccounting(RateLimitAdaptiveEnforce)
	c := accounting.adaptive.bandwidth
	c.capped, c.rate, c.wmax, c.uncapQuiet, c.quiet = true, 50e6, 50e6, 10, 9
	c.bucket.setRate(c.rate, start)
	c.quietFrom = start

	ref := []rateLimitEvidenceKey{{stream: s.stream, shard: rateLimitEvidenceShardIndex(s.stream), provider: s.provider}}
	accounting.evidence.recordAttemptStarted(ref, start.Add(50*time.Millisecond))
	recordAdaptiveTestResponses(t, accounting, s, 1e6, 20, 0, start.Add(100*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(time.Second))
	if !c.capped || c.quiet != 9 {
		t.Fatalf("a pool closed with work in flight is pending, got capped=%v quiet=%d", c.capped, c.quiet)
	}

	accounting.evidence.recordAttemptFinished(ref, start.Add(1100*time.Millisecond))
	recordAdaptiveTestResponses(t, accounting, s, 1e6, 20, 0, start.Add(1200*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(2*time.Second))
	if c.capped || c.rate != 0 || c.uncaps != 1 || c.bucket.rate() != 0 {
		t.Fatalf("expected uncap after verified quiet, got capped=%v rate=%v uncaps=%d bucket=%v", c.capped, c.rate, c.uncaps, c.bucket.rate())
	}
}

func TestRateLimitAdaptiveRoutesEvidenceByProviderAndDimension(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	accounting := newAdaptiveTestAccounting(RateLimitAdaptiveShadow)
	s3Metadata := RateLimitAttemptMetadata{
		Endpoint:     "s3.example.test/bucket",
		Side:         RateLimitSource,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Operation:    "GetObject",
	}
	s3Classification := RateLimitClassificationContext{Side: RateLimitSource, Provider: RateLimitProviderS3}
	response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}
	if err := observeRateLimitHTTPResponseAt(accounting, s3Metadata, s3Classification, nil, response, start); err != nil {
		t.Fatal(err)
	}
	open := accounting.AdvanceRateLimitEvidence(start).OpenPools
	if len(open) == 0 || open[0].Provider != RateLimitProviderS3 {
		t.Fatalf("evidence windows must carry the provider, got %+v", open)
	}

	r := accounting.adaptive
	route := func(provider RateLimitProvider, key RateLimitStreamKey) string {
		if controller := r.route(RateLimitEvidenceWindow{Stream: key, Provider: provider}); controller != nil {
			return controller.name
		}
		return ""
	}
	target := newAdaptiveTestStream(RateLimitBandwidth).stream
	withDimension := func(key RateLimitStreamKey, dimension RateLimitDimension) RateLimitStreamKey {
		key.Dimension = dimension
		return key
	}
	withPrefix := func(key RateLimitStreamKey, prefix string) RateLimitStreamKey {
		key.Prefix = prefix
		return key
	}
	listing := RateLimitStreamKey{Endpoint: target.Endpoint, Side: RateLimitSource, TrafficClass: RateLimitEnumeration, Path: RateLimitDirectListing}
	download := withDimension(target, RateLimitBandwidth)
	download.Side = RateLimitSource
	proxy := download
	proxy.Path = RateLimitServerSideCopy
	s3Stream := RateLimitStreamKey{Endpoint: s3Metadata.Endpoint, Side: RateLimitSource, TrafficClass: RateLimitCopy, Path: RateLimitClientSideCopy, Dimension: RateLimitOps}
	for _, test := range []struct {
		name     string
		provider RateLimitProvider
		key      RateLimitStreamKey
		want     string
	}{
		{"target bandwidth", RateLimitProviderAzureBlob, target, "bandwidth"},
		{"target egress", RateLimitProviderAzureBlob, withDimension(target, RateLimitEgress), "bandwidth"},
		{"target copy ops share the ops controller", RateLimitProviderAzureBlob, withDimension(target, RateLimitOps), "ops"},
		{"empty provider is Blob", "", withDimension(target, RateLimitBandwidth), "bandwidth"},
		{"listing ops share the ops controller", RateLimitProviderAzureBlob, withDimension(listing, RateLimitOps), "ops"},
		{"listing never drives bandwidth", RateLimitProviderAzureBlob, withDimension(listing, RateLimitBandwidth), ""},
		{"server-side source proxy", RateLimitProviderAzureBlob, proxy, "bandwidth"},
		{"client-side download is not admitted", RateLimitProviderAzureBlob, download, ""},
		{"partition is hot-prefix only", RateLimitProviderAzureBlob, withDimension(target, RateLimitPartition), ""},
		{"overflow partition prefix is not controlled", RateLimitProviderAzureBlob, withPrefix(withDimension(target, RateLimitPartition), rateLimitOverflowPartitionPrefix), ""},
		{"listing partition is not controlled", RateLimitProviderAzureBlob, withPrefix(withDimension(listing, RateLimitPartition), "c/d/"), ""},
		{"timeout is diagnostic", RateLimitProviderAzureBlob, withDimension(target, RateLimitTimeout), ""},
		{"Azure Files keeps its controller", RateLimitProviderAzureFiles, withDimension(target, RateLimitOps), ""},
		{"S3 source requests", RateLimitProviderS3, s3Stream, "s3:" + s3Stream.Endpoint},
	} {
		if got := route(test.provider, test.key); got != test.want {
			t.Errorf("%s: routed to %q, want %q", test.name, got, test.want)
		}
	}
}

func TestRateLimitAdaptiveOpsControllerCountsCopyAndEnumeration(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	copyOps := newAdaptiveTestStream(RateLimitOps)
	copyOps.work.Dimension = RateLimitWorkOps
	listing := copyOps
	listing.stream.Side = RateLimitSource
	listing.stream.TrafficClass = RateLimitEnumeration
	listing.stream.Path = RateLimitDirectListing
	listing.work = RateLimitWorkKey{Endpoint: listing.stream.Endpoint, Side: RateLimitSource,
		TrafficClass: RateLimitEnumeration, Path: RateLimitDirectListing, Dimension: RateLimitWorkOps}

	accounting := newAdaptiveTestAccounting(RateLimitAdaptiveEnforce)
	r := accounting.adaptive
	if r.bucketFor(copyOps.work) != &r.ops.bucket || r.bucketFor(listing.work) != &r.ops.bucket {
		t.Fatal("copy and listing ops must be admitted through the shared ops bucket")
	}
	// Copy ops throttle (11/20) while listing succeeds (40/40) in the same second.
	recordAdaptiveTestResponses(t, accounting, copyOps, 1, 20, 11, start.Add(100*time.Millisecond))
	recordAdaptiveTestResponses(t, accounting, listing, 1, 40, 0, start.Add(100*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(time.Second))
	if !r.ops.capped || r.ops.trips != 1 {
		t.Fatalf("copy-ops throttling must trip the shared ops controller, got capped=%v trips=%d", r.ops.capped, r.ops.trips)
	}
	// Severe seed uses goodput summed over copy (9) and listing (40) ops.
	assertRateLimitRate(t, "shared ops seed", r.ops.rate, 0.95*49)
	assertRateLimitRate(t, "ops admission rate", r.ops.bucket.rate(), r.ops.rate)
	if r.bandwidth.capped {
		t.Fatal("ops throttling must not cap bandwidth")
	}
}

func TestRateLimitBlobPartitionPrefix(t *testing.T) {
	for _, test := range []struct{ url, want string }{
		{"https://acct.blob.core.windows.net/c/dir/sub/b.txt?sig=secret", "c/dir/"},
		{"https://acct.blob.core.windows.net/c/b.txt", "c/"},
		{"http://127.0.0.1:10000/devstoreaccount1/c/d/b", "c/d/"},
		{"https://acct.blob.core.windows.net/", ""},
		{"://bad", ""},
	} {
		if got := RateLimitBlobPartitionPrefix(test.url); got != test.want {
			t.Errorf("%s: got %q, want %q", test.url, got, test.want)
		}
	}
}

func TestRateLimitPartitionPrefixSlotsAreBoundedAndFreedWhenIdle(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	accounting := NewRateLimitAccounting()
	const endpoint = "target.blob.core.windows.net"
	bound := func(prefix string, at time.Time) string {
		got, _ := accounting.boundPartitionPrefix(endpoint, RateLimitTarget, prefix, at)
		return got
	}
	for i := 0; i < rateLimitMaxPartitionPrefixes; i++ {
		prefix := fmt.Sprintf("c/a%d/", i)
		if got := bound(prefix, start); got != prefix {
			t.Fatalf("prefix %d: got %q", i, got)
		}
	}
	if got := bound("c/a330/", start); got != rateLimitOverflowPartitionPrefix {
		t.Fatalf("prefix beyond the cap: got %q, want overflow", got)
	}
	if got := bound("", start); got != "" {
		t.Fatalf("an empty prefix stays empty, got %q", got)
	}
	// c/a0/ stays busy; every other folder goes idle.
	if got := bound("c/a0/", start.Add(30*time.Second)); got != "c/a0/" {
		t.Fatalf("a tracked prefix keeps its slot while every slot is used, got %q", got)
	}
	accounting.releaseIdlePartitionPrefixes(start.Add(rateLimitPartitionPrefixIdle - time.Second))
	if got := accounting.partitionPrefixCount.Load(); got != rateLimitMaxPartitionPrefixes {
		t.Fatalf("slots must not be freed before the idle period, got %d", got)
	}
	accounting.releaseIdlePartitionPrefixes(start.Add(rateLimitPartitionPrefixIdle))
	if got := accounting.partitionPrefixCount.Load(); got != 1 {
		t.Fatalf("only the busy prefix keeps its slot, got %d", got)
	}
	if got := bound("c/a330/", start.Add(rateLimitPartitionPrefixIdle)); got != "c/a330/" {
		t.Fatalf("a later folder takes a freed slot, got %q", got)
	}
	if got := bound("c/a1/", start.Add(rateLimitPartitionPrefixIdle)); got != "c/a1/" {
		t.Fatalf("a returning folder is tracked again under its own name, got %q", got)
	}
}

func TestRateLimitAttemptsKeepTheirPartitionPrefixSlot(t *testing.T) {
	accounting := NewRateLimitAccounting()
	ctx := WithRateLimitAccounting(context.Background(), accounting)
	ctx, err := WithRateLimitAttempt(ctx, RateLimitAttemptMetadata{
		Endpoint:        "target.blob.core.windows.net",
		Side:            RateLimitTarget,
		TrafficClass:    RateLimitCopy,
		Path:            RateLimitClientSideCopy,
		Operation:       "StageBlock",
		PartitionPrefix: "c/a110/",
		Bytes:           1,
		Ops:             1,
	}, RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob})
	if err != nil {
		t.Fatal(err)
	}
	key := rateLimitPrefixKey{endpoint: "target.blob.core.windows.net", side: RateLimitTarget, prefix: "c/a110/"}
	retryAt := time.Now().Add(50 * time.Second)
	if err := RecordRateLimitAttemptStarted(ctx, retryAt); err != nil {
		t.Fatal(err)
	}
	accounting.releaseIdlePartitionPrefixes(retryAt.Add(rateLimitPartitionPrefixIdle - time.Second))
	if !accounting.partitionPrefixTracked(key) {
		t.Fatal("an attempt start (including a retry) must keep its prefix slot")
	}
	accounting.releaseIdlePartitionPrefixes(retryAt.Add(rateLimitPartitionPrefixIdle))
	if accounting.partitionPrefixTracked(key) {
		t.Fatal("the slot must be freed once the prefix is idle")
	}
}

func TestRateLimitPartitionPrefixKeysOnlyPartitionStreamAndPrefixWork(t *testing.T) {
	accounting := NewRateLimitAccounting()
	metadata := RateLimitAttemptMetadata{
		Endpoint:              "target.blob.core.windows.net",
		Side:                  RateLimitTarget,
		TrafficClass:          RateLimitCopy,
		Path:                  RateLimitServerSideCopy,
		Operation:             "PutBlobFromURL",
		SourceEndpoint:        "source.blob.core.windows.net",
		PartitionPrefix:       "c/d/",
		SourcePartitionPrefix: "s/e/",
		Bytes:                 1024,
		Ops:                   1,
	}
	classification := RateLimitClassificationContext{
		Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob, SourceProvider: RateLimitProviderAzureBlob,
	}
	response := &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(`<Error><Code>ServerBusy</Code><Message>The server is busy.</Message></Error>`)),
	}
	if err := ObserveRateLimitHTTPResponse(accounting, metadata, classification, response); err != nil {
		t.Fatal(err)
	}
	snapshot := accounting.ResponseSnapshot()
	target := RateLimitStreamKey{Endpoint: metadata.Endpoint, Side: RateLimitTarget, TrafficClass: RateLimitCopy,
		Path: RateLimitServerSideCopy, Dimension: RateLimitPartition, Prefix: "c/d/"}
	if got := snapshot[target]; got != (RateLimitResponseCounts{Responses: 1, Throttles: 1}) {
		t.Fatalf("target partition stream: got %+v", got)
	}
	source := target
	source.Endpoint, source.Side, source.Prefix = metadata.SourceEndpoint, RateLimitSource, "s/e/"
	if got := snapshot[source]; got != (RateLimitResponseCounts{Responses: 1}) {
		t.Fatalf("source-proxy partition stream: got %+v", got)
	}
	bandwidth := target
	bandwidth.Dimension, bandwidth.Prefix = RateLimitBandwidth, ""
	if got := snapshot[bandwidth]; got != (RateLimitResponseCounts{Responses: 1}) {
		t.Fatalf("bandwidth stream must stay unprefixed, got %+v", got)
	}

	deltas, count := rateLimitAttemptWork(metadata, classification, RateLimitOutcomeSuccess)
	var prefixWork []RateLimitWorkKey
	for _, delta := range deltas[:count] {
		if delta.key.Dimension == RateLimitWorkPrefix {
			if delta.offered != 1 || delta.goodput != 1 {
				t.Fatalf("prefix work must offer one request, got %+v", delta)
			}
			prefixWork = append(prefixWork, delta.key)
		} else if delta.key.Prefix != "" {
			t.Fatalf("account-level work must stay unprefixed, got %+v", delta.key)
		}
	}
	if len(prefixWork) != 2 || prefixWork[0].Side != RateLimitTarget || prefixWork[0].Prefix != "c/d/" ||
		prefixWork[1].Side != RateLimitSource || prefixWork[1].Endpoint != metadata.SourceEndpoint || prefixWork[1].Prefix != "s/e/" {
		t.Fatalf("expected target and source prefix work, got %+v", prefixWork)
	}

	metadata.PartitionPrefix, metadata.SourcePartitionPrefix = rateLimitOverflowPartitionPrefix, ""
	if _, count := rateLimitAttemptWork(metadata, classification, RateLimitOutcomeSuccess); count != 2 {
		t.Fatalf("overflow and empty prefixes must add no prefix work, got %d deltas", count)
	}
}

func newAdaptivePrefixTestStream(prefix string) adaptiveTestStream {
	s := newAdaptiveTestStream(RateLimitPartition)
	s.stream.Prefix = prefix
	s.work.Dimension = RateLimitWorkPrefix
	s.work.Prefix = prefix
	return s
}

// trackAdaptivePrefix gives the test prefix a slot last used at, as an
// annotated attempt would.
func trackAdaptivePrefix(accounting *RateLimitAccounting, s adaptiveTestStream, at time.Time) {
	accounting.boundPartitionPrefix(s.stream.Endpoint, s.stream.Side, s.stream.Prefix, at)
}

func TestRateLimitAdaptivePrefixControllerPacesOnlyHotPrefix(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	hot, cold := newAdaptivePrefixTestStream("c/hot/"), newAdaptivePrefixTestStream("c/cold/")
	accounting := newAdaptiveTestAccounting(RateLimitAdaptiveEnforce)
	trackAdaptivePrefix(accounting, hot, start)
	trackAdaptivePrefix(accounting, cold, start)
	r := accounting.adaptive
	if r.bucketFor(hot.work) != nil {
		t.Fatal("no prefix is paced before it throttles")
	}

	recordAdaptiveTestResponses(t, accounting, hot, 1, 40, 21, start.Add(100*time.Millisecond))
	recordAdaptiveTestResponses(t, accounting, cold, 1, 40, 0, start.Add(100*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(time.Second))

	if len(r.prefixes) != 1 {
		t.Fatalf("only the hot prefix gets a controller, got %d", len(r.prefixes))
	}
	c := r.prefixes[rateLimitPrefixKey{endpoint: hot.stream.Endpoint, side: RateLimitTarget, prefix: "c/hot/"}]
	if c == nil || !c.capped || c.trips != 1 {
		t.Fatalf("expected the hot prefix controller to trip, got %+v", c)
	}
	assertRateLimitRate(t, "hot prefix seed", c.rate, 0.95*19)
	if r.bucketFor(hot.work) != &c.bucket || c.bucket.rate() != c.rate {
		t.Fatal("hot prefix work must be admitted through its own bucket at the controller rate")
	}
	if r.bucketFor(cold.work) != nil {
		t.Fatal("a cold prefix must not be paced")
	}
	if r.bandwidth.capped || r.ops.capped {
		t.Fatal("partition throttling must not cap account-level controllers")
	}
	if snapshot := accounting.RateLimitAdaptiveSnapshot(); snapshot.Controllers[len(snapshot.Controllers)-1].Name !=
		"prefix:"+string(RateLimitTarget)+":"+hot.stream.Endpoint+"/c/hot/" {
		t.Fatalf("snapshot must list the prefix controller, got %+v", snapshot.Controllers)
	}

	// Verified quiet uncaps the controller; once its trip coverage ages out
	// it is pruned and the prefix is no longer paced.
	c.uncapQuiet = 1
	quietAt := start.Add(rateLimitAdaptiveTripWindowSeconds*time.Second + 2*time.Second)
	recordAdaptiveTestResponses(t, accounting, hot, 1, 20, 0, quietAt.Add(100*time.Millisecond))
	adaptiveTestTick(accounting, quietAt.Add(time.Second))
	if c.capped || c.uncaps != 1 {
		t.Fatalf("expected the prefix controller to uncap, got capped=%v uncaps=%d", c.capped, c.uncaps)
	}
	if len(r.prefixes) != 0 || r.prefixBucketCount.Load() != 0 || r.bucketFor(hot.work) != nil {
		t.Fatalf("an uncapped prefix controller without coverage must be pruned, got %d", len(r.prefixes))
	}
}

func TestRateLimitAdaptiveCappedPrefixControllerIsReleasedWhenFolderIsIdle(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	hot := newAdaptivePrefixTestStream("c/a110/")
	accounting := newAdaptiveTestAccounting(RateLimitAdaptiveEnforce)
	trackAdaptivePrefix(accounting, hot, start)
	r := accounting.adaptive
	recordAdaptiveTestResponses(t, accounting, hot, 1, 40, 21, start.Add(100*time.Millisecond))
	adaptiveTestTick(accounting, start.Add(time.Second))
	key := rateLimitPrefixKey{endpoint: hot.stream.Endpoint, side: RateLimitTarget, prefix: "c/a110/"}
	c := r.prefixes[key]
	if c == nil || !c.capped {
		t.Fatal("expected a capped hot prefix controller")
	}

	// Paced attempts keep the folder busy, so the capped controller stays.
	trackAdaptivePrefix(accounting, hot, start.Add(30*time.Second))
	adaptiveTestTick(accounting, start.Add(rateLimitPartitionPrefixIdle+time.Second))
	if r.prefixes[key] != c || !c.capped {
		t.Fatal("a capped controller for a busy folder must be kept")
	}

	// The folder finishes; once idle its slot and capped controller are released.
	adaptiveTestTick(accounting, start.Add(30*time.Second+rateLimitPartitionPrefixIdle))
	if len(r.prefixes) != 0 || r.prefixBucketCount.Load() != 0 || r.bucketFor(hot.work) != nil {
		t.Fatalf("a capped controller for an idle folder must be released, got %d", len(r.prefixes))
	}
	if c.bucket.rate() != 0 {
		t.Fatal("a released bucket must admit any attempt still waiting on it")
	}
}

func TestRateLimitAdaptivePrefixControllersAreBounded(t *testing.T) {
	r := newAdaptiveTestAccounting(RateLimitAdaptiveShadow).adaptive
	window := func(prefix string, throttles uint64) RateLimitEvidenceWindow {
		return RateLimitEvidenceWindow{
			Stream:    newAdaptivePrefixTestStream(prefix).stream,
			Provider:  RateLimitProviderAzureBlob,
			Qualified: true,
			Throttles: throttles,
		}
	}
	if r.route(window("c/quiet/", 0)) != nil {
		t.Fatal("a prefix without throttles must not create a controller")
	}
	for i := 0; i < rateLimitAdaptiveMaxPrefixControllers; i++ {
		if r.route(window(fmt.Sprintf("c/d%d/", i), 1)) == nil {
			t.Fatalf("prefix %d must get a controller", i)
		}
	}
	if r.route(window("c/extra/", 1)) != nil || !r.prefixOverflow {
		t.Fatal("prefixes beyond the controller cap must not be controlled")
	}
	if r.route(window("c/d0/", 0)) == nil {
		t.Fatal("an existing prefix controller keeps receiving its evidence")
	}
}

func TestRateLimitAdmissionBucketUsesDebtAndBurstCap(t *testing.T) {
	start := time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)
	var bucket rateLimitAdmissionBucket
	if wait := bucket.reserve(1e9, start); wait != 0 {
		t.Fatalf("an unlimited bucket must admit immediately, waited %v", wait)
	}
	bucket.setRate(100, start)
	if wait := bucket.reserve(1000, start); wait != 0 {
		t.Fatalf("a request larger than the burst must be admitted into debt, waited %v", wait)
	}
	if wait := bucket.reserve(1, start.Add(time.Second)); wait != 9*time.Second {
		t.Fatalf("debt wait: got %v, want 9s", wait)
	}
	if wait := bucket.reserve(1, start.Add(10*time.Second)); wait != 0 {
		t.Fatalf("expected admission once debt is repaid, waited %v", wait)
	}
	// Idle time accrues at most 0.2 s of burst.
	if wait := bucket.reserve(1000, start.Add(time.Hour)); wait != 0 {
		t.Fatalf("expected admission after idle, waited %v", wait)
	}
	if wait := bucket.reserve(1, start.Add(time.Hour)); wait != 9800*time.Millisecond {
		t.Fatalf("burst-capped debt wait: got %v, want 9.8s", wait)
	}
	bucket.setRate(0, start.Add(time.Hour))
	if wait := bucket.reserve(1, start.Add(time.Hour)); wait != 0 {
		t.Fatalf("uncapped bucket must not wait, waited %v", wait)
	}
}

func TestAdmitRateLimitAttemptOnlyWaitsInEnforceMode(t *testing.T) {
	metadata := RateLimitAttemptMetadata{
		Endpoint:     "target.blob.core.windows.net",
		Side:         RateLimitTarget,
		TrafficClass: RateLimitCopy,
		Path:         RateLimitClientSideCopy,
		Operation:    "StageBlock",
		Bytes:        1000,
		Ops:          1,
	}
	classification := RateLimitClassificationContext{Side: RateLimitTarget, Provider: RateLimitProviderAzureBlob}
	for _, mode := range []RateLimitAdaptiveMode{RateLimitAdaptiveShadow, RateLimitAdaptiveEnforce} {
		t.Run(string(mode), func(t *testing.T) {
			accounting := newAdaptiveTestAccounting(mode)
			accounting.adaptive.bandwidth.bucket.setRate(1, time.Now())
			ctx, cancel := context.WithCancel(WithRateLimitAccounting(context.Background(), accounting))
			ctx, err := WithRateLimitAttempt(ctx, metadata, classification)
			if err != nil {
				t.Fatal(err)
			}
			if err := AdmitRateLimitAttempt(ctx); err != nil {
				t.Fatalf("first attempt: %v", err)
			}
			cancel()
			err = AdmitRateLimitAttempt(ctx)
			if mode == RateLimitAdaptiveShadow && err != nil {
				t.Fatalf("shadow mode must never wait, got %v", err)
			}
			if mode == RateLimitAdaptiveEnforce && !errors.Is(err, context.Canceled) {
				t.Fatalf("enforce mode must wait for debt and honor cancellation, got %v", err)
			}
		})
	}
}
