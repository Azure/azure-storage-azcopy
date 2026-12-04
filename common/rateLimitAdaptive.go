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
	"math"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common/enum"
)

// RateLimitAdaptiveMode selects whether worker-local controllers run and
// whether their rates pace HTTP attempts.
type RateLimitAdaptiveMode string

const (
	// RateLimitAdaptiveOff keeps observation passive; no controller runs.
	RateLimitAdaptiveOff RateLimitAdaptiveMode = "off"
	// RateLimitAdaptiveShadow runs controllers and logs decisions without pacing.
	RateLimitAdaptiveShadow RateLimitAdaptiveMode = "shadow"
	// RateLimitAdaptiveEnforce runs controllers and paces each HTTP attempt.
	RateLimitAdaptiveEnforce RateLimitAdaptiveMode = "enforce"
)

const (
	rateLimitAdaptiveTripWindowSeconds    = 30
	rateLimitAdaptiveFastTripRatio        = 0.50
	rateLimitAdaptiveSevereRatio          = 0.10
	rateLimitAdaptiveSevereSeconds        = 3
	rateLimitAdaptiveSustainedSeconds     = 24
	rateLimitAdaptiveFullCutRatio         = 0.05
	rateLimitAdaptiveSevereSeedFactor     = 0.95
	rateLimitAdaptiveMinCutFactor         = 0.5
	rateLimitAdaptiveMaxCutFactor         = 0.9
	rateLimitAdaptiveInitialQuietNeeded   = 5
	rateLimitAdaptiveMaxQuietNeeded       = 120
	rateLimitAdaptiveProbeResetSeconds    = 30
	rateLimitAdaptiveProbeFactor          = 1.10
	rateLimitAdaptiveAntiWindupFactor     = 1.25
	rateLimitAdaptiveOfferedSeconds       = 5
	rateLimitAdaptiveUncapQuietSeconds    = 300
	rateLimitAdaptiveUncapJitterSeconds   = 30
	rateLimitAdaptiveMaxS3Controllers     = 64
	rateLimitAdaptiveMaxPrefixControllers = 32
	rateLimitAdaptiveDeferLogInterval     = 30 * time.Second
	rateLimitAdaptiveSummaryLogInterval   = 30 * time.Second
	rateLimitAdaptiveBandwidthFloor       = 10e6 // bytes/s (10 MB/s)
	rateLimitAdaptiveOpsFloor             = 10   // ops admission units/s
	rateLimitAdaptiveS3Floor              = 10   // requests/s
	rateLimitAdaptivePrefixFloor          = 10   // requests/s per hot prefix
	rateLimitAdaptiveBandwidthAlpha0      = 40e6 // bytes/s per s
	rateLimitAdaptiveBandwidthFloorStep   = 5e6  // bytes/s per s
	rateLimitAdaptiveScaledAlpha0Fraction = 0.06
	rateLimitAdaptiveScaledFloorFraction  = 0.0075
	rateLimitAdmissionBurstSeconds        = 0.2
	rateLimitAdmissionMinWait             = time.Millisecond
)

// ParseRateLimitAdaptiveMode accepts off, shadow, or enforce (case-insensitive).
// An empty value means off.
func ParseRateLimitAdaptiveMode(value string) (RateLimitAdaptiveMode, error) {
	switch RateLimitAdaptiveMode(strings.ToLower(strings.TrimSpace(value))) {
	case "", RateLimitAdaptiveOff:
		return RateLimitAdaptiveOff, nil
	case RateLimitAdaptiveShadow:
		return RateLimitAdaptiveShadow, nil
	case RateLimitAdaptiveEnforce:
		return RateLimitAdaptiveEnforce, nil
	}
	return RateLimitAdaptiveOff, fmt.Errorf("invalid %s value %q; expected off, shadow, or enforce",
		enum.EEnvironmentVariable.RateLimitAdaptive().Name, value)
}

// rateLimitAdaptiveModeFromEnvironment reads AZCOPY_RATE_LIMIT_ADAPTIVE and
// falls back to off, with a warning, when the value is invalid.
func rateLimitAdaptiveModeFromEnvironment() RateLimitAdaptiveMode {
	mode, err := ParseRateLimitAdaptiveMode(enum.EEnvironmentVariable.RateLimitAdaptive().Get())
	if err != nil {
		LogToJobLogWithPrefix("[ratelimit] "+err.Error()+"; adaptive control is off", LogWarning)
	}
	return mode
}

type rateLimitControllerKind uint8

const (
	rateLimitControllerBandwidth rateLimitControllerKind = iota + 1
	rateLimitControllerOps
	rateLimitControllerS3
	rateLimitControllerPrefix
)

// rateLimitAdmissionBucket paces admitted units with a debt model: an attempt
// is admitted whenever the balance is non-negative and may drive it negative,
// so blocks larger than the burst are never rejected. A zero rate is unlimited
// and is checked lock-free.
type rateLimitAdmissionBucket struct {
	rateBits atomic.Uint64
	mu       sync.Mutex
	balance  float64
	last     time.Time
}

// rate returns the current refill rate in units/s; zero means unlimited.
func (b *rateLimitAdmissionBucket) rate() float64 {
	return math.Float64frombits(b.rateBits.Load())
}

// setRate changes the refill rate without creating tokens for the increase and
// clamps the existing balance to the new burst capacity.
func (b *rateLimitAdmissionBucket) setRate(rate float64, now time.Time) {
	if rate < 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
		rate = 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if old := b.rate(); old > 0 {
		b.refillLocked(now, old)
	} else {
		b.balance = 0
	}
	b.last = now
	if burst := rate * rateLimitAdmissionBurstSeconds; rate > 0 && b.balance > burst {
		b.balance = burst
	}
	b.rateBits.Store(math.Float64bits(rate))
}

// refillLocked adds tokens earned since the last refill, capped at the burst.
func (b *rateLimitAdmissionBucket) refillLocked(now time.Time, rate float64) {
	if b.last.IsZero() {
		b.last = now
		return
	}
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.balance += elapsed * rate
		b.last = now
	}
	if burst := rate * rateLimitAdmissionBurstSeconds; b.balance > burst {
		b.balance = burst
	}
}

// reserve charges units and returns zero when the attempt is admitted;
// otherwise it returns how long to wait before trying again.
func (b *rateLimitAdmissionBucket) reserve(units float64, now time.Time) time.Duration {
	if units <= 0 || b.rate() <= 0 {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	rate := b.rate()
	if rate <= 0 {
		return 0
	}
	b.refillLocked(now, rate)
	if b.balance >= 0 {
		b.balance -= units
		return 0
	}
	wait := time.Duration(-b.balance / rate * float64(time.Second))
	if wait < rateLimitAdmissionMinWait {
		wait = rateLimitAdmissionMinWait
	}
	return wait
}

// wait blocks until units are admitted or ctx ends.
func (b *rateLimitAdmissionBucket) wait(ctx context.Context, units float64) error {
	for {
		delay := b.reserve(units, time.Now())
		if delay == 0 {
			return nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// rateLimitAdaptiveController is one AIMD state machine (§7.3–§7.7). All fields
// except bucket are protected by rateLimitAdaptive.mu.
type rateLimitAdaptiveController struct {
	name     string
	kind     rateLimitControllerKind
	endpoint string
	// side and prefix identify a hot-prefix controller; empty otherwise.
	side   RateLimitSide
	prefix string
	floor  float64

	capped      bool
	rate        float64
	wmax        float64
	quiet       int
	quietNeeded int
	uncapQuiet  int
	// lastCut is the whole second of the latest trip or decrease; qualifying
	// pools that started earlier belong to the same congestion event.
	lastCut time.Time
	// quietFrom is the first second that may still be credited as quiet.
	quietFrom time.Time
	// coverage holds, per second, the maximum ratio of qualifying pools.
	coverage map[int64]float64

	trips, decreases, debounced, deferrals, increases, probes, uncaps uint64
	lastDecision                                                      string
	lastDecisionAt                                                    time.Time
	lastDeferLog                                                      time.Time
	lastSummaryLog                                                    time.Time

	bucket rateLimitAdmissionBucket
}

type rateLimitControllerInput struct {
	closed []RateLimitEvidenceWindow
	fresh  []RateLimitEvidenceWindow
	open   []RateLimitEvidenceWindow
}

// rateLimitAdaptive owns the bandwidth, ops, S3 request, and hot-prefix
// controllers for one accounting instance and routes evidence pools to them.
type rateLimitAdaptive struct {
	mode       RateLimitAdaptiveMode
	mu         sync.Mutex
	random     func() float64
	clock      func() time.Time
	logf       func(string)
	bandwidth  *rateLimitAdaptiveController
	ops        *rateLimitAdaptiveController
	s3         map[string]*rateLimitAdaptiveController
	s3Buckets  sync.Map // endpoint -> *rateLimitAdmissionBucket
	s3Overflow bool
	// prefixes are created only for prefixes with qualifying partition
	// throttling and pruned once uncapped with no recent coverage.
	prefixes          map[rateLimitPrefixKey]*rateLimitAdaptiveController
	prefixBuckets     sync.Map // rateLimitPrefixKey -> *rateLimitAdmissionBucket
	prefixBucketCount atomic.Int32
	prefixOverflow    bool
	consumed          map[RateLimitStreamKey]time.Time
}

// newRateLimitAdaptive returns nil for off so the hot path needs one nil check.
func newRateLimitAdaptive(mode RateLimitAdaptiveMode, random func() float64) *rateLimitAdaptive {
	if mode != RateLimitAdaptiveShadow && mode != RateLimitAdaptiveEnforce {
		return nil
	}
	if random == nil {
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		random = rng.Float64
	}
	return &rateLimitAdaptive{
		mode:   mode,
		random: random,
		clock:  time.Now,
		logf: func(msg string) {
			LogToJobLogWithPrefix(msg, LogInfo)
		},
		bandwidth: newRateLimitAdaptiveController("bandwidth", rateLimitControllerBandwidth, "", rateLimitAdaptiveBandwidthFloor),
		ops:       newRateLimitAdaptiveController("ops", rateLimitControllerOps, "", rateLimitAdaptiveOpsFloor),
		s3:        make(map[string]*rateLimitAdaptiveController),
		prefixes:  make(map[rateLimitPrefixKey]*rateLimitAdaptiveController),
		consumed:  make(map[RateLimitStreamKey]time.Time),
	}
}

func newRateLimitAdaptiveController(name string, kind rateLimitControllerKind, endpoint string, floor float64) *rateLimitAdaptiveController {
	return &rateLimitAdaptiveController{
		name:        name,
		kind:        kind,
		endpoint:    endpoint,
		floor:       floor,
		quietNeeded: rateLimitAdaptiveInitialQuietNeeded,
		coverage:    make(map[int64]float64),
	}
}

// NewRateLimitAccountingWithMode creates accounting whose adaptive controllers
// run in the given mode. Off is equivalent to NewRateLimitAccounting.
func NewRateLimitAccountingWithMode(mode RateLimitAdaptiveMode) *RateLimitAccounting {
	accounting := NewRateLimitAccounting()
	accounting.adaptive = newRateLimitAdaptive(mode, nil)
	if accounting.adaptive != nil {
		accounting.adaptive.logf(fmt.Sprintf("[ratelimit] adaptive(%s) worker-local controllers active", mode))
	}
	return accounting
}

var rateLimitJobAccounting struct {
	sync.Mutex
	entries map[JobID]*rateLimitJobAccountingEntry
}

type rateLimitJobAccountingEntry struct {
	accounting *RateLimitAccounting
	cancel     context.CancelFunc
}

// RateLimitAccountingForJob returns the process-wide accounting for jobID,
// creating it on first use with the mode from AZCOPY_RATE_LIMIT_ADAPTIVE.
// Enumeration and transfers of the same job share it, so the ops controller
// sees listing and copy work together. The registry owns the evidence ticker
// because enumeration contexts are often not cancellable.
func RateLimitAccountingForJob(jobID JobID) *RateLimitAccounting {
	rateLimitJobAccounting.Lock()
	defer rateLimitJobAccounting.Unlock()
	if rateLimitJobAccounting.entries == nil {
		rateLimitJobAccounting.entries = make(map[JobID]*rateLimitJobAccountingEntry)
	}
	if entry := rateLimitJobAccounting.entries[jobID]; entry != nil {
		return entry.accounting
	}
	accounting := NewRateLimitAccountingWithMode(rateLimitAdaptiveModeFromEnvironment())
	ctx, cancel := context.WithCancel(context.Background())
	accounting.startRateLimitEvidenceTicker(ctx)
	rateLimitJobAccounting.entries[jobID] = &rateLimitJobAccountingEntry{accounting: accounting, cancel: cancel}
	return accounting
}

// ReleaseRateLimitAccounting stops the job's evidence ticker and forgets it.
func ReleaseRateLimitAccounting(jobID JobID) {
	rateLimitJobAccounting.Lock()
	entry := rateLimitJobAccounting.entries[jobID]
	delete(rateLimitJobAccounting.entries, jobID)
	rateLimitJobAccounting.Unlock()
	if entry != nil {
		entry.cancel()
	}
}

// AdmitRateLimitAttempt waits for adaptive admission before an annotated HTTP
// attempt is sent, including SDK retries. It is a no-op unless the accounting
// on ctx runs in enforce mode with a capped controller. It returns ctx.Err()
// if the context ends while waiting.
func AdmitRateLimitAttempt(ctx context.Context) error {
	accounting, attempt, ok := rateLimitAttemptFromContext(ctx)
	if !ok || accounting.adaptive == nil || accounting.adaptive.mode != RateLimitAdaptiveEnforce {
		return nil
	}
	return accounting.adaptive.admit(ctx, attempt.metadata, attempt.classification)
}

// admit charges the attempt's offered units to each controller bucket. The
// units match rateLimitAttemptWork, so admission and measured offered load use
// the same definition and Azure Files and source proxies are never charged.
func (r *rateLimitAdaptive) admit(ctx context.Context, metadata RateLimitAttemptMetadata, classification RateLimitClassificationContext) error {
	deltas, count := rateLimitAttemptWork(metadata, classification, RateLimitOutcomeSuccess)
	for i := 0; i < count; i++ {
		bucket := r.bucketFor(deltas[i].key)
		if bucket == nil {
			continue
		}
		if err := bucket.wait(ctx, float64(deltas[i].offered)); err != nil {
			return err
		}
	}
	return nil
}

// bucketFor maps a work key to the admission bucket that paces it. Copy and
// enumeration ops share one bucket because they draw on the same account
// transaction limit (§5.1.2).
func (r *rateLimitAdaptive) bucketFor(key RateLimitWorkKey) *rateLimitAdmissionBucket {
	switch key.Dimension {
	case RateLimitWorkBandwidth:
		return &r.bandwidth.bucket
	case RateLimitWorkOps:
		return &r.ops.bucket
	case RateLimitWorkRequests:
		if bucket, ok := r.s3Buckets.Load(key.Endpoint); ok {
			return bucket.(*rateLimitAdmissionBucket)
		}
	case RateLimitWorkPrefix:
		// Skip the map lookup, and its key allocation, while no prefix is hot.
		if r.prefixBucketCount.Load() == 0 {
			return nil
		}
		if bucket, ok := r.prefixBuckets.Load(rateLimitPrefixKey{endpoint: key.Endpoint, side: key.Side, prefix: key.Prefix}); ok {
			return bucket.(*rateLimitAdmissionBucket)
		}
	}
	return nil
}

// route selects the controller for an evidence pool. Enumeration and
// copy-origin Blob ops both drive the shared ops controller (§5.1.2); until
// the range-size adapter (§5.3) exists, copy-ops throttling lowers that rate
// directly. Blob copy partition streams carrying a tracked prefix drive a
// per-prefix controller (§5.4), so a hot prefix is paced without lowering
// account-level rates; unprefixed and overflow partition streams are not
// routed. Timeout and unknown
// streams never drive controllers; Azure Files is owned by its existing
// controller; enumeration never supplies bandwidth; and client-side source
// streams are excluded because their work is not admitted.
func (r *rateLimitAdaptive) route(window RateLimitEvidenceWindow) *rateLimitAdaptiveController {
	stream := window.Stream
	if window.Provider == RateLimitProviderAzureFiles {
		return nil
	}
	if window.Provider == RateLimitProviderS3 {
		if stream.Side != RateLimitSource || stream.Dimension != RateLimitOps {
			return nil
		}
		return r.s3Controller(stream.Endpoint)
	}
	if stream.Side == RateLimitSource && stream.TrafficClass == RateLimitCopy && stream.Path != RateLimitServerSideCopy {
		return nil
	}
	switch stream.Dimension {
	case RateLimitBandwidth, RateLimitEgress:
		if stream.TrafficClass == RateLimitCopy {
			return r.bandwidth
		}
	case RateLimitOps:
		return r.ops
	case RateLimitPartition:
		if stream.TrafficClass == RateLimitCopy && stream.Prefix != "" && stream.Prefix != rateLimitOverflowPartitionPrefix {
			return r.prefixController(stream, window.Qualified && window.Throttles > 0)
		}
	}
	return nil
}

// prefixController returns the controller for a hot partition prefix. It is
// created only when create is set (a qualifying throttled pool) and fewer than
// rateLimitAdaptiveMaxPrefixControllers exist.
func (r *rateLimitAdaptive) prefixController(stream RateLimitStreamKey, create bool) *rateLimitAdaptiveController {
	key := rateLimitPrefixKey{endpoint: stream.Endpoint, side: stream.Side, prefix: stream.Prefix}
	if controller := r.prefixes[key]; controller != nil {
		return controller
	}
	if !create {
		return nil
	}
	if len(r.prefixes) >= rateLimitAdaptiveMaxPrefixControllers {
		if !r.prefixOverflow {
			r.prefixOverflow = true
			r.logf(fmt.Sprintf("[ratelimit] adaptive(%s) hot-prefix controller limit %d reached; additional prefixes are not controlled",
				r.mode, rateLimitAdaptiveMaxPrefixControllers))
		}
		return nil
	}
	name := fmt.Sprintf("prefix:%s:%s/%s", stream.Side, stream.Endpoint, stream.Prefix)
	controller := newRateLimitAdaptiveController(name, rateLimitControllerPrefix, stream.Endpoint, rateLimitAdaptivePrefixFloor)
	controller.side, controller.prefix = stream.Side, stream.Prefix
	r.prefixes[key] = controller
	r.prefixBuckets.Store(key, &controller.bucket)
	r.prefixBucketCount.Add(1)
	return controller
}

// prunePrefixControllers forgets hot-prefix controllers whose prefix slot was
// freed for idleness, even while capped, and those that are uncapped with no
// throttling coverage left in the trip window. A released bucket is set to
// unlimited so attempts still waiting on it are admitted.
func (r *rateLimitAdaptive) prunePrefixControllers(accounting *RateLimitAccounting, now time.Time) {
	for key, controller := range r.prefixes {
		idle := !accounting.partitionPrefixTracked(key)
		if !idle && (controller.capped || len(controller.coverage) > 0) {
			continue
		}
		if idle && controller.capped {
			r.logf(fmt.Sprintf("[ratelimit] adaptive(%s) %s released at %s after the prefix was idle for %s",
				r.mode, controller.name, controller.formatRate(controller.rate), rateLimitPartitionPrefixIdle))
		}
		controller.bucket.setRate(0, now)
		delete(r.prefixes, key)
		r.prefixBuckets.Delete(key)
		r.prefixBucketCount.Add(-1)
	}
}

// s3Controller returns the request-rate controller for an S3 endpoint/bucket,
// creating at most rateLimitAdaptiveMaxS3Controllers.
func (r *rateLimitAdaptive) s3Controller(endpoint string) *rateLimitAdaptiveController {
	if controller := r.s3[endpoint]; controller != nil {
		return controller
	}
	if len(r.s3) >= rateLimitAdaptiveMaxS3Controllers {
		if !r.s3Overflow {
			r.s3Overflow = true
			r.logf(fmt.Sprintf("[ratelimit] adaptive(%s) S3 controller limit %d reached; additional endpoints are not controlled",
				r.mode, rateLimitAdaptiveMaxS3Controllers))
		}
		return nil
	}
	controller := newRateLimitAdaptiveController("s3:"+endpoint, rateLimitControllerS3, endpoint, rateLimitAdaptiveS3Floor)
	r.s3[endpoint] = controller
	r.s3Buckets.Store(endpoint, &controller.bucket)
	return controller
}

// controllers returns every controller in a stable order.
func (r *rateLimitAdaptive) controllers() []*rateLimitAdaptiveController {
	result := []*rateLimitAdaptiveController{r.bandwidth, r.ops}
	endpoints := make([]string, 0, len(r.s3))
	for endpoint := range r.s3 {
		endpoints = append(endpoints, endpoint)
	}
	sort.Strings(endpoints)
	for _, endpoint := range endpoints {
		result = append(result, r.s3[endpoint])
	}
	prefixes := make([]*rateLimitAdaptiveController, 0, len(r.prefixes))
	for _, controller := range r.prefixes {
		prefixes = append(prefixes, controller)
	}
	sort.Slice(prefixes, func(i, j int) bool { return prefixes[i].name < prefixes[j].name })
	return append(result, prefixes...)
}

// tick runs one controller step from the current evidence snapshot. Each
// closed pool is consumed once; each controller makes at most one decision.
func (r *rateLimitAdaptive) tick(accounting *RateLimitAccounting, now time.Time) {
	if r == nil || accounting == nil || accounting.evidence == nil {
		return
	}
	snapshot := accounting.evidence.snapshot(now)
	second := rateLimitSecondStart(now)

	r.mu.Lock()
	defer r.mu.Unlock()
	inputs := make(map[*rateLimitAdaptiveController]*rateLimitControllerInput)
	inputFor := func(controller *rateLimitAdaptiveController) *rateLimitControllerInput {
		input := inputs[controller]
		if input == nil {
			input = &rateLimitControllerInput{}
			inputs[controller] = input
		}
		return input
	}
	// ClosedPools is sorted by stream then start, so per-stream close times
	// increase and the consumed marker can be advanced in place.
	for _, window := range snapshot.ClosedPools {
		controller := r.route(window)
		if controller == nil {
			continue
		}
		input := inputFor(controller)
		input.closed = append(input.closed, window)
		if window.ClosedAt.After(r.consumed[window.Stream]) {
			input.fresh = append(input.fresh, window)
			r.consumed[window.Stream] = window.ClosedAt
		}
	}
	for _, window := range snapshot.OpenPools {
		if controller := r.route(window); controller != nil {
			input := inputFor(controller)
			input.open = append(input.open, window)
		}
	}
	for _, controller := range r.controllers() {
		input := inputs[controller]
		if input == nil {
			input = &rateLimitControllerInput{}
		}
		controller.tick(r, accounting, input, second)
	}
	r.prunePrefixControllers(accounting, now)
	cutoff := second.Add(-2 * rateLimitEvidenceRetention)
	for stream, closedAt := range r.consumed {
		if closedAt.Before(cutoff) {
			delete(r.consumed, stream)
		}
	}
}

// tick applies §7.3 trip, §7.4 decrease, §7.5 increase, and §7.7 uncap for one
// controller at the whole-second boundary now.
func (c *rateLimitAdaptiveController) tick(r *rateLimitAdaptive, accounting *RateLimitAccounting, input *rateLimitControllerInput, now time.Time) {
	var qualifying []RateLimitEvidenceWindow
	for _, window := range input.fresh {
		if window.Qualified && window.EligibleResponses > 0 {
			qualifying = append(qualifying, window)
		}
	}
	c.pruneCoverage(now)

	if len(qualifying) > 0 {
		// A qualifying pool resets quiet and blocks increases for this tick,
		// even when debounce or the random draw selects no cut.
		c.quiet = 0
		for _, window := range qualifying {
			c.addCoverage(window)
			if window.ClosedAt.After(c.quietFrom) {
				c.quietFrom = window.ClosedAt
			}
		}
		if c.capped {
			c.decrease(r, accounting, qualifying, now)
		} else if c.tripReady(now) {
			c.trip(r, accounting, qualifying, now)
		}
		return
	}
	if !c.capped {
		return
	}

	newQuiet := c.countQuiet(input, now)
	c.quiet += newQuiet
	if c.quiet >= c.uncapQuiet {
		c.uncap(r, now)
		return
	}
	c.increase(r, accounting, newQuiet, now)
	if now.Sub(c.lastSummaryLog) >= rateLimitAdaptiveSummaryLogInterval {
		c.lastSummaryLog = now
		r.logf(fmt.Sprintf("[ratelimit] adaptive(%s) %s capped rate=%s wmax=%s quiet=%ds quietNeeded=%ds",
			r.mode, c.name, c.formatRate(c.rate), c.formatRate(c.wmax), c.quiet, c.quietNeeded))
	}
}

// addCoverage records a qualifying pool's ratio for each second it covers,
// keeping the maximum when streams overlap so time is counted once.
func (c *rateLimitAdaptiveController) addCoverage(window RateLimitEvidenceWindow) {
	ratio := rateLimitWindowRatio(window)
	for second := window.StartedAt.Unix(); second < window.ClosedAt.Unix(); second++ {
		if ratio > c.coverage[second] {
			c.coverage[second] = ratio
		}
	}
}

// pruneCoverage drops coverage older than the 30-second trip window.
func (c *rateLimitAdaptiveController) pruneCoverage(now time.Time) {
	cutoff := now.Unix() - rateLimitAdaptiveTripWindowSeconds
	for second := range c.coverage {
		if second < cutoff {
			delete(c.coverage, second)
		}
	}
}

// tripReady evaluates the §7.3 triggers over the last 30 seconds: any second
// above 50%, three consecutive seconds above 10%, or 24 covered seconds.
func (c *rateLimitAdaptiveController) tripReady(now time.Time) bool {
	covered, consecutive := 0, 0
	for second := now.Unix() - rateLimitAdaptiveTripWindowSeconds; second < now.Unix(); second++ {
		ratio, ok := c.coverage[second]
		if !ok {
			consecutive = 0
			continue
		}
		covered++
		if ratio > rateLimitAdaptiveFastTripRatio {
			return true
		}
		if ratio > rateLimitAdaptiveSevereRatio {
			consecutive++
			if consecutive >= rateLimitAdaptiveSevereSeconds {
				return true
			}
		} else {
			consecutive = 0
		}
	}
	return covered >= rateLimitAdaptiveSustainedSeconds
}

// selectPool picks the maximum-ratio pool; ties prefer the longer span, then
// more responses, then the first pool in snapshot (lexical) order.
func selectRateLimitPool(pools []RateLimitEvidenceWindow) RateLimitEvidenceWindow {
	best := pools[0]
	for _, pool := range pools[1:] {
		ratio, bestRatio := rateLimitWindowRatio(pool), rateLimitWindowRatio(best)
		span, bestSpan := pool.ClosedAt.Sub(pool.StartedAt), best.ClosedAt.Sub(best.StartedAt)
		switch {
		case ratio > bestRatio:
			best = pool
		case ratio < bestRatio:
		case span > bestSpan:
			best = pool
		case span < bestSpan:
		case pool.EligibleResponses > best.EligibleResponses:
			best = pool
		}
	}
	return best
}

func rateLimitWindowRatio(window RateLimitEvidenceWindow) float64 {
	if window.EligibleResponses == 0 {
		return 0
	}
	return float64(window.Throttles) / float64(window.EligibleResponses)
}

// measure sums this controller's offered and goodput rates over [start, end).
// ok is false when the work history cannot prove complete coverage.
func (c *rateLimitAdaptiveController) measure(accounting *RateLimitAccounting, start, end, now time.Time) (offered, goodput float64, ok bool) {
	snapshot, err := accounting.RateLimitWorkRatesAt(start, end, now)
	if err != nil || !snapshot.Complete {
		return 0, 0, false
	}
	for key, rate := range snapshot.Rates {
		if c.ownsWork(key) {
			offered += rate.OfferedUnitsPerSecond
			goodput += rate.GoodputUnitsPerSecond
		}
	}
	return offered, goodput, true
}

// ownsWork reports whether a work key is charged to this controller. The ops
// controller owns enumeration and copy ops alike (see bucketFor).
func (c *rateLimitAdaptiveController) ownsWork(key RateLimitWorkKey) bool {
	switch c.kind {
	case rateLimitControllerBandwidth:
		return key.Dimension == RateLimitWorkBandwidth
	case rateLimitControllerOps:
		return key.Dimension == RateLimitWorkOps
	case rateLimitControllerS3:
		return key.Dimension == RateLimitWorkRequests && key.Endpoint == c.endpoint
	case rateLimitControllerPrefix:
		return key.Dimension == RateLimitWorkPrefix && key.Endpoint == c.endpoint &&
			key.Side == c.side && key.Prefix == c.prefix
	}
	return false
}

// seedRate applies the §7.4 formula: 95% of goodput when severe, otherwise
// offered × clamp(1 − 2r, 0.5, 0.9). The floor keeps zero goodput positive.
func (c *rateLimitAdaptiveController) seedRate(ratio, offered, goodput float64) float64 {
	var rate float64
	if ratio > rateLimitAdaptiveSevereRatio {
		rate = goodput * rateLimitAdaptiveSevereSeedFactor
	} else {
		factor := math.Min(rateLimitAdaptiveMaxCutFactor, math.Max(rateLimitAdaptiveMinCutFactor, 1-2*ratio))
		rate = offered * factor
	}
	return math.Max(c.floor, rate)
}

// trip moves UNCAPPED to CAPPED, seeded from the selected pool's work. An
// incomplete work history defers the trip instead of guessing a rate.
func (c *rateLimitAdaptiveController) trip(r *rateLimitAdaptive, accounting *RateLimitAccounting, qualifying []RateLimitEvidenceWindow, now time.Time) {
	pool := selectRateLimitPool(qualifying)
	ratio := rateLimitWindowRatio(pool)
	offered, goodput, ok := c.measure(accounting, pool.StartedAt, pool.ClosedAt, now)
	if !ok {
		c.deferDecision(r, "trip", now)
		return
	}
	c.capped = true
	c.rate = c.seedRate(ratio, offered, goodput)
	c.wmax = math.Max(goodput, c.rate)
	c.quiet = 0
	c.quietNeeded = rateLimitAdaptiveInitialQuietNeeded
	c.uncapQuiet = rateLimitAdaptiveUncapQuietSeconds + int(r.random()*rateLimitAdaptiveUncapJitterSeconds)
	c.lastCut = now
	if now.After(c.quietFrom) {
		c.quietFrom = now
	}
	c.coverage = make(map[int64]float64)
	c.trips++
	c.applyRate(r)
	c.decide(fmt.Sprintf("trip r=%.3f offered=%s goodput=%s rate=%s", ratio, c.formatRate(offered), c.formatRate(goodput), c.formatRate(c.rate)), now)
	r.logf(fmt.Sprintf("[ratelimit] adaptive(%s) %s %s stream=%s", r.mode, c.name, c.lastDecision, rateLimitStreamLabel(pool.Stream)))
}

// decrease applies §7.4 once per congestion event: pools that started before
// the last cut are debounced, mild signals cut with probability r/5%, and the
// new rate never exceeds the current rate or falls below the floor.
func (c *rateLimitAdaptiveController) decrease(r *rateLimitAdaptive, accounting *RateLimitAccounting, qualifying []RateLimitEvidenceWindow, now time.Time) {
	candidates := qualifying[:0:0]
	for _, window := range qualifying {
		if !window.StartedAt.Before(c.lastCut) {
			candidates = append(candidates, window)
		}
	}
	if len(candidates) == 0 {
		c.debounced++
		c.decide("debounced", now)
		return
	}
	pool := selectRateLimitPool(candidates)
	ratio := rateLimitWindowRatio(pool)
	if ratio <= rateLimitAdaptiveSevereRatio && r.random() >= math.Min(1, ratio/rateLimitAdaptiveFullCutRatio) {
		c.decide(fmt.Sprintf("no-cut r=%.3f", ratio), now)
		return
	}
	offered, goodput, ok := c.measure(accounting, pool.StartedAt, pool.ClosedAt, now)
	if !ok {
		c.deferDecision(r, "decrease", now)
		return
	}
	previous := c.rate
	c.rate = math.Min(c.seedRate(ratio, offered, goodput), previous)
	c.wmax = goodput
	if c.wmax <= 0 {
		c.wmax = c.rate
	}
	c.quietNeeded = min(rateLimitAdaptiveMaxQuietNeeded, c.quietNeeded*2)
	c.lastCut = now
	if now.After(c.quietFrom) {
		c.quietFrom = now
	}
	c.decreases++
	c.applyRate(r)
	c.decide(fmt.Sprintf("decrease r=%.3f rate=%s->%s wmax=%s", ratio, c.formatRate(previous), c.formatRate(c.rate), c.formatRate(c.wmax)), now)
	r.logf(fmt.Sprintf("[ratelimit] adaptive(%s) %s %s stream=%s", r.mode, c.name, c.lastDecision, rateLimitStreamLabel(pool.Stream)))
}

// countQuiet returns newly verified quiet seconds (§7.3). A second counts once
// when a closed quiet pool covers it and no non-quiet pool does. Seconds at or
// after the earliest open pool are still pending and are not consumed.
func (c *rateLimitAdaptiveController) countQuiet(input *rateLimitControllerInput, now time.Time) int {
	start := c.quietFrom
	if earliest := now.Add(-rateLimitEvidenceRetention); start.Before(earliest) {
		start = earliest
	}
	horizon := now
	for _, window := range input.open {
		if window.StartedAt.Before(horizon) {
			horizon = window.StartedAt
		}
	}
	if !horizon.After(start) {
		return 0
	}
	length := int(horizon.Unix() - start.Unix())
	quiet := make([]bool, length)
	blocked := make([]bool, length)
	for _, window := range input.closed {
		from := max(window.StartedAt.Unix(), start.Unix())
		to := min(window.ClosedAt.Unix(), horizon.Unix())
		for second := from; second < to; second++ {
			index := second - start.Unix()
			if window.Quiet {
				quiet[index] = true
			} else {
				blocked[index] = true
			}
		}
	}
	count := 0
	for i := range quiet {
		if quiet[i] && !blocked[i] {
			count++
		}
	}
	c.quietFrom = horizon
	return count
}

// increase applies §7.5: additive recovery toward wmax, a ×1.1 probe after
// enough verified quiet, otherwise the floor step; then anti-windup against
// the last five complete seconds of offered work. Incomplete history holds.
func (c *rateLimitAdaptiveController) increase(r *rateLimitAdaptive, accounting *RateLimitAccounting, newQuiet int, now time.Time) {
	offered, goodput, ok := c.measure(accounting, now.Add(-rateLimitAdaptiveOfferedSeconds*time.Second), now, now)
	if !ok {
		c.decide("hold: incomplete work history", now)
		return
	}
	if c.quiet >= rateLimitAdaptiveProbeResetSeconds {
		c.quietNeeded = rateLimitAdaptiveInitialQuietNeeded
	}
	alpha0, floorStep := c.steps()
	previous := c.rate
	switch {
	case c.rate < c.wmax:
		c.rate += math.Max(floorStep, alpha0*(1-c.rate/c.wmax))
	case newQuiet > 0 && c.quiet >= c.quietNeeded:
		c.rate *= rateLimitAdaptiveProbeFactor
		c.wmax = math.Max(c.wmax, goodput)
		c.probes++
	default:
		c.rate += floorStep
	}
	limit := math.Max(offered, c.floor) * rateLimitAdaptiveAntiWindupFactor
	c.rate = math.Max(c.floor, math.Min(c.rate, limit))
	if c.rate > previous {
		c.increases++
	}
	if c.rate != previous {
		c.applyRate(r)
	}
	c.decide(fmt.Sprintf("rate=%s offered=%s quiet=%ds", c.formatRate(c.rate), c.formatRate(offered), c.quiet), now)
}

// steps returns alpha0 and floorStep in this controller's units per second.
func (c *rateLimitAdaptiveController) steps() (alpha0, floorStep float64) {
	if c.kind == rateLimitControllerBandwidth {
		return rateLimitAdaptiveBandwidthAlpha0, rateLimitAdaptiveBandwidthFloorStep
	}
	return math.Max(1, rateLimitAdaptiveScaledAlpha0Fraction*c.wmax),
		math.Max(1, rateLimitAdaptiveScaledFloorFraction*c.wmax)
}

// uncap returns to UNCAPPED after enough verified quiet (§7.7).
func (c *rateLimitAdaptiveController) uncap(r *rateLimitAdaptive, now time.Time) {
	c.capped = false
	c.rate = 0
	c.wmax = 0
	c.quiet = 0
	c.quietNeeded = rateLimitAdaptiveInitialQuietNeeded
	c.coverage = make(map[int64]float64)
	c.uncaps++
	c.applyRate(r)
	c.decide("uncap", now)
	r.logf(fmt.Sprintf("[ratelimit] adaptive(%s) %s uncapped after verified quiet", r.mode, c.name))
}

// deferDecision resets quiet without cutting when work history is incomplete,
// logging at most once per 30 seconds per controller.
func (c *rateLimitAdaptiveController) deferDecision(r *rateLimitAdaptive, action string, now time.Time) {
	c.quiet = 0
	c.deferrals++
	c.decide("deferred "+action+": incomplete work history", now)
	if now.Sub(c.lastDeferLog) >= rateLimitAdaptiveDeferLogInterval {
		c.lastDeferLog = now
		r.logf(fmt.Sprintf("[ratelimit] adaptive(%s) %s %s (deferrals=%d)", r.mode, c.name, c.lastDecision, c.deferrals))
	}
}

// applyRate publishes the controller rate to its admission bucket in enforce
// mode. Shadow mode leaves buckets unlimited.
func (c *rateLimitAdaptiveController) applyRate(r *rateLimitAdaptive) {
	if r.mode != RateLimitAdaptiveEnforce {
		return
	}
	c.bucket.setRate(c.rate, r.clock())
}

func (c *rateLimitAdaptiveController) decide(decision string, now time.Time) {
	c.lastDecision = decision
	c.lastDecisionAt = now
}

// formatRate renders a rate in the controller's units.
func (c *rateLimitAdaptiveController) formatRate(rate float64) string {
	switch c.kind {
	case rateLimitControllerBandwidth:
		return fmt.Sprintf("%.1fMB/s", rate/1e6)
	case rateLimitControllerS3, rateLimitControllerPrefix:
		return fmt.Sprintf("%.1freq/s", rate)
	}
	return fmt.Sprintf("%.1fops/s", rate)
}

func rateLimitStreamLabel(key RateLimitStreamKey) string {
	label := fmt.Sprintf("%s/%s/%s/%s/%s", key.Endpoint, key.Side, key.TrafficClass, key.Path, key.Dimension)
	if key.Prefix != "" {
		label += "/" + key.Prefix
	}
	return label
}

// RateLimitAdaptiveControllerSnapshot is the diagnostic state of one controller.
type RateLimitAdaptiveControllerSnapshot struct {
	Name               string
	Capped             bool
	Rate               float64
	WMax               float64
	QuietSeconds       int
	QuietNeededSeconds int
	Trips              uint64
	Decreases          uint64
	Debounced          uint64
	Deferrals          uint64
	Increases          uint64
	Probes             uint64
	Uncaps             uint64
	LastDecision       string
	LastDecisionAt     time.Time
}

// RateLimitAdaptiveSnapshot reports the mode and every controller's state.
type RateLimitAdaptiveSnapshot struct {
	Mode        RateLimitAdaptiveMode
	Controllers []RateLimitAdaptiveControllerSnapshot
}

// RateLimitAdaptiveSnapshot returns controller diagnostics; mode is off when
// adaptive control is disabled.
func (a *RateLimitAccounting) RateLimitAdaptiveSnapshot() RateLimitAdaptiveSnapshot {
	if a == nil || a.adaptive == nil {
		return RateLimitAdaptiveSnapshot{Mode: RateLimitAdaptiveOff}
	}
	r := a.adaptive
	r.mu.Lock()
	defer r.mu.Unlock()
	snapshot := RateLimitAdaptiveSnapshot{Mode: r.mode}
	for _, c := range r.controllers() {
		snapshot.Controllers = append(snapshot.Controllers, RateLimitAdaptiveControllerSnapshot{
			Name:               c.name,
			Capped:             c.capped,
			Rate:               c.rate,
			WMax:               c.wmax,
			QuietSeconds:       c.quiet,
			QuietNeededSeconds: c.quietNeeded,
			Trips:              c.trips,
			Decreases:          c.decreases,
			Debounced:          c.debounced,
			Deferrals:          c.deferrals,
			Increases:          c.increases,
			Probes:             c.probes,
			Uncaps:             c.uncaps,
			LastDecision:       c.lastDecision,
			LastDecisionAt:     c.lastDecisionAt,
		})
	}
	return snapshot
}
