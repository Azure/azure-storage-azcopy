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
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	rateLimitEvidenceTickInterval = time.Second
	rateLimitEvidenceMaxWindow    = 5 * time.Second
	rateLimitEvidenceRetention    = 30 * time.Second
	rateLimitEvidenceMinResponses = uint64(20)
	rateLimitEvidenceMinThrottles = uint64(3)
	rateLimitEvidenceMinRatio     = 0.01
	maxRateLimitEvidenceStreams   = 4096
	maxRateLimitEvidenceWindows   = 32
	rateLimitEvidenceShardCount   = 16
)

type rateLimitEvidenceShard struct {
	// mu: attempts that only add to an open window or move an in-flight
	// count take the read lock and use atomics; creating streams or windows,
	// closing windows, pruning and snapshots take the write lock.
	mu      sync.RWMutex
	streams map[RateLimitStreamKey]*rateLimitEvidenceStream
}

// rateLimitEvidenceKey is a prepared stream key. Provider is carried so
// controllers can route windows (for example, exclude Azure Files) without
// making the provider part of the stream identity.
type rateLimitEvidenceKey struct {
	stream   RateLimitStreamKey
	shard    uint8
	provider RateLimitProvider
}

type rateLimitEvidenceStream struct {
	inFlight atomic.Int64
	provider RateLimitProvider
	open     *rateLimitOpenWindow
	closed   []RateLimitEvidenceWindow
}

// rateLimitOpenWindow accumulates one stream window. The counters are atomic
// so concurrent attempts add under the shard's read lock; the identity fields
// only change under its write lock.
type rateLimitOpenWindow struct {
	stream    RateLimitStreamKey
	provider  RateLimitProvider
	startedAt time.Time

	activity          atomic.Bool
	eligible          atomic.Uint64
	successes         atomic.Uint64
	failures          atomic.Uint64
	throttles         atomic.Uint64
	unknown           atomic.Uint64
	transportFailures atomic.Uint64
}

func (w *rateLimitOpenWindow) add(outcome RateLimitOutcome) {
	w.activity.Store(true)
	switch outcome {
	case RateLimitOutcomeSuccess:
		w.eligible.Add(1)
		w.successes.Add(1)
	case RateLimitOutcomeFailure:
		w.eligible.Add(1)
		w.failures.Add(1)
	case RateLimitOutcomeThrottle:
		w.eligible.Add(1)
		w.throttles.Add(1)
	case RateLimitOutcomeUnknown:
		w.unknown.Add(1)
	case RateLimitOutcomeTransportFailure:
		w.transportFailures.Add(1)
	}
}

// snapshot copies the window's current counts into its public form.
func (w *rateLimitOpenWindow) snapshot() RateLimitEvidenceWindow {
	return RateLimitEvidenceWindow{
		Stream:             w.stream,
		Provider:           w.provider,
		StartedAt:          w.startedAt,
		EligibleResponses:  w.eligible.Load(),
		Successes:          w.successes.Load(),
		ClassifiedFailures: w.failures.Load(),
		Throttles:          w.throttles.Load(),
		Unknown:            w.unknown.Load(),
		TransportFailures:  w.transportFailures.Load(),
		Activity:           w.activity.Load(),
	}
}

// RateLimitEvidenceWindow is a bounded summary of one non-overlapping stream
// window. Unknown and transport-failure outcomes are excluded from the response
// denominator and cannot establish quiet evidence.
type RateLimitEvidenceWindow struct {
	Stream             RateLimitStreamKey
	Provider           RateLimitProvider
	StartedAt          time.Time
	ClosedAt           time.Time
	EligibleResponses  uint64
	Successes          uint64
	ClassifiedFailures uint64
	Throttles          uint64
	Unknown            uint64
	TransportFailures  uint64
	InFlightAtClose    int64
	Activity           bool
	Sufficient         bool
	Qualified          bool
	Quiet              bool
}

// RateLimitEvidenceSnapshot exposes recent closed windows and current windows.
// EvidenceLossActive is true when stream-cap overflow may have omitted samples.
type RateLimitEvidenceSnapshot struct {
	ClosedPools         []RateLimitEvidenceWindow
	OpenPools           []RateLimitEvidenceWindow
	DroppedObservations uint64
	EvidenceLossUntil   time.Time
	EvidenceLossActive  bool
}

type rateLimitEvidenceCollector struct {
	shards              [rateLimitEvidenceShardCount]rateLimitEvidenceShard
	streamCount         atomic.Int64
	droppedObservations atomic.Uint64
	evidenceLossUntil   atomic.Int64
}

// newRateLimitEvidenceCollector initializes the fixed set of evidence shards.
func newRateLimitEvidenceCollector() *rateLimitEvidenceCollector {
	collector := &rateLimitEvidenceCollector{}
	for i := range collector.shards {
		collector.shards[i].streams = make(map[RateLimitStreamKey]*rateLimitEvidenceStream)
	}
	return collector
}

// AdvanceRateLimitEvidence advances work history, closes due response windows,
// and returns a stable snapshot. Production advances once per second; tests may
// supply a controlled time.
func (a *RateLimitAccounting) AdvanceRateLimitEvidence(now time.Time) RateLimitEvidenceSnapshot {
	if a == nil || a.evidence == nil {
		return RateLimitEvidenceSnapshot{}
	}
	a.advanceRateLimitWork(now)
	a.evidence.advanceWindows(now)
	a.releaseIdlePartitionPrefixes(now)
	return a.evidence.snapshot(now)
}

// advanceRateLimitWork initializes elapsed work buckets under the accounting lock.
func (a *RateLimitAccounting) advanceRateLimitWork(now time.Time) {
	a.workMu.Lock()
	a.workHistory.advance(now)
	a.workMu.Unlock()
}

// RateLimitEvidenceSnapshot returns recent closed and currently open windows.
func (a *RateLimitAccounting) RateLimitEvidenceSnapshot() RateLimitEvidenceSnapshot {
	return a.AdvanceRateLimitEvidence(time.Now())
}

// RecordAttemptStarted marks candidate streams active while an HTTP attempt is
// outstanding, preventing pending work from being mistaken for quiet evidence.
func (a *RateLimitAccounting) RecordAttemptStarted(
	metadata RateLimitAttemptMetadata,
	classification RateLimitClassificationContext,
	at time.Time,
) error {
	if err := validateRateLimitAttempt(metadata, classification); err != nil {
		return err
	}
	if a == nil || a.evidence == nil {
		return nil
	}
	a.evidence.recordAttemptStarted(rateLimitEvidenceStreamKeys(metadata, classification), at)
	return nil
}

// RecordAttemptFinished removes the outstanding marker for candidate streams.
func (a *RateLimitAccounting) RecordAttemptFinished(
	metadata RateLimitAttemptMetadata,
	classification RateLimitClassificationContext,
	at time.Time,
) error {
	if err := validateRateLimitAttempt(metadata, classification); err != nil {
		return err
	}
	if a == nil || a.evidence == nil {
		return nil
	}
	a.evidence.recordAttemptFinished(rateLimitEvidenceStreamKeys(metadata, classification), at)
	return nil
}

// validateRateLimitAttempt checks the shared metadata and side invariants.
func validateRateLimitAttempt(metadata RateLimitAttemptMetadata, classification RateLimitClassificationContext) error {
	if err := metadata.Validate(); err != nil {
		return err
	}
	if classification.Side != metadata.Side {
		return errors.New("rate-limit classification side does not match attempt side")
	}
	return nil
}

// rateLimitEvidenceStreamKeys prepares every response stream affected by an
// attempt, including the source proxy streams for server-side copy only.
func rateLimitEvidenceStreamKeys(
	metadata RateLimitAttemptMetadata,
	classification RateLimitClassificationContext,
) []rateLimitEvidenceKey {
	keys := make([]rateLimitEvidenceKey, 0, 10)
	appendSide := func(side RateLimitSide, endpoint, prefix, partitionPrefix string, provider RateLimitProvider) {
		if endpoint == "" {
			return
		}
		context := classification
		context.Side = side
		if provider != "" {
			context.Provider = provider
		}
		provider = context.Provider
		sideMetadata := metadata
		sideMetadata.Side = side
		sideMetadata.Prefix = prefix
		for _, dimension := range rateLimitObservationDimensions(sideMetadata, context, side) {
			key := RateLimitStreamKey{
				Endpoint:     endpoint,
				Side:         side,
				TrafficClass: metadata.TrafficClass,
				Path:         metadata.Path,
				Dimension:    dimension,
				Prefix:       rateLimitStreamPrefix(dimension, prefix, partitionPrefix),
			}
			duplicate := false
			for _, existing := range keys {
				if existing.stream == key {
					duplicate = true
					break
				}
			}
			if !duplicate {
				keys = append(keys, rateLimitEvidenceKey{stream: key, shard: rateLimitEvidenceShardIndex(key), provider: provider})
			}
		}
	}

	appendSide(metadata.Side, metadata.Endpoint, metadata.Prefix, metadata.PartitionPrefix, classification.Provider)
	// Must match ObserveRateLimitHTTPResponse: only server-side copy records
	// source-proxy samples, so only it may hold source streams in flight.
	if metadata.Path == RateLimitServerSideCopy && metadata.SourceEndpoint != "" {
		appendSide(RateLimitSource, metadata.SourceEndpoint, metadata.SourcePrefix, metadata.SourcePartitionPrefix, classification.SourceProvider)
	}
	return keys
}

// rateLimitEvidenceShardIndex assigns a stream key to its stable mutex shard.
func rateLimitEvidenceShardIndex(key RateLimitStreamKey) uint8 {
	hash := uint32(2166136261)
	for _, value := range [...]string{
		key.Endpoint,
		string(key.Side),
		string(key.TrafficClass),
		string(key.Path),
		string(key.Dimension),
		key.Prefix,
	} {
		for i := 0; i < len(value); i++ {
			hash ^= uint32(value[i])
			hash *= 16777619
		}
		hash ^= 0xff
		hash *= 16777619
	}
	return uint8(hash % rateLimitEvidenceShardCount)
}

// recordResponses batches samples by shard and adds outcomes to open windows.
func (c *rateLimitEvidenceCollector) recordResponses(samples []rateLimitResponseSample, at time.Time) {
	for i, sample := range samples {
		ref := sample.evidenceKey
		seen := false
		for j := 0; j < i; j++ {
			if samples[j].evidenceKey.shard == ref.shard {
				seen = true
				break
			}
		}
		if seen {
			continue
		}
		shard := &c.shards[ref.shard]
		if c.recordResponsesShared(shard, samples, ref.shard, at) {
			continue
		}
		shard.mu.Lock()
		for _, candidate := range samples {
			candidateRef := candidate.evidenceKey
			if candidateRef.shard != ref.shard {
				continue
			}
			stream := c.streamLocked(shard, candidateRef, at)
			if stream == nil {
				continue
			}
			c.closeExpiredWindowLocked(candidateRef.stream, stream, at)
			if stream.open == nil {
				stream.open = newRateLimitEvidenceWindow(candidateRef.stream, stream.provider, at)
			}
			stream.open.add(candidate.outcome)
		}
		shard.mu.Unlock()
	}
}

// maxSharedEvidenceBatch bounds the stack space used to stage a shared update.
const maxSharedEvidenceBatch = 16

// sharedStreamLocked returns the stream for ref when attempts can update it
// under the shard's read lock: it exists, has an open window that has not
// reached its closing boundary, and needs no provider update. Anything else
// needs the write lock.
func sharedStreamLocked(shard *rateLimitEvidenceShard, ref rateLimitEvidenceKey, at time.Time) *rateLimitEvidenceStream {
	stream := shard.streams[ref.stream]
	if stream == nil || stream.open == nil || (stream.provider == "" && ref.provider != "") {
		return nil
	}
	if rateLimitSecondStart(at).Sub(stream.open.startedAt) >= rateLimitEvidenceMaxWindow {
		return nil
	}
	return stream
}

// recordResponsesShared adds every sample of one shard under the read lock. It
// changes nothing and returns false unless all of them qualify, so the caller
// can redo the whole shard under the write lock.
func (c *rateLimitEvidenceCollector) recordResponsesShared(shard *rateLimitEvidenceShard, samples []rateLimitResponseSample, index uint8, at time.Time) bool {
	if len(samples) > maxSharedEvidenceBatch {
		return false
	}
	var windows [maxSharedEvidenceBatch]*rateLimitOpenWindow
	var outcomes [maxSharedEvidenceBatch]RateLimitOutcome
	n := 0
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	for _, sample := range samples {
		if sample.evidenceKey.shard != index {
			continue
		}
		stream := sharedStreamLocked(shard, sample.evidenceKey, at)
		if stream == nil {
			return false
		}
		windows[n], outcomes[n] = stream.open, sample.outcome
		n++
	}
	for i := 0; i < n; i++ {
		windows[i].add(outcomes[i])
	}
	return true
}

// recordAttemptStarted marks each prepared stream in flight; it locks each
// affected shard once for the batch.
func (c *rateLimitEvidenceCollector) recordAttemptStarted(keys []rateLimitEvidenceKey, at time.Time) {
	for i, ref := range keys {
		seen := false
		for j := 0; j < i; j++ {
			if keys[j].shard == ref.shard {
				seen = true
				break
			}
		}
		if seen {
			continue
		}
		shard := &c.shards[ref.shard]
		if c.recordAttemptStartedShared(shard, keys, ref.shard, at) {
			continue
		}
		shard.mu.Lock()
		for _, candidate := range keys {
			if candidate.shard != ref.shard {
				continue
			}
			stream := c.streamLocked(shard, candidate, at)
			if stream == nil {
				continue
			}
			c.closeExpiredWindowLocked(candidate.stream, stream, at)
			if stream.open == nil {
				stream.open = newRateLimitEvidenceWindow(candidate.stream, stream.provider, at)
			}
			stream.open.activity.Store(true)
			stream.inFlight.Add(1)
		}
		shard.mu.Unlock()
	}
}

// recordAttemptStartedShared is the read-lock form of the loop above; see
// recordResponsesShared.
func (c *rateLimitEvidenceCollector) recordAttemptStartedShared(shard *rateLimitEvidenceShard, keys []rateLimitEvidenceKey, index uint8, at time.Time) bool {
	if len(keys) > maxSharedEvidenceBatch {
		return false
	}
	var streams [maxSharedEvidenceBatch]*rateLimitEvidenceStream
	n := 0
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	for _, candidate := range keys {
		if candidate.shard != index {
			continue
		}
		stream := sharedStreamLocked(shard, candidate, at)
		if stream == nil {
			return false
		}
		streams[n] = stream
		n++
	}
	for i := 0; i < n; i++ {
		streams[i].open.activity.Store(true)
		streams[i].inFlight.Add(1)
	}
	return true
}

// recordAttemptFinished clears in-flight state for prepared streams, locking
// each affected shard once for the batch.
func (c *rateLimitEvidenceCollector) recordAttemptFinished(keys []rateLimitEvidenceKey, at time.Time) {
	for i, ref := range keys {
		seen := false
		for j := 0; j < i; j++ {
			if keys[j].shard == ref.shard {
				seen = true
				break
			}
		}
		if seen {
			continue
		}
		shard := &c.shards[ref.shard]
		if c.recordAttemptFinishedShared(shard, keys, ref.shard, at) {
			continue
		}
		shard.mu.Lock()
		for _, candidate := range keys {
			if candidate.shard != ref.shard {
				continue
			}
			stream := shard.streams[candidate.stream]
			if stream == nil || stream.inFlight.Load() == 0 {
				continue
			}
			c.closeExpiredWindowLocked(candidate.stream, stream, at)
			stream.inFlight.Add(-1)
		}
		shard.mu.Unlock()
	}
}

// recordAttemptFinishedShared decrements in-flight counts under the read lock
// unless a stream's window is due to close, which needs the write lock.
func (c *rateLimitEvidenceCollector) recordAttemptFinishedShared(shard *rateLimitEvidenceShard, keys []rateLimitEvidenceKey, index uint8, at time.Time) bool {
	if len(keys) > maxSharedEvidenceBatch {
		return false
	}
	var streams [maxSharedEvidenceBatch]*rateLimitEvidenceStream
	n := 0
	shard.mu.RLock()
	defer shard.mu.RUnlock()
	for _, candidate := range keys {
		if candidate.shard != index {
			continue
		}
		stream := shard.streams[candidate.stream]
		if stream == nil || stream.inFlight.Load() == 0 {
			continue
		}
		if stream.open != nil && rateLimitSecondStart(at).Sub(stream.open.startedAt) >= rateLimitEvidenceMaxWindow {
			return false
		}
		streams[n] = stream
		n++
	}
	for i := 0; i < n; i++ {
		// Never below zero: a concurrent finish may have taken the last one.
		for {
			current := streams[i].inFlight.Load()
			if current == 0 || streams[i].inFlight.CompareAndSwap(current, current-1) {
				break
			}
		}
	}
	return true
}

// streamLocked looks up or creates a stream while the caller holds shard.mu.
func (c *rateLimitEvidenceCollector) streamLocked(shard *rateLimitEvidenceShard, ref rateLimitEvidenceKey, at time.Time) *rateLimitEvidenceStream {
	if stream := shard.streams[ref.stream]; stream != nil {
		if stream.provider == "" && ref.provider != "" {
			stream.provider = ref.provider
			if stream.open != nil {
				stream.open.provider = ref.provider
			}
		}
		return stream
	}
	if !c.reserveStreamSlot() {
		c.pruneShardLocked(shard, at)
		if !c.reserveStreamSlot() {
			c.droppedObservations.Add(1)
			c.markEvidenceLoss(at.Add(rateLimitEvidenceRetention).UnixNano())
			return nil
		}
	}
	stream := &rateLimitEvidenceStream{provider: ref.provider}
	shard.streams[ref.stream] = stream
	return stream
}

// markEvidenceLoss extends the period during which missing samples forbid quiet.
func (c *rateLimitEvidenceCollector) markEvidenceLoss(until int64) {
	for {
		current := c.evidenceLossUntil.Load()
		if current >= until || c.evidenceLossUntil.CompareAndSwap(current, until) {
			return
		}
	}
}

// reserveStreamSlot atomically enforces the collector's global stream cap.
func (c *rateLimitEvidenceCollector) reserveStreamSlot() bool {
	for {
		count := c.streamCount.Load()
		if count >= maxRateLimitEvidenceStreams {
			return false
		}
		if c.streamCount.CompareAndSwap(count, count+1) {
			return true
		}
	}
}

// newRateLimitEvidenceWindow opens a stream window at the start of at's second.
func newRateLimitEvidenceWindow(key RateLimitStreamKey, provider RateLimitProvider, at time.Time) *rateLimitOpenWindow {
	return &rateLimitOpenWindow{stream: key, provider: provider, startedAt: rateLimitSecondStart(at)}
}

// closeExpiredWindowLocked closes a window at its five-second boundary when
// the caller holds the stream's shard write lock.
func (c *rateLimitEvidenceCollector) closeExpiredWindowLocked(key RateLimitStreamKey, stream *rateLimitEvidenceStream, now time.Time) {
	if stream.open != nil && rateLimitSecondStart(now).Sub(stream.open.startedAt) >= rateLimitEvidenceMaxWindow {
		c.closeWindowLocked(key, stream, stream.open.startedAt.Add(rateLimitEvidenceMaxWindow))
	}
}

// closeWindowLocked finalizes a window and starts a successor if work remains
// in flight; the caller must hold the stream's shard write lock, so no
// attempt is adding to the window.
func (c *rateLimitEvidenceCollector) closeWindowLocked(key RateLimitStreamKey, stream *rateLimitEvidenceStream, now time.Time) {
	if stream.open == nil {
		return
	}
	window := stream.open.snapshot()
	window.ClosedAt = now
	window.InFlightAtClose = stream.inFlight.Load()
	window.Sufficient = window.EligibleResponses >= rateLimitEvidenceMinResponses
	if window.Sufficient {
		ratio := float64(window.Throttles) / float64(window.EligibleResponses)
		window.Qualified = window.Throttles >= rateLimitEvidenceMinThrottles && ratio > rateLimitEvidenceMinRatio
		window.Quiet = !window.Qualified &&
			window.InFlightAtClose == 0 &&
			window.Unknown == 0 &&
			window.TransportFailures == 0
	}
	stream.closed = append(stream.closed, window)
	stream.open = nil
	if stream.inFlight.Load() > 0 {
		stream.open = newRateLimitEvidenceWindow(key, stream.provider, now)
		stream.open.activity.Store(true)
	}
}

// advanceWindows closes windows due at whole-second boundaries and prunes
// expired stream state.
func (c *rateLimitEvidenceCollector) advanceWindows(now time.Time) {
	boundary := rateLimitSecondStart(now)
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		for key, stream := range shard.streams {
			if stream.open != nil &&
				boundary.After(stream.open.startedAt) &&
				(stream.open.eligible.Load() >= rateLimitEvidenceMinResponses ||
					boundary.Sub(stream.open.startedAt) >= rateLimitEvidenceMaxWindow) {
				closedAt := boundary
				if boundary.Sub(stream.open.startedAt) >= rateLimitEvidenceMaxWindow {
					closedAt = stream.open.startedAt.Add(rateLimitEvidenceMaxWindow)
				}
				c.closeWindowLocked(key, stream, closedAt)
			}
			c.pruneStreamLocked(shard, key, stream, now)
		}
		shard.mu.Unlock()
	}
	lossUntil := c.evidenceLossUntil.Load()
	if lossUntil != 0 && now.UnixNano() > lossUntil {
		c.evidenceLossUntil.CompareAndSwap(lossUntil, 0)
	}
}

// snapshot copies all shard state while holding the shard locks in index order.
func (c *rateLimitEvidenceCollector) snapshot(now time.Time) RateLimitEvidenceSnapshot {
	evidenceLossUntil := c.evidenceLossUntil.Load()
	snapshot := RateLimitEvidenceSnapshot{
		DroppedObservations: c.droppedObservations.Load(),
		EvidenceLossUntil:   time.Unix(0, evidenceLossUntil),
		EvidenceLossActive:  evidenceLossUntil != 0 && !now.After(time.Unix(0, evidenceLossUntil)),
	}
	if evidenceLossUntil == 0 {
		snapshot.EvidenceLossUntil = time.Time{}
	}
	for i := range c.shards {
		c.shards[i].mu.Lock()
	}
	for i := range c.shards {
		shard := &c.shards[i]
		for _, stream := range shard.streams {
			snapshot.ClosedPools = append(snapshot.ClosedPools, stream.closed...)
			if stream.open != nil {
				open := stream.open.snapshot()
				open.InFlightAtClose = stream.inFlight.Load()
				snapshot.OpenPools = append(snapshot.OpenPools, open)
			}
		}
	}
	for i := len(c.shards) - 1; i >= 0; i-- {
		c.shards[i].mu.Unlock()
	}
	sort.Slice(snapshot.ClosedPools, func(i, j int) bool {
		return rateLimitEvidenceWindowLess(snapshot.ClosedPools[i], snapshot.ClosedPools[j])
	})
	sort.Slice(snapshot.OpenPools, func(i, j int) bool {
		return rateLimitEvidenceWindowLess(snapshot.OpenPools[i], snapshot.OpenPools[j])
	})
	if snapshot.EvidenceLossActive {
		for i := range snapshot.ClosedPools {
			snapshot.ClosedPools[i].Quiet = false
		}
	}
	return snapshot
}

// pruneShardLocked expires old stream windows while the caller holds shard.mu.
func (c *rateLimitEvidenceCollector) pruneShardLocked(shard *rateLimitEvidenceShard, now time.Time) {
	for key, stream := range shard.streams {
		c.pruneStreamLocked(shard, key, stream, now)
	}
}

// pruneStreamLocked removes expired windows and empty streams under shard.mu.
func (c *rateLimitEvidenceCollector) pruneStreamLocked(shard *rateLimitEvidenceShard, key RateLimitStreamKey, stream *rateLimitEvidenceStream, now time.Time) {
	cutoff := now.Add(-rateLimitEvidenceRetention)
	kept := stream.closed[:0]
	for _, window := range stream.closed {
		if !window.ClosedAt.Before(cutoff) {
			kept = append(kept, window)
		}
	}
	if len(kept) > maxRateLimitEvidenceWindows {
		kept = kept[len(kept)-maxRateLimitEvidenceWindows:]
	}
	stream.closed = kept
	if stream.open == nil && stream.inFlight.Load() == 0 && len(stream.closed) == 0 {
		delete(shard.streams, key)
		c.streamCount.Add(-1)
	}
}

// rateLimitEvidenceWindowLess orders snapshots deterministically by stream and time.
func rateLimitEvidenceWindowLess(left, right RateLimitEvidenceWindow) bool {
	if left.Stream.Endpoint != right.Stream.Endpoint {
		return left.Stream.Endpoint < right.Stream.Endpoint
	}
	if left.Stream.Side != right.Stream.Side {
		return left.Stream.Side < right.Stream.Side
	}
	if left.Stream.TrafficClass != right.Stream.TrafficClass {
		return left.Stream.TrafficClass < right.Stream.TrafficClass
	}
	if left.Stream.Path != right.Stream.Path {
		return left.Stream.Path < right.Stream.Path
	}
	if left.Stream.Dimension != right.Stream.Dimension {
		return left.Stream.Dimension < right.Stream.Dimension
	}
	if left.Stream.Prefix != right.Stream.Prefix {
		return left.Stream.Prefix < right.Stream.Prefix
	}
	return left.StartedAt.Before(right.StartedAt)
}

// startRateLimitEvidenceTicker advances evidence and work history until ctx
// ends and, when adaptive control is enabled, runs one controller step per tick.
func (a *RateLimitAccounting) startRateLimitEvidenceTicker(ctx context.Context) {
	if a == nil || a.evidence == nil || ctx == nil || ctx.Done() == nil {
		return
	}
	a.evidenceTickerOnce.Do(func() {
		go func() {
			lastGoodputLog := time.Now()
			previousGoodput := make(map[rateLimitGoodputKey]uint64)
			a.advanceRateLimitWork(lastGoodputLog)
			ticker := time.NewTicker(rateLimitEvidenceTickInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case now := <-ticker.C:
					a.advanceRateLimitWork(now)
					a.evidence.advanceWindows(now)
					a.releaseIdlePartitionPrefixes(now)
					a.adaptive.tick(a, now)
					if now.Sub(lastGoodputLog) >= rateLimitGoodputLogInterval {
						a.logRateLimitGoodput(lastGoodputLog, now, previousGoodput)
						lastGoodputLog = now
					}
				}
			}
		}()
	})
}
