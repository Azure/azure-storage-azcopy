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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	rateLimitWorkHistorySeconds = 32
	maxRateLimitWorkStreams     = maxRateLimitEvidenceStreams
	rateLimitGoodputLogInterval = 30 * time.Second
)

type rateLimitGoodputKey struct {
	endpoint string
	side     RateLimitSide
	provider RateLimitProvider
	path     RateLimitPath
	unit     string
	proxy    bool
}

// These diagnostic counters are separate from controller work: source-proxy
// bytes must not be added to the bandwidth controller's target-byte goodput.
func (a *RateLimitAccounting) recordRateLimitGoodput(metadata RateLimitAttemptMetadata, classification RateLimitClassificationContext, outcome RateLimitOutcome) {
	if outcome != RateLimitOutcomeSuccess || metadata.TrafficClass != RateLimitCopy || classification.Provider == RateLimitProviderAzureFiles {
		return
	}
	key := rateLimitGoodputKey{
		endpoint: metadata.Endpoint, side: metadata.Side,
		provider: classification.Provider, path: metadata.Path, unit: "B/s",
	}
	var units uint64
	switch {
	case metadata.Side == RateLimitSource && classification.Provider == RateLimitProviderS3 && metadata.Operation == "GetObject":
		// A GET response does not imply its streaming body was fully consumed.
		key.unit = "requests/s"
		units = 1
	case metadata.Side == RateLimitTarget && metadata.Bytes > 0:
		units = uint64(metadata.Bytes)
	default:
		return
	}
	a.goodput.get(key).Add(units)
	if metadata.Side == RateLimitTarget && metadata.Path == RateLimitServerSideCopy && metadata.SourceEndpoint != "" {
		key.endpoint, key.side, key.proxy = metadata.SourceEndpoint, RateLimitSource, true
		if classification.SourceProvider != "" {
			key.provider = classification.SourceProvider
		}
		a.goodput.get(key).Add(units)
	}
}

func (a *RateLimitAccounting) logRateLimitGoodput(start, end time.Time, previous map[rateLimitGoodputKey]uint64) {
	logger := AzcopyCurrentJobLogger
	debug := logger != nil && logger.ShouldLog(LogDebug)
	seconds := end.Sub(start).Seconds()
	a.goodput.each(func(key rateLimitGoodputKey, total *atomic.Uint64) {
		current := total.Load()
		delta := current - previous[key]
		previous[key] = current
		if !debug || delta == 0 {
			return
		}
		direction, measurement := "ingress", "response"
		if key.side == RateLimitSource {
			direction = "egress"
		}
		if key.proxy {
			measurement = "server_side_proxy"
		}
		logger.Log(LogDebug, fmt.Sprintf("[ratelimit] goodput endpoint=%s side=%s direction=%s provider=%s path=%s measurement=%s interval=%.3fs goodput=%.3f unit=%s",
			key.endpoint, key.side, direction, key.provider, key.path, measurement, seconds, float64(delta)/seconds, key.unit))
	})
}

type rateLimitWorkSlot struct {
	second int64
	counts RateLimitWorkCounts
}

type rateLimitWorkSeries struct {
	// mu serializes concurrent recordShared calls; every other access holds
	// the history's write lock.
	mu       sync.Mutex
	slots    [rateLimitWorkHistorySeconds]rateLimitWorkSlot
	lastSeen int64
}

// rateLimitWorkHistory keeps recent per-key totals; RateLimitAccounting.workMu
// protects every field in this structure. recordShared may run concurrently
// under the read lock; every other method needs the write lock.
type rateLimitWorkHistory struct {
	bucketSeconds [rateLimitWorkHistorySeconds]int64
	initialized   [rateLimitWorkHistorySeconds]bool
	latestSecond  int64
	firstSecond   int64
	hasHistory    bool
	streams       map[RateLimitWorkKey]*rateLimitWorkSeries
	lossFrom      int64
	lossUntil     int64
	hasLoss       bool
	dropped       uint64
}

// rateLimitWorkDelta is one attempt's offered and successful work for a key.
type rateLimitWorkDelta struct {
	key     RateLimitWorkKey
	offered uint64
	goodput uint64
}

// RateLimitWorkRate contains work rates over a requested whole-second interval.
type RateLimitWorkRate struct {
	OfferedUnitsPerSecond float64
	GoodputUnitsPerSecond float64
}

// RateLimitWorkRateSnapshot is a per-key view of offered work and goodput.
// Incomplete snapshots must not be interpreted as zero-load intervals.
type RateLimitWorkRateSnapshot struct {
	Start          time.Time
	End            time.Time
	Complete       bool
	DroppedUpdates uint64
	Rates          map[RateLimitWorkKey]RateLimitWorkRate
}

// newRateLimitWorkHistory creates an empty bounded work history.
func newRateLimitWorkHistory() rateLimitWorkHistory {
	return rateLimitWorkHistory{streams: make(map[RateLimitWorkKey]*rateLimitWorkSeries)}
}

// rateLimitAttemptWork maps one observed attempt to the controller units it
// contributes, excluding server-side source proxies and Azure Files work.
// Blob copy attempts with a partition prefix also contribute one request of
// prefix work per side, which the hot-prefix controllers measure and pace.
func rateLimitAttemptWork(
	metadata RateLimitAttemptMetadata,
	classification RateLimitClassificationContext,
	outcome RateLimitOutcome,
) ([4]rateLimitWorkDelta, int) {
	var deltas [4]rateLimitWorkDelta
	count := 0
	if classification.Provider == RateLimitProviderAzureFiles {
		return deltas, count
	}

	key := RateLimitWorkKey{
		Endpoint:     metadata.Endpoint,
		Side:         metadata.Side,
		TrafficClass: metadata.TrafficClass,
		Path:         metadata.Path,
		Prefix:       metadata.Prefix,
	}
	goodput := uint64(0)
	if outcome == RateLimitOutcomeSuccess {
		goodput = 1
	}

	if metadata.Side == RateLimitSource && classification.Provider == RateLimitProviderS3 {
		key.Dimension = RateLimitWorkRequests
		deltas[count] = rateLimitWorkDelta{key: key, offered: 1, goodput: goodput}
		return deltas, count + 1
	}

	if metadata.TrafficClass == RateLimitEnumeration {
		if metadata.Ops > 0 {
			key.Dimension = RateLimitWorkOps
			deltas[count] = rateLimitWorkDelta{
				key: key, offered: uint64(metadata.Ops), goodput: uint64(metadata.Ops) * goodput,
			}
			count++
		}
		return deltas, count
	}

	if metadata.Side == RateLimitTarget && metadata.TrafficClass == RateLimitCopy {
		if metadata.Bytes > 0 {
			key.Dimension = RateLimitWorkBandwidth
			deltas[count] = rateLimitWorkDelta{
				key: key, offered: uint64(metadata.Bytes), goodput: uint64(metadata.Bytes) * goodput,
			}
			count++
		}
		if metadata.Ops > 0 {
			key.Dimension = RateLimitWorkOps
			deltas[count] = rateLimitWorkDelta{
				key: key, offered: uint64(metadata.Ops), goodput: uint64(metadata.Ops) * goodput,
			}
			count++
		}
		count = appendRateLimitPrefixWork(&deltas, count, metadata, metadata.Endpoint, RateLimitTarget, metadata.PartitionPrefix, goodput)
		if metadata.Path == RateLimitServerSideCopy {
			count = appendRateLimitPrefixWork(&deltas, count, metadata, metadata.SourceEndpoint, RateLimitSource, metadata.SourcePartitionPrefix, goodput)
		}
	}
	return deltas, count
}

// appendRateLimitPrefixWork adds one request of prefix work for a tracked
// partition prefix; empty and overflow prefixes contribute nothing.
func appendRateLimitPrefixWork(
	deltas *[4]rateLimitWorkDelta,
	count int,
	metadata RateLimitAttemptMetadata,
	endpoint string,
	side RateLimitSide,
	prefix string,
	goodput uint64,
) int {
	if endpoint == "" || prefix == "" || prefix == rateLimitOverflowPartitionPrefix {
		return count
	}
	deltas[count] = rateLimitWorkDelta{
		key: RateLimitWorkKey{
			Endpoint:     endpoint,
			Side:         side,
			TrafficClass: metadata.TrafficClass,
			Path:         metadata.Path,
			Dimension:    RateLimitWorkPrefix,
			Prefix:       prefix,
		},
		offered: 1,
		goodput: goodput,
	}
	return count + 1
}

// advance marks elapsed whole-second buckets through now, reusing expired slots.
func (h *rateLimitWorkHistory) advance(now time.Time) {
	target := now.Unix()
	if !h.hasHistory {
		h.hasHistory = true
		h.latestSecond = target
		h.firstSecond = target
		h.setBucket(target)
		return
	}
	if target <= h.latestSecond {
		return
	}

	first := h.latestSecond + 1
	if target-first >= rateLimitWorkHistorySeconds {
		first = target - rateLimitWorkHistorySeconds + 1
	}
	for second := first; second <= target; second++ {
		h.setBucket(second)
	}
	h.latestSecond = target
	if h.latestSecond-h.firstSecond >= rateLimitWorkHistorySeconds {
		h.firstSecond = h.latestSecond - rateLimitWorkHistorySeconds + 1
	}
}

// setBucket marks the ring slot that represents second as initialized.
func (h *rateLimitWorkHistory) setBucket(second int64) {
	index := second % rateLimitWorkHistorySeconds
	if index < 0 {
		index += rateLimitWorkHistorySeconds
	}
	h.bucketSeconds[index] = second
	h.initialized[index] = true
}

// record adds attempt units to their completion second or marks the interval
// incomplete if its bucket or per-key history cannot be retained.
func (h *rateLimitWorkHistory) record(key RateLimitWorkKey, offered, goodput uint64, at time.Time) {
	second := at.Unix()
	h.advance(at)
	if !h.hasHistory || second < h.firstSecond || second > h.latestSecond {
		h.recordDrop(second)
		return
	}
	if !h.bucketMatches(second) {
		h.recordDrop(second)
		return
	}
	series := h.streams[key]
	if series == nil {
		h.pruneStreams()
		if len(h.streams) >= maxRateLimitWorkStreams {
			h.recordDrop(second)
			return
		}
		series = &rateLimitWorkSeries{}
		h.streams[key] = series
	}
	index := second % rateLimitWorkHistorySeconds
	if index < 0 {
		index += rateLimitWorkHistorySeconds
	}
	slot := &series.slots[index]
	if slot.second != second {
		slot.second = second
		slot.counts = RateLimitWorkCounts{}
	}
	slot.counts.OfferedUnits += offered
	slot.counts.GoodputUnits += goodput
	series.lastSeen = second
}

// recordWorkHistory adds work to the history. In steady state the second's
// bucket and the key's series already exist, so the attempt takes only the
// read lock; otherwise it falls back to the exclusive path.
func (a *RateLimitAccounting) recordWorkHistory(key RateLimitWorkKey, offered, goodput uint64, at time.Time) {
	a.workMu.RLock()
	recorded := a.workHistory.recordShared(key, offered, goodput, at)
	a.workMu.RUnlock()
	if recorded {
		return
	}
	a.workMu.Lock()
	a.workHistory.record(key, offered, goodput, at)
	a.workMu.Unlock()
}

// recordShared adds attempt units when no history state needs to change: the
// second is retained, its bucket exists, and the key already has a series. It
// must run under the history's read lock and reports false when the caller
// must use record under the write lock.
func (h *rateLimitWorkHistory) recordShared(key RateLimitWorkKey, offered, goodput uint64, at time.Time) bool {
	second := at.Unix()
	if !h.hasHistory || second < h.firstSecond || second > h.latestSecond || !h.bucketMatches(second) {
		return false
	}
	series := h.streams[key]
	if series == nil {
		return false
	}
	index := second % rateLimitWorkHistorySeconds
	if index < 0 {
		index += rateLimitWorkHistorySeconds
	}
	series.mu.Lock()
	slot := &series.slots[index]
	if slot.second != second {
		slot.second = second
		slot.counts = RateLimitWorkCounts{}
	}
	slot.counts.OfferedUnits += offered
	slot.counts.GoodputUnits += goodput
	series.lastSeen = second
	series.mu.Unlock()
	return true
}

// recordDrop records a history gap that invalidates queries covering that time.
func (h *rateLimitWorkHistory) recordDrop(second int64) {
	h.dropped++
	until := second + rateLimitWorkHistorySeconds
	if h.lossUntil < until {
		h.lossUntil = until
	}
	if !h.hasLoss || second < h.lossFrom {
		h.lossFrom = second
	}
	h.hasLoss = true
}

// pruneStreams removes per-key series whose entire retained history has expired.
func (h *rateLimitWorkHistory) pruneStreams() {
	cutoff := h.latestSecond - rateLimitWorkHistorySeconds + 1
	for key, series := range h.streams {
		if series.lastSeen < cutoff {
			delete(h.streams, key)
		}
	}
}

// bucketMatches reports whether the ring still contains the requested second.
func (h *rateLimitWorkHistory) bucketMatches(second int64) bool {
	index := second % rateLimitWorkHistorySeconds
	if index < 0 {
		index += rateLimitWorkHistorySeconds
	}
	return h.initialized[index] && h.bucketSeconds[index] == second
}

// snapshot aggregates each key over [start, end) and reports whether all seconds
// are covered by retained, loss-free history.
func (h *rateLimitWorkHistory) snapshot(start, end time.Time) (RateLimitWorkRateSnapshot, error) {
	startSecond := start.Unix()
	endSecond := end.Unix()
	if start.Nanosecond() != 0 || end.Nanosecond() != 0 {
		return RateLimitWorkRateSnapshot{}, errors.New("rate-limit work interval must use whole-second boundaries")
	}
	if endSecond <= startSecond {
		return RateLimitWorkRateSnapshot{}, errors.New("rate-limit work interval end must be after start")
	}
	if endSecond-startSecond > rateLimitWorkHistorySeconds {
		return RateLimitWorkRateSnapshot{}, fmt.Errorf("rate-limit work interval exceeds %d-second retention", rateLimitWorkHistorySeconds)
	}

	snapshot := RateLimitWorkRateSnapshot{
		Start:          start,
		End:            end,
		Complete:       h.covers(startSecond, endSecond),
		DroppedUpdates: h.dropped,
		Rates:          make(map[RateLimitWorkKey]RateLimitWorkRate),
	}

	seconds := float64(endSecond - startSecond)
	for key, series := range h.streams {
		counts := series.sum(startSecond, endSecond)
		if counts.OfferedUnits != 0 || counts.GoodputUnits != 0 {
			snapshot.Rates[key] = RateLimitWorkRate{
				OfferedUnitsPerSecond: float64(counts.OfferedUnits) / seconds,
				GoodputUnitsPerSecond: float64(counts.GoodputUnits) / seconds,
			}
		}
	}
	return snapshot, nil
}

// covers reports whether every second in [startSecond, endSecond) is held by
// retained, loss-free history.
func (h *rateLimitWorkHistory) covers(startSecond, endSecond int64) bool {
	if !h.hasHistory || startSecond < h.firstSecond || endSecond-1 > h.latestSecond {
		return false
	}
	for second := startSecond; second < endSecond; second++ {
		if !h.bucketMatches(second) {
			return false
		}
	}
	return !(h.hasLoss && h.lossFrom < endSecond && h.lossUntil > startSecond)
}

// sum totals one key's work over [startSecond, endSecond).
func (s *rateLimitWorkSeries) sum(startSecond, endSecond int64) RateLimitWorkCounts {
	var counts RateLimitWorkCounts
	for second := startSecond; second < endSecond; second++ {
		index := second % rateLimitWorkHistorySeconds
		if index < 0 {
			index += rateLimitWorkHistorySeconds
		}
		slot := &s.slots[index]
		if slot.second == second {
			counts.OfferedUnits += slot.counts.OfferedUnits
			counts.GoodputUnits += slot.counts.GoodputUnits
		}
	}
	return counts
}

// RateLimitWorkRates returns work rates for a whole-second interval. The
// accounting history is advanced to now before taking the snapshot.
func (a *RateLimitAccounting) RateLimitWorkRates(start, end time.Time) (RateLimitWorkRateSnapshot, error) {
	return a.RateLimitWorkRatesAt(start, end, time.Now())
}

// RateLimitWorkRatesAt returns rates using now to advance empty buckets. It
// allows deterministic callers to query intervals with an explicit clock.
func (a *RateLimitAccounting) RateLimitWorkRatesAt(start, end, now time.Time) (RateLimitWorkRateSnapshot, error) {
	if a == nil {
		return RateLimitWorkRateSnapshot{}, errors.New("rate-limit accounting is nil")
	}
	a.workMu.Lock()
	defer a.workMu.Unlock()
	a.workHistory.advance(now)
	return a.workHistory.snapshot(start, end)
}

// measureRateLimitWork sums offered and goodput rates over [start, end) for
// the keys selected by owns, without building a per-key snapshot. complete is
// false when the history cannot prove full coverage of the interval, exactly as
// RateLimitWorkRateSnapshot.Complete.
func (a *RateLimitAccounting) measureRateLimitWork(start, end, now time.Time, owns func(RateLimitWorkKey) bool) (offered, goodput float64, complete bool, err error) {
	if a == nil {
		return 0, 0, false, errors.New("rate-limit accounting is nil")
	}
	startSecond, endSecond := start.Unix(), end.Unix()
	if start.Nanosecond() != 0 || end.Nanosecond() != 0 {
		return 0, 0, false, errors.New("rate-limit work interval must use whole-second boundaries")
	}
	if endSecond <= startSecond {
		return 0, 0, false, errors.New("rate-limit work interval end must be after start")
	}
	if endSecond-startSecond > rateLimitWorkHistorySeconds {
		return 0, 0, false, fmt.Errorf("rate-limit work interval exceeds %d-second retention", rateLimitWorkHistorySeconds)
	}

	a.workMu.Lock()
	defer a.workMu.Unlock()
	a.workHistory.advance(now)
	if !a.workHistory.covers(startSecond, endSecond) {
		return 0, 0, false, nil
	}
	var total RateLimitWorkCounts
	for key, series := range a.workHistory.streams {
		if !owns(key) {
			continue
		}
		counts := series.sum(startSecond, endSecond)
		total.OfferedUnits += counts.OfferedUnits
		total.GoodputUnits += counts.GoodputUnits
	}
	seconds := float64(endSecond - startSecond)
	return float64(total.OfferedUnits) / seconds, float64(total.GoodputUnits) / seconds, true, nil
}

// rateLimitSecondStart rounds at down to its UTC whole-second boundary.
func rateLimitSecondStart(at time.Time) time.Time {
	return time.Unix(at.Unix(), 0).UTC()
}
