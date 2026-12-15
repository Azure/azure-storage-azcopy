// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

package ratelimitsim_test

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/common"
	"github.com/Azure/azure-storage-azcopy/v10/internal/ratelimitsim"
)

// These tests run the shipped azcopy binary; the storage service is the only
// stub. They take real time (SDK retry back-off starts at 1 s), so they only
// run when AZCOPY_RATELIMITSIM=1.

const (
	srcHost = "simsrc.blob.test"
	dstHost = "simdst.blob.test"
	fakeSAS = "?sv=2023-11-03&sr=c&sp=racwl&sig=ratelimitsim"
)

var azcopyBinary string

func TestMain(m *testing.M) {
	if os.Getenv("AZCOPY_RATELIMITSIM") != "1" {
		os.Exit(m.Run())
	}
	dir, err := os.MkdirTemp("", "ratelimitsim-bin")
	if err != nil {
		panic(err)
	}
	azcopyBinary = os.Getenv("AZCOPY_RATELIMITSIM_BINARY")
	if azcopyBinary == "" {
		azcopyBinary = filepath.Join(dir, "azcopy")
		if runtime.GOOS == "windows" {
			azcopyBinary += ".exe"
		}
		build := exec.Command("go", "build", "-o", azcopyBinary, ".")
		build.Dir = filepath.Join("..", "..")
		build.Stdout, build.Stderr = os.Stdout, os.Stderr
		if err := build.Run(); err != nil {
			panic(fmt.Sprintf("building azcopy: %v", err))
		}
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

const (
	matrixOpsLimit               = 18
	matrixTighterOps             = 12
	smallBlobSize                = 1 << 10
	fineBlobSize                 = 1 << 20
	largeBlobSize                = 8 << 20
	largeByteLimit               = 32 << 20
	matrixByteLimit        int64 = int64(matrixOpsLimit) * int64(1200*smallBlobSize+300*largeBlobSize) / 1500
	matrixTighterByteLimit       = matrixByteLimit * matrixTighterOps / matrixOpsLimit
	largeTighterByteLimit        = largeByteLimit / 2
)

var (
	smallBlobSet = []ratelimitsim.BlobSet{{Count: 1200, Size: smallBlobSize}}
	fineBlobSet  = []ratelimitsim.BlobSet{{Count: 600, Size: fineBlobSize}}
	largeBlobSet = []ratelimitsim.BlobSet{{Count: 300, Size: largeBlobSize}}
	mixedBlobSet = []ratelimitsim.BlobSet{
		{Count: 1200, Size: smallBlobSize},
		{Count: 300, Size: largeBlobSize},
	}
)

type throttleScenario struct {
	name               string
	rules              []ratelimitsim.Rule
	sets               []ratelimitsim.BlobSet
	wantSide           common.RateLimitSide
	wantAnyDim         []string
	allowedAfter       []string
	checkOfferedPacing bool
	// checkLength enables AzCopy's post-copy destination length check, which
	// adds one destination GetBlobProperties per blob to the paced ops.
	checkLength bool
}

func throttleMatrix() []throttleScenario {
	l, tightOps := matrixOpsLimit, matrixTighterOps
	b, tightBytes := matrixByteLimit, matrixTighterByteLimit
	largeB, largeTightBytes := int64(largeByteLimit), int64(largeTighterByteLimit)
	return []throttleScenario{
		{
			name:  "01_SourceTPS",
			rules: []ratelimitsim.Rule{ratelimitsim.OpsThrottle(srcHost, l)},
			sets:  smallBlobSet, wantSide: common.RateLimitSource, wantAnyDim: []string{"ops"},
			allowedAfter: []string{"src-ops"}, checkOfferedPacing: true,
		},
		{
			name:  "02_SourceEgress",
			rules: []ratelimitsim.Rule{ratelimitsim.EgressThrottle(srcHost, largeB)},
			sets:  largeBlobSet, wantSide: common.RateLimitSource, wantAnyDim: []string{"bandwidth"},
			allowedAfter: []string{"src-egress"},
		},
		{
			name: "03_SourceTPSAndEgress",
			rules: []ratelimitsim.Rule{
				ratelimitsim.OpsThrottle(srcHost, l), ratelimitsim.EgressThrottle(srcHost, b),
			},
			sets: mixedBlobSet, wantSide: common.RateLimitSource, wantAnyDim: []string{"ops", "bandwidth"},
			allowedAfter: []string{"src-ops", "src-egress"},
		},
		{
			name:  "04_TargetTPS",
			rules: []ratelimitsim.Rule{ratelimitsim.OpsThrottle(dstHost, l)},
			sets:  smallBlobSet, wantSide: common.RateLimitTarget, wantAnyDim: []string{"ops"},
			allowedAfter: []string{"dst-ops"}, checkOfferedPacing: true,
		},
		{
			name:  "05_TargetIngress",
			rules: []ratelimitsim.Rule{ratelimitsim.IngressThrottle(dstHost, largeB)},
			sets:  largeBlobSet, wantSide: common.RateLimitTarget, wantAnyDim: []string{"bandwidth"},
			allowedAfter: []string{"dst-ingress"},
		},
		{
			name: "06_TargetTPSAndIngress",
			rules: []ratelimitsim.Rule{
				ratelimitsim.OpsThrottle(dstHost, l), ratelimitsim.IngressThrottle(dstHost, b),
			},
			sets: mixedBlobSet, wantSide: common.RateLimitTarget, wantAnyDim: []string{"ops", "bandwidth"},
			allowedAfter: []string{"dst-ops", "dst-ingress"},
		},
		{
			name: "07_SourceLimitsTighter",
			rules: []ratelimitsim.Rule{
				ratelimitsim.OpsThrottle(srcHost, tightOps), ratelimitsim.EgressThrottle(srcHost, tightBytes),
				ratelimitsim.OpsThrottle(dstHost, l), ratelimitsim.IngressThrottle(dstHost, b),
			},
			sets: mixedBlobSet, wantSide: common.RateLimitSource, wantAnyDim: []string{"ops", "bandwidth"},
			allowedAfter: []string{"src-ops", "src-egress"},
		},
		{
			name: "08_TargetLimitsTighter",
			rules: []ratelimitsim.Rule{
				ratelimitsim.OpsThrottle(srcHost, l), ratelimitsim.EgressThrottle(srcHost, b),
				ratelimitsim.OpsThrottle(dstHost, tightOps), ratelimitsim.IngressThrottle(dstHost, tightBytes),
			},
			sets: mixedBlobSet, wantSide: common.RateLimitTarget, wantAnyDim: []string{"ops", "bandwidth"},
			allowedAfter: []string{"dst-ops", "dst-ingress"},
		},
		{
			name: "09_SourceTPSTighter",
			rules: []ratelimitsim.Rule{
				ratelimitsim.OpsThrottle(srcHost, tightOps), ratelimitsim.OpsThrottle(dstHost, l),
			},
			sets: smallBlobSet, wantSide: common.RateLimitSource, wantAnyDim: []string{"ops"},
			allowedAfter: []string{"src-ops"},
		},
		{
			name: "10_TargetTPSTighter",
			rules: []ratelimitsim.Rule{
				ratelimitsim.OpsThrottle(srcHost, l), ratelimitsim.OpsThrottle(dstHost, tightOps),
			},
			sets: smallBlobSet, wantSide: common.RateLimitTarget, wantAnyDim: []string{"ops"},
			allowedAfter: []string{"dst-ops"},
		},
		{
			name: "11_SourceEgressTighter",
			rules: []ratelimitsim.Rule{
				ratelimitsim.EgressThrottle(srcHost, largeTightBytes), ratelimitsim.IngressThrottle(dstHost, largeB),
			},
			sets: fineBlobSet, wantSide: common.RateLimitSource, wantAnyDim: []string{"bandwidth"},
			allowedAfter: []string{"src-egress"}, checkOfferedPacing: true,
		},
		{
			name: "12_TargetIngressTighter",
			rules: []ratelimitsim.Rule{
				ratelimitsim.EgressThrottle(srcHost, largeB), ratelimitsim.IngressThrottle(dstHost, largeTightBytes),
			},
			sets: fineBlobSet, wantSide: common.RateLimitTarget, wantAnyDim: []string{"bandwidth"},
			allowedAfter: []string{"dst-ingress"}, checkOfferedPacing: true,
		},
		{
			name:  "13_TargetTPSWithLengthCheck",
			rules: []ratelimitsim.Rule{ratelimitsim.OpsThrottle(dstHost, l)},
			sets:  smallBlobSet, wantSide: common.RateLimitTarget, wantAnyDim: []string{"ops"},
			allowedAfter: []string{"dst-ops"}, checkOfferedPacing: true, checkLength: true,
		},
	}
}

func TestThrottleMatrix(t *testing.T) {
	if os.Getenv("AZCOPY_RATELIMITSIM") != "1" {
		t.Skip("set AZCOPY_RATELIMITSIM=1 to run the AzCopy throttle matrix")
	}

	for _, scenario := range throttleMatrix() {
		scenario := scenario
		t.Run(scenario.name, func(t *testing.T) {
			runThrottleScenario(t, scenario)
		})
	}
}

type transferRates struct {
	attempts, successes, throttles int
	bytes                          int64
	seconds                        float64
}

func (r transferRates) opsPerSecond() float64 {
	return float64(r.successes) / r.seconds
}

func (r transferRates) bytesPerSecond() float64 {
	return float64(r.bytes) / r.seconds
}

func (r transferRates) throttleRatio() float64 {
	if r.attempts == 0 {
		return 0
	}
	return float64(r.throttles) / float64(r.attempts)
}

func runThrottleScenario(t *testing.T, scenario throttleScenario) {
	t.Helper()
	svc := ratelimitsim.New(scenario.rules...)
	var expectedBlobs int
	var totalBytes, maxBlobSize int64
	for _, set := range scenario.sets {
		expectedBlobs += set.Count
		totalBytes += int64(set.Count) * set.Size
		maxBlobSize = max(maxBlobSize, set.Size)
	}
	if err := svc.AddBlobSet(srcHost, "data", "mix", scenario.sets...); err != nil {
		t.Fatalf("seed source blobs: %v", err)
	}
	svc.AddHost(dstHost)
	proxy := svc.Start()
	defer svc.Close()

	var extraArgs []string
	opsPerBlob := 1.0
	if scenario.checkLength {
		extraArgs = append(extraArgs, "--check-length=true")
		opsPerBlob = 2
	}
	jobLog := run(t, proxy, "enforce", extraArgs...)
	ledger := svc.Ledger()
	if got := svc.BlobCount(dstHost, "data"); got != expectedBlobs {
		t.Fatalf("destination has %d blobs, want %d", got, expectedBlobs)
	}

	tripAt, tripLine, ok := logEvent(jobLog, " trip ")
	if !ok {
		t.Fatalf("controller never tripped; [ratelimit] lines:\n%s\nservice ledger:\n%s\nthrottled by rule:\n%s",
			grepLines(jobLog, "[ratelimit]"), ratelimitsim.Summarize(ledger), throttleLedgerSummary(ledger))
	}
	t.Logf("first trip: %s", tripLine)
	trips := matrixTripLines(jobLog)
	if !hasExpectedTrip(trips, scenario.wantSide, scenario.wantAnyDim) {
		t.Fatalf("no expected %s trip with dimension in %v:\n%s",
			scenario.wantSide, scenario.wantAnyDim, strings.Join(trips, "\n"))
	}
	t.Logf("controller trips:\n%s", strings.Join(trips, "\n"))

	dataEntries := transferEntries(ledger)
	if len(dataEntries) < expectedBlobs {
		t.Fatalf("only %d data requests recorded for %d blobs", len(dataEntries), expectedBlobs)
	}
	lastData := dataEntries[len(dataEntries)-1].Time
	settleAt := tripAt.Add(10 * time.Second)
	if !lastData.After(settleAt) {
		t.Fatalf("only %.1fs of transfer remained after first controller trip; need more sustained data",
			lastData.Sub(tripAt).Seconds())
	}
	// Paced entries are every request drawing on the throttled limits: copy
	// writes plus, when enabled, the destination length-check readbacks.
	pacedEntries := dataEntries
	if scenario.checkLength {
		pacedEntries = pacedOpsEntries(ledger)
	}
	copyRates := summarizeTransfers(dataEntries, settleAt, lastData.Add(time.Nanosecond))
	rates := summarizeTransfers(pacedEntries, settleAt, lastData.Add(time.Nanosecond))
	before := summarizeTransfers(pacedEntries, pacedEntries[0].Time, tripAt)
	seconds := float64(totalBytes) / float64(expectedBlobs)
	expectedOps := expectedScenarioOps(scenario.rules, seconds)
	expectedCopyOps := expectedOps / opsPerBlob
	expectedBytes := expectedCopyOps * seconds
	t.Logf("pre-trip throttles %.1f%%; post-settle copy goodput: %.1f ops/s, %.2f MiB/s; expected %.1f ops/s, %.2f MiB/s; throttles %.1f%% (%s)",
		100*before.throttleRatio(),
		copyRates.opsPerSecond(), copyRates.bytesPerSecond()/(1<<20),
		expectedCopyOps, expectedBytes/(1<<20), 100*rates.throttleRatio(), throttleLedgerSummary(ledger))

	if rates.seconds <= 0 || rates.attempts == 0 {
		t.Fatalf("no post-settle transfer samples: %+v", rates)
	}
	if got := copyRates.opsPerSecond(); got < expectedCopyOps*0.70 {
		t.Errorf("post-settle goodput %.1f ops/s is below 70%% of expected %.1f ops/s", got, expectedCopyOps)
	}
	if got := copyRates.bytesPerSecond(); got < expectedBytes*0.70 {
		t.Errorf("post-settle goodput %.2f MiB/s is below 70%% of expected %.2f MiB/s",
			got/(1<<20), expectedBytes/(1<<20))
	}
	maxThrottleRatio := 0.10
	for _, rule := range scenario.rules {
		if rule.Kind == ratelimitsim.RuleIngress || rule.Kind == ratelimitsim.RuleEgress {
			// A fixed one-second byte window can reject a final whole blob when
			// it does not fit, even if its remaining bytes would be under budget.
			maxThrottleRatio = 0.35
			break
		}
	}
	if got := rates.throttleRatio(); got > maxThrottleRatio {
		t.Errorf("post-settle throttle ratio %.1f%% exceeds %.0f%%", 100*got, 100*maxThrottleRatio)
	}
	if before.throttles == 0 || rates.throttleRatio() > before.throttleRatio()/2 {
		t.Errorf("throttle ratio did not fall by at least half after the controller trip: before %.1f%%, after %.1f%%",
			100*before.throttleRatio(), 100*rates.throttleRatio())
	}
	if got := float64(rates.attempts) / rates.seconds; got > expectedOps*1.5 {
		t.Errorf("post-settle attempt rate %.1f/s exceeds 1.5x expected rate %.1f/s", got, expectedOps)
	}
	if got := unexpectedSettledThrottles(pacedEntries, settleAt, scenario.allowedAfter); len(got) > 0 {
		t.Errorf("post-settle throttles came from looser/unexpected rules: %v", got)
	}
	if scenario.checkOfferedPacing {
		checkOfferedCopyPacing(t, pacedEntries, settleAt, lastData, scenario.rules, maxBlobSize)
	}
}

// pacedOpsEntries returns copy writes and destination length-check readbacks,
// which share the destination transaction limit.
func pacedOpsEntries(ledger []ratelimitsim.Entry) []ratelimitsim.Entry {
	var entries []ratelimitsim.Entry
	for _, entry := range ledger {
		if entry.Operation == "UploadBlobFromURL" || entry.Operation == "StageBlockFromURL" ||
			(entry.Operation == "GetBlobProperties" && entry.Host == dstHost) {
			entries = append(entries, entry)
		}
	}
	return entries
}

func checkOfferedCopyPacing(t *testing.T, entries []ratelimitsim.Entry, from, last time.Time, rules []ratelimitsim.Rule, maxBlobSize int64) {
	t.Helper()
	const (
		width            = 5 * time.Second
		admissionBurst   = 200 * time.Millisecond
		recoveryHeadroom = 1.25
	)
	if elapsed := last.Sub(from); elapsed < 3*width {
		t.Fatalf("only %s of settled copy traffic; need at least %s to verify offered pacing", elapsed, 3*width)
	}

	peakOps, peakBytes := peakOfferedCopyWork(entries, from, width)
	for _, rule := range rules {
		var peak, limit, maxAttempt float64
		var units string
		switch rule.Kind {
		case ratelimitsim.RuleOps:
			peak, limit, maxAttempt = float64(peakOps), float64(rule.Ops), 1
			units = "ops"
		case ratelimitsim.RuleIngress, ratelimitsim.RuleEgress:
			const mib = 1 << 20
			peak, limit, maxAttempt = float64(peakBytes)/mib, float64(rule.BytesPerSecond)/mib, float64(maxBlobSize)/mib
			units = "MiB"
		default:
			t.Fatalf("unsupported offered pacing rule: %+v", rule)
		}
		// The adaptive controller can probe above the service limit. Allow
		// recovery headroom, the bucket's burst, and one request of debt.
		budget := limit*recoveryHeadroom*(width+admissionBurst).Seconds() + maxAttempt
		t.Logf("%s: peak offered work over %s: %.2f %s (budget %.2f; service limit %.2f %s/s)",
			rule.Host, width, peak, units, budget, limit, units)
		if peak > budget {
			t.Errorf("%s: offered %.2f %s in a %s rolling window, exceeds %.2f %s budget",
				rule.Host, peak, units, width, budget, units)
		}
	}
}

// peakOfferedCopyWork scans rolling windows over the time-ordered copy ledger.
// Rejected requests cost the same offered work as successful ones.
func peakOfferedCopyWork(entries []ratelimitsim.Entry, from time.Time, width time.Duration) (peakOps int, peakBytes int64) {
	var bytes int64
	left := 0
	for right, entry := range entries {
		if entry.Time.Before(from) {
			left = right + 1
			continue
		}
		bytes += entry.Bytes
		for entry.Time.Sub(entries[left].Time) >= width {
			bytes -= entries[left].Bytes
			left++
		}
		peakOps = max(peakOps, right-left+1)
		peakBytes = max(peakBytes, bytes)
	}
	return peakOps, peakBytes
}

func TestPeakOfferedCopyWorkIncludesRejectedAttempts(t *testing.T) {
	start := time.Unix(0, 0)
	entries := []ratelimitsim.Entry{
		{Time: start.Add(-time.Nanosecond), Status: 503, Bytes: 1024},
		{Time: start.Add(time.Second), Status: 201, Bytes: 4},
		{Time: start.Add(4 * time.Second), Status: 503, Bytes: 8},
		{Time: start.Add(5 * time.Second), Status: 500, Bytes: 16},
		{Time: start.Add(6 * time.Second), Status: 201, Bytes: 8},
		{Time: start.Add(11 * time.Second), Status: 201, Bytes: 3},
	}
	if ops, bytes := peakOfferedCopyWork(entries, start, 5*time.Second); ops != 3 || bytes != 32 {
		t.Fatalf("peak offered work = %d ops and %d bytes, want 3 ops and 32 bytes", ops, bytes)
	}
}

func transferEntries(ledger []ratelimitsim.Entry) []ratelimitsim.Entry {
	var entries []ratelimitsim.Entry
	for _, entry := range ledger {
		if entry.Operation == "UploadBlobFromURL" || entry.Operation == "StageBlockFromURL" {
			entries = append(entries, entry)
		}
	}
	return entries
}

func summarizeTransfers(entries []ratelimitsim.Entry, from, to time.Time) transferRates {
	rates := transferRates{seconds: to.Sub(from).Seconds()}
	for _, entry := range entries {
		if entry.Time.Before(from) || !entry.Time.Before(to) {
			continue
		}
		rates.attempts++
		if entry.Status == 503 || entry.Status == 500 {
			rates.throttles++
		} else if entry.Status >= 200 && entry.Status < 400 {
			rates.successes++
			rates.bytes += entry.Bytes
		}
	}
	return rates
}

func expectedScenarioOps(rules []ratelimitsim.Rule, averageBytes float64) float64 {
	rate := math.Inf(1)
	for _, rule := range rules {
		switch rule.Kind {
		case ratelimitsim.RuleOps:
			rate = math.Min(rate, float64(rule.Ops))
		case ratelimitsim.RuleIngress, ratelimitsim.RuleEgress:
			rate = math.Min(rate, float64(rule.BytesPerSecond)/averageBytes)
		}
	}
	return rate
}

func matrixTripLines(jobLog string) []string {
	var trips []string
	for _, line := range strings.Split(jobLog, "\n") {
		if strings.Contains(line, "[ratelimit] adaptive(enforce)") && strings.Contains(line, " trip ") {
			trips = append(trips, line)
		}
	}
	return trips
}

func hasExpectedTrip(trips []string, side common.RateLimitSide, dimensions []string) bool {
	host, shortSide := srcHost, "src"
	if side == common.RateLimitTarget {
		host, shortSide = dstHost, "dst"
	}
	for _, line := range trips {
		// Target copy writes and length-check readbacks (client-side path) drive
		// the same target controllers; source streams are routed only from
		// server-side copy.
		serverSide := strings.Contains(line, "stream="+host+"/"+shortSide+"/copy/server-side/")
		targetClientSide := side == common.RateLimitTarget &&
			strings.Contains(line, "stream="+host+"/"+shortSide+"/copy/client-side/")
		if !serverSide && !targetClientSide {
			continue
		}
		for _, dimension := range dimensions {
			if strings.Contains(line, " "+dimension+" trip ") {
				return true
			}
		}
	}
	return false
}

func unexpectedSettledThrottles(entries []ratelimitsim.Entry, from time.Time, allowed []string) []string {
	allowedSet := make(map[string]bool, len(allowed))
	for _, label := range allowed {
		allowedSet[label] = true
	}
	var unexpected []string
	for _, entry := range entries {
		if entry.Time.Before(from) || entry.ThrottledBy == "" || allowedSet[entry.ThrottledBy] {
			continue
		}
		unexpected = append(unexpected, fmt.Sprintf("%s at %s", entry.ThrottledBy, entry.Time.Format(time.RFC3339)))
	}
	return unexpected
}

func throttleLedgerSummary(entries []ratelimitsim.Entry) string {
	counts := make(map[string]int)
	for _, entry := range entries {
		if entry.ThrottledBy != "" {
			counts[entry.ThrottledBy]++
		}
	}
	return fmt.Sprintf("%v", counts)
}

type rates struct {
	attempts, throttled int
	seconds             float64
}

func (r rates) ratio() float64 {
	if r.attempts == 0 {
		return 0
	}
	return float64(r.throttled) / float64(r.attempts)
}

func (r rates) perSecond() float64 { return float64(r.attempts) / r.seconds }

// window summarizes destination copy attempts in [from, to).
func window(ledger []ratelimitsim.Entry, op string, from, to time.Time) rates {
	r := rates{seconds: to.Sub(from).Seconds()}
	for _, e := range ledger {
		if e.Host == dstHost && e.Operation == op && !e.Time.Before(from) && e.Time.Before(to) {
			r.attempts++
			if e.Status == 503 {
				r.throttled++
			}
		}
	}
	return r
}

// TestStage1BlobOpsThrottle: Blob->Blob copy where the destination account
// accepts 20 operations per second. Production must classify the 503
// ServerBusy responses as ops throttles, trip the ops controller and pace
// admission so that far fewer attempts are rejected afterwards.
func TestStage1BlobOpsThrottle(t *testing.T) {
	if os.Getenv("AZCOPY_RATELIMITSIM") != "1" {
		t.Skip("set AZCOPY_RATELIMITSIM=1 to run the AzCopy end-to-end test")
	}

	const blobs, limit = 600, 20
	svc := ratelimitsim.New(ratelimitsim.OpsThrottle(dstHost, limit))
	svc.AddBlobs(srcHost, "data", "obj", blobs, 1024)
	svc.AddHost(dstHost)
	proxy := svc.Start()
	defer svc.Close()

	jobLog := run(t, proxy, "enforce")
	ledger := svc.Ledger()

	if got := svc.BlobCount(dstHost, "data"); got != blobs {
		t.Fatalf("destination has %d blobs, want %d", got, blobs)
	}

	tripAt, tripLine, ok := logEvent(jobLog, "ops trip")
	if !ok {
		t.Fatalf("ops controller never tripped; [ratelimit] lines:\n%s", grepLines(jobLog, "[ratelimit]"))
	}
	t.Logf("trip: %s", tripLine)

	first, last := ledger[0].Time, ledger[len(ledger)-1].Time
	// Log timestamps have one-second resolution; skip two seconds around the
	// trip so neither window includes the transition.
	before := window(ledger, "UploadBlobFromURL", first, tripAt)
	after := window(ledger, "UploadBlobFromURL", tripAt.Add(2*time.Second), last.Add(time.Nanosecond))
	t.Logf("before trip: %d attempts in %.1fs (%.1f/s), %.0f%% throttled",
		before.attempts, before.seconds, before.perSecond(), 100*before.ratio())
	t.Logf("after trip:  %d attempts in %.1fs (%.1f/s), %.0f%% throttled",
		after.attempts, after.seconds, after.perSecond(), 100*after.ratio())
	t.Logf("controller decisions:\n%s", grepLines(jobLog, "[ratelimit] adaptive"))
	t.Logf("ledger by host/operation/status:\n%s", summarize(ledger))

	if before.throttled == 0 {
		t.Fatalf("no throttles before the trip; the scenario did not exercise the controller")
	}
	if after.attempts < 2*limit {
		t.Fatalf("only %d attempts after the trip; run too short to judge pacing", after.attempts)
	}
	if after.ratio() > before.ratio()/2 {
		t.Errorf("throttle ratio after trip %.2f is not under half of %.2f before; admission did not pace",
			after.ratio(), before.ratio())
	}
	if after.perSecond() > 1.5*limit {
		t.Errorf("after trip AzCopy sent %.1f attempts/s to a %d ops/s account", after.perSecond(), limit)
	}
}

func summarize(ledger []ratelimitsim.Entry) string {
	counts := map[string]int{}
	var keys []string
	for _, e := range ledger {
		k := fmt.Sprintf("%-18s %-22s %d", e.Host, e.Operation, e.Status)
		if counts[k] == 0 {
			keys = append(keys, k)
		}
		counts[k]++
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "  %s  x%d\n", k, counts[k])
	}
	return b.String()
}

// run copies src to dst with the shipped binary routed through the service,
// and returns the job log.
func run(t *testing.T, proxy string, mode string, extraArgs ...string) string {
	t.Helper()
	work := t.TempDir()
	args := append([]string{"copy",
		"http://" + srcHost + "/data" + fakeSAS,
		"http://" + dstHost + "/data" + fakeSAS,
		"--from-to=BlobBlob", "--recursive=true", "--overwrite=true",
		"--check-length=false",
		"--s2s-preserve-properties=false", "--s2s-preserve-access-tier=false",
		"--s2s-detect-source-changed=false", "--skip-version-check",
		"--log-level=INFO", "--output-level=essential"}, extraArgs...)
	cmd := exec.Command(azcopyBinary, args...)
	cmd.Env = append(cleanEnv(),
		"HTTP_PROXY="+proxy, "http_proxy="+proxy,
		"AZCOPY_LOG_LOCATION="+work, "AZCOPY_JOB_PLAN_LOCATION="+work,
		"AZCOPY_RATE_LIMIT_ADAPTIVE="+mode,
		"AZCOPY_CONCURRENCY_VALUE=32",
		"AZCOPY_DISABLE_SYSLOG=true")
	out, err := cmd.CombinedOutput()
	logs, _ := filepath.Glob(filepath.Join(work, "*.log"))
	var jobLog string
	for _, name := range logs {
		if !strings.HasSuffix(name, "-scanning.log") {
			b, _ := os.ReadFile(name)
			jobLog = string(b)
		}
	}
	if err != nil {
		t.Fatalf("azcopy failed: %v\n%s\n--- job log tail ---\n%s", err, out, tail(jobLog, 4000))
	}
	return jobLog
}

// cleanEnv drops proxy and AzCopy settings from the developer's environment
// so only the test's settings apply.
func cleanEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		name := strings.ToUpper(strings.SplitN(kv, "=", 2)[0])
		if strings.HasSuffix(name, "_PROXY") || strings.HasPrefix(name, "AZCOPY_") {
			continue
		}
		env = append(env, kv)
	}
	return env
}

func tail(s string, n int) string {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}

// logEvent returns the UTC time of the first job-log line containing text.
func logEvent(jobLog, text string) (time.Time, string, bool) {
	scanner := bufio.NewScanner(strings.NewReader(jobLog))
	scanner.Buffer(make([]byte, 1<<20), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.Contains(line, text) && len(line) >= 19 {
			at, err := time.ParseInLocation("2006/01/02 15:04:05", line[:19], time.UTC)
			if err == nil {
				return at, line, true
			}
		}
	}
	return time.Time{}, "", false
}

func grepLines(s, text string) string {
	var b strings.Builder
	for _, line := range strings.Split(s, "\n") {
		if strings.Contains(line, text) {
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}
	return b.String()
}
