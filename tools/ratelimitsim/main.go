// Copyright (c) Microsoft Corporation. All rights reserved.
// Licensed under the MIT License.

// Command ratelimitsim runs the ratelimitsim fake Blob service as a standalone
// loopback proxy so that a real azcopy binary can be run against it by hand.
//
// Example:
//
//	go run ./tools/ratelimitsim --blobs 2400x1KiB,600x8MiB \
//	  --ops-throttle simdst.blob.test=18 \
//	  --ingress-throttle simdst.blob.test=29MiB \
//	  --egress-throttle simsrc.blob.test=29MiB
//
// It prints the environment and azcopy command to use, prints one status line
// per interval, and on Ctrl+C (or after --duration) prints the ledger summary
// and optionally writes the full ledger as CSV.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/Azure/azure-storage-azcopy/v10/internal/ratelimitsim"
)

type ruleFlag struct {
	kind  ratelimitsim.RuleKind
	rules *[]ratelimitsim.Rule
}

func (r *ruleFlag) String() string { return "" }

// Set parses host=limit[@from-until], with byte limits accepting IEC or SI
// units and times expressed as Go durations.
func (r *ruleFlag) Set(v string) error {
	host, rest, ok := strings.Cut(v, "=")
	if !ok || host == "" {
		return fmt.Errorf("want host=limit[@from-until], got %q", v)
	}
	opsText, span, hasSpan := strings.Cut(rest, "@")
	var rule ratelimitsim.Rule
	var err error
	switch r.kind {
	case ratelimitsim.RuleOps:
		ops, parseErr := strconv.Atoi(opsText)
		if parseErr != nil || ops < 0 {
			return fmt.Errorf("bad ops limit in %q", v)
		}
		rule = ratelimitsim.OpsThrottle(host, ops)
	case ratelimitsim.RuleIngress:
		bytesPerSecond, parseErr := parseByteSize(opsText)
		if parseErr != nil || bytesPerSecond < 0 {
			return fmt.Errorf("bad ingress byte limit in %q", v)
		}
		rule = ratelimitsim.IngressThrottle(host, bytesPerSecond)
	case ratelimitsim.RuleEgress:
		bytesPerSecond, parseErr := parseByteSize(opsText)
		if parseErr != nil || bytesPerSecond < 0 {
			return fmt.Errorf("bad egress byte limit in %q", v)
		}
		rule = ratelimitsim.EgressThrottle(host, bytesPerSecond)
	default:
		return fmt.Errorf("unsupported throttle kind %d", r.kind)
	}
	if hasSpan {
		fromText, untilText, found := strings.Cut(span, "-")
		if !found || fromText == "" {
			return fmt.Errorf("bad active interval in %q; want @from-until", v)
		}
		if rule.From, err = time.ParseDuration(fromText); err != nil {
			return fmt.Errorf("bad from in %q: %w", v, err)
		}
		if untilText != "" {
			if rule.Until, err = time.ParseDuration(untilText); err != nil {
				return fmt.Errorf("bad until in %q: %w", v, err)
			}
			if rule.Until <= rule.From {
				return fmt.Errorf("until must be greater than from in %q", v)
			}
		}
	}
	*r.rules = append(*r.rules, rule)
	return nil
}

func parseByteSize(value string) (int64, error) {
	value = strings.TrimSpace(value)
	upper := strings.ToUpper(value)
	multipliers := []struct {
		suffix string
		value  int64
	}{
		{"GIB", 1 << 30}, {"MIB", 1 << 20}, {"KIB", 1 << 10},
		{"GB", 1_000_000_000}, {"MB", 1_000_000}, {"KB", 1_000},
		{"B", 1},
	}
	multiplier := int64(1)
	for _, unit := range multipliers {
		if strings.HasSuffix(upper, unit.suffix) {
			value = strings.TrimSpace(value[:len(value)-len(unit.suffix)])
			multiplier = unit.value
			break
		}
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < 0 || n > int64(^uint64(0)>>1)/multiplier {
		return 0, fmt.Errorf("invalid byte size %q", value)
	}
	return n * multiplier, nil
}

func parseBlobSets(value string, defaultSize int64) ([]ratelimitsim.BlobSet, error) {
	value = strings.TrimSpace(value)
	if !strings.Contains(value, "x") && !strings.Contains(value, "X") {
		count, err := strconv.Atoi(value)
		if err != nil || count < 0 {
			return nil, fmt.Errorf("blobs must be a count or countxsize groups, got %q", value)
		}
		return []ratelimitsim.BlobSet{{Count: count, Size: defaultSize}}, nil
	}
	var sets []ratelimitsim.BlobSet
	for _, group := range strings.Split(value, ",") {
		countText, sizeText, found := strings.Cut(strings.ToLower(strings.TrimSpace(group)), "x")
		if !found {
			return nil, fmt.Errorf("bad blob set %q; want countxsize", group)
		}
		count, err := strconv.Atoi(countText)
		if err != nil || count <= 0 {
			return nil, fmt.Errorf("bad blob count in %q", group)
		}
		size, err := parseByteSize(sizeText)
		if err != nil {
			return nil, fmt.Errorf("bad blob size in %q: %w", group, err)
		}
		sets = append(sets, ratelimitsim.BlobSet{Count: count, Size: size})
	}
	return sets, nil
}

func main() {
	var throttles []ratelimitsim.Rule
	listen := flag.String("listen", "127.0.0.1:10101", "loopback address to listen on")
	src := flag.String("src-host", "simsrc.blob.test", "source account host")
	dst := flag.String("dst-host", "simdst.blob.test", "destination account host")
	container := flag.String("container", "data", "container seeded on the source and used on the destination")
	prefix := flag.String("prefix", "blob", "source blob name prefix")
	blobs := flag.String("blobs", "600", "blob count or mixed groups, e.g. 2400x1KiB,600x8MiB")
	size := flag.String("size", "1024", "size of each blob for count-only --blobs, in bytes or with units")
	interval := flag.Duration("interval", 5*time.Second, "status line interval (0 disables)")
	duration := flag.Duration("duration", 0, "stop after this long (0 waits for Ctrl+C)")
	csvPath := flag.String("csv", "", "write the full ledger to this CSV file on exit")
	flag.Var(&ruleFlag{kind: ratelimitsim.RuleOps, rules: &throttles}, "ops-throttle", "repeatable: host=ops[@from-until]")
	flag.Var(&ruleFlag{kind: ratelimitsim.RuleIngress, rules: &throttles}, "ingress-throttle", "repeatable: host=bytes/s[@from-until], e.g. simdst.blob.test=64MiB")
	flag.Var(&ruleFlag{kind: ratelimitsim.RuleEgress, rules: &throttles}, "egress-throttle", "repeatable: host=bytes/s[@from-until], e.g. simsrc.blob.test=32MiB")
	flag.Parse()

	sizeBytes, err := parseByteSize(*size)
	if err != nil {
		fmt.Fprintln(os.Stderr, "ratelimitsim: --size:", err)
		os.Exit(2)
	}
	sets, err := parseBlobSets(*blobs, sizeBytes)
	if err != nil {
		fmt.Fprintln(os.Stderr, "ratelimitsim: --blobs:", err)
		os.Exit(2)
	}
	blobCount := 0
	for _, set := range sets {
		blobCount += set.Count
	}

	svc := ratelimitsim.New(throttles...)
	svc.AddHost(*dst)
	if err := svc.AddBlobSet(*src, *container, *prefix, sets...); err != nil {
		fmt.Fprintln(os.Stderr, "ratelimitsim: seed blobs:", err)
		os.Exit(2)
	}
	proxy, err := svc.StartOn(*listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, "ratelimitsim:", err)
		os.Exit(1)
	}
	defer svc.Close()

	sas := "sv=2023-11-03&sr=c&sp=racwl&sig=ratelimitsim"
	fmt.Printf("ratelimitsim listening on %s (%d source blobs on %s/%s)\n", proxy, blobCount, *src, *container)
	for _, r := range throttles {
		until := "end"
		if r.Until > 0 {
			until = r.Until.String()
		}
		switch r.Kind {
		case ratelimitsim.RuleOps:
			fmt.Printf("  ops throttle %s to %d ops/s from %s until %s\n", r.Host, r.Ops, r.From, until)
		case ratelimitsim.RuleIngress:
			fmt.Printf("  ingress throttle %s to %s/s from %s until %s\n", r.Host, formatBytes(r.BytesPerSecond), r.From, until)
		case ratelimitsim.RuleEgress:
			fmt.Printf("  egress throttle %s to %s/s from %s until %s\n", r.Host, formatBytes(r.BytesPerSecond), r.From, until)
		}
	}
	fmt.Printf(`
In another PowerShell window:
  $env:HTTP_PROXY = "%[1]s"; $env:AZCOPY_RATE_LIMIT_ADAPTIVE = "enforce"
  azcopy copy "http://%[2]s/%[4]s?%[5]s" "http://%[3]s/%[4]s?%[5]s" --from-to=BlobBlob --recursive --overwrite=true --check-length=false --s2s-preserve-properties=false --s2s-preserve-access-tier=false --s2s-detect-source-changed=false --skip-version-check --log-level=INFO

Press Ctrl+C to stop and print the ledger summary.

`, proxy, *src, *dst, *container, sas)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	var tick, deadline <-chan time.Time
	if *interval > 0 {
		t := time.NewTicker(*interval)
		defer t.Stop()
		tick = t.C
	}
	if *duration > 0 {
		deadline = time.After(*duration)
	}
	seen := 0
	for running := true; running; {
		select {
		case <-tick:
			ledger := svc.Ledger()
			var ok, failed int
			var bytes int64
			rejectedBy := make(map[string]int)
			for _, e := range ledger[seen:] {
				if e.Status >= 500 {
					failed++
					if e.ThrottledBy != "" {
						rejectedBy[e.ThrottledBy]++
					}
				} else {
					ok++
					bytes += e.Bytes
				}
			}
			if len(ledger) > seen {
				secs := interval.Seconds()
				fmt.Printf("%s  %6.1f req/s  %6.1f ok/s  %6.1f MiB/s  %6.1f 5xx/s  rejected=%v  dst blobs %d\n", time.Now().Format("15:04:05"),
					float64(len(ledger)-seen)/secs, float64(ok)/secs, float64(bytes)/(1<<20)/secs,
					float64(failed)/secs, rejectedBy, svc.BlobCount(*dst, *container))
			}
			seen = len(ledger)
		case <-stop:
			running = false
		case <-deadline:
			running = false
		}
	}

	ledger := svc.Ledger()
	fmt.Printf("\n%d requests, %d blobs on %s/%s\nledger by host/operation/status:\n%srejected by rule:\n%s",
		len(ledger), svc.BlobCount(*dst, *container), *dst, *container,
		ratelimitsim.Summarize(ledger), summarizeThrottles(ledger))
	if *csvPath != "" {
		f, err := os.Create(*csvPath)
		if err == nil {
			err = ratelimitsim.WriteCSV(f, ledger)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, "ratelimitsim: csv:", err)
			os.Exit(1)
		}
		fmt.Println("ledger written to", *csvPath)
	}
}

func formatBytes(n int64) string {
	switch {
	case n > 0 && n%(1<<30) == 0:
		return fmt.Sprintf("%dGiB", n/(1<<30))
	case n > 0 && n%(1<<20) == 0:
		return fmt.Sprintf("%dMiB", n/(1<<20))
	case n > 0 && n%(1<<10) == 0:
		return fmt.Sprintf("%dKiB", n/(1<<10))
	default:
		return fmt.Sprintf("%dB", n)
	}
}

func summarizeThrottles(ledger []ratelimitsim.Entry) string {
	counts := make(map[string]int)
	for _, e := range ledger {
		if e.ThrottledBy != "" {
			counts[e.ThrottledBy]++
		}
	}
	var b strings.Builder
	for _, key := range []string{"src-ops", "src-egress", "dst-ops", "dst-ingress"} {
		if counts[key] > 0 {
			fmt.Fprintf(&b, "  %s: %d\n", key, counts[key])
		}
	}
	if b.Len() == 0 {
		return "  none\n"
	}
	return b.String()
}
