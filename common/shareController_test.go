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
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

type shareStatsSourceFunc func() (ResourceStats, error)

func (f shareStatsSourceFunc) PollStats() (ResourceStats, error) {
	return f()
}

type testSharePacer struct {
	bandwidthRate int64
	iopsRate      int64
	bytesAcquired int64
	opsAcquired   int64
}

func (p *testSharePacer) UpdateTargetBytesPerSecond(rate int64) { p.bandwidthRate = rate }
func (p *testSharePacer) UpdateTargetIOPS(rate int64)           { p.iopsRate = rate }
func (p *testSharePacer) AcquireIO(_ context.Context, bytes, ops int64) error {
	p.bytesAcquired += bytes
	p.opsAcquired += ops
	return nil
}
func (*testSharePacer) Close() error { return nil }

func TestShareKeyFromRawURL(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"files with sas and path", "https://acct.file.core.windows.net/share1/dir/file.txt?sig=redacted", "acct.file.core.windows.net/share1"},
		{"files host case-insensitive", "https://ACCT.FILE.core.windows.net/Share1", "acct.file.core.windows.net/Share1"},
		{"blob is not a files url", "https://acct.blob.core.windows.net/container/blob", ""},
		{"files root has no share", "https://acct.file.core.windows.net/", ""},
		{"garbage", "::::", ""},
	}
	for _, c := range cases {
		if got := ShareKeyFromRawURL(c.raw); got != c.want {
			t.Errorf("%s: ShareKeyFromRawURL(%q)=%q, want %q", c.name, c.raw, got, c.want)
		}
	}
}

// TestGetOrCreateShareControl_Idempotent verifies the registry returns the same
// pacer for the same share key and nil for non-Files URLs.
func TestGetOrCreateShareControl_Idempotent(t *testing.T) {
	const shareURL = "https://acct.file.core.windows.net/testshare-idempotent"
	p1 := GetOrCreateSharePacer(shareURL, 1)
	if p1 == nil {
		t.Fatal("expected a pacer to be created for a Files URL")
	}
	p2 := GetOrCreateSharePacer(shareURL, 1)
	if p1 != p2 {
		t.Fatal("expected the same pacer instance for the same share key")
	}
	if GetOrCreateSharePacer("https://acct.blob.core.windows.net/container", 1) != nil {
		t.Fatal("expected nil pacer for a non-Files URL")
	}
}

// TestHandleShareResponse_NoopForUnknownShare verifies feeding a response for a
// share with no registered controller is a safe no-op.
func TestHandleShareResponse_NoopForUnknownShare(t *testing.T) {
	HandleShareResponse("acct.file.core.windows.net/never-registered", ThrottleUnknown, 0)
	HandleShareResponse("", ThrottleNone, 0)
}

func TestShareControlSupportIsIndependentPerShare(t *testing.T) {
	oldFactory := shareStatsSourceFactory
	shareStatsSourceFactory = func(shareKey, _ string, _ azcore.TokenCredential) ResourceStatsSource {
		if strings.Contains(shareKey, "unsupported") {
			return shareStatsSourceFunc(func() (ResourceStats, error) {
				return ResourceStats{}, ErrShareStatsUnsupported
			})
		}
		return shareStatsSourceFunc(func() (ResourceStats, error) {
			return ResourceStats{IopsLimit: 1000, BandwidthLimitBytesPerSec: 100 * 1024 * 1024}, nil
		})
	}
	t.Cleanup(func() {
		StopShareControls()
		shareStatsSourceFactory = oldFactory
	})

	cases := []struct {
		name       string
		sourceURL  string
		targetURL  string
		sourceMode string
		targetMode string
	}{
		{
			name:       "supported source and unsupported destination",
			sourceURL:  "https://stage3.file.core.windows.net/supported-source",
			targetURL:  "https://stage3.file.core.windows.net/unsupported-destination",
			sourceMode: ModeProactive,
			targetMode: ModeUncapped,
		},
		{
			name:       "unsupported source and supported destination",
			sourceURL:  "https://stage3.file.core.windows.net/unsupported-source",
			targetURL:  "https://stage3.file.core.windows.net/supported-destination",
			sourceMode: ModeUncapped,
			targetMode: ModeProactive,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source := getOrCreateShareControl(tc.sourceURL, 1, shareStatsReads)
			target := getOrCreateShareControl(tc.targetURL, 1, shareStatsWrites)
			if source.ctrl.Mode() != tc.sourceMode {
				t.Errorf("source mode: want %s, got %s", tc.sourceMode, source.ctrl.Mode())
			}
			if target.ctrl.Mode() != tc.targetMode {
				t.Errorf("destination mode: want %s, got %s", tc.targetMode, target.ctrl.Mode())
			}
		})
	}
}

func TestShareControlTransientInitialProbeRetries(t *testing.T) {
	oldFactory := shareStatsSourceFactory
	var calls int
	shareStatsSourceFactory = func(_, _ string, _ azcore.TokenCredential) ResourceStatsSource {
		return shareStatsSourceFunc(func() (ResourceStats, error) {
			calls++
			if calls == 1 {
				return ResourceStats{}, errors.New("temporary stats endpoint failure")
			}
			return ResourceStats{IopsLimit: 1000, BandwidthLimitBytesPerSec: 100 * 1024 * 1024}, nil
		})
	}
	t.Cleanup(func() {
		StopShareControls()
		shareStatsSourceFactory = oldFactory
	})

	sc := getOrCreateShareControl("https://stage3.file.core.windows.net/transient-probe", 1, shareStatsReads)
	if got := sc.ctrl.Mode(); got != ModeProactive {
		t.Fatalf("transient probe failure must not mark the share unsupported; mode=%s", got)
	}
	if _, err := sc.ctrl.Refresh(); err != nil {
		t.Fatalf("expected the next stats poll to recover, got %v", err)
	}
	if calls != 2 {
		t.Fatalf("want initial probe and one retry, got %d calls", calls)
	}
}

func TestShareControlSelectsBandwidthThrottleDirection(t *testing.T) {
	for _, tc := range []struct {
		name        string
		firstSide   RateLimitSide
		throttledOn RateLimitSide
	}{
		{"destination ignores egress", RateLimitTarget, RateLimitTarget},
		{"same share adds ingress without counting its history", RateLimitSource, RateLimitTarget},
		{"same share retains egress", RateLimitSource, RateLimitSource},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ingress, egress atomic.Int64
			ingress.Store(1000)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				stats := ShareStatsResponse{ThrottlingStats: &ShareThrottlingStats{
					StartTime:             time.Unix(1, 0).UTC(),
					BandwidthLimitMiBps:   100,
					IopsLimit:             1000,
					IngressThrottledBytes: ingress.Load(),
					EgressThrottledBytes:  egress.Load(),
				}}
				if err := xml.NewEncoder(w).Encode(stats); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()

			oldFactory := shareStatsSourceFactory
			factory := ShareStatsSourceFactory(server.Client(), sourceTestLogger{})
			shareStatsSourceFactory = func(key, _ string, cred azcore.TokenCredential) ResourceStatsSource {
				return factory(key, server.URL+"/share", cred)
			}
			defer func() {
				StopShareControls()
				shareStatsSourceFactory = oldFactory
			}()

			const shareURL = "https://direction.file.core.windows.net/share"
			pacer := GetShareScanPacer(shareURL, tc.firstSide)
			ctrl := shareControls[ShareKeyFromRawURL(shareURL)].ctrl.(*RateLimitController)
			assertBandwidth := func(want int64) {
				t.Helper()
				if _, err := ctrl.Refresh(); err != nil {
					t.Fatal(err)
				}
				if got := ctrl.BandwidthRate(); got != want {
					t.Fatalf("bandwidth rate = %d, want %d", got, want)
				}
			}

			if tc.firstSide == RateLimitSource {
				ingress.Add(100)
			} else {
				egress.Add(100)
			}
			assertBandwidth(100 << 20)
			if got := GetOrCreateSharePacer(shareURL, 1); pacer != got {
				t.Fatal("the destination must reuse the existing controller and pacer")
			}
			assertBandwidth(100 << 20)
			if tc.throttledOn == RateLimitSource {
				egress.Add(100)
			} else {
				ingress.Add(100)
			}
			assertBandwidth(50 << 20)
			if got := ctrl.IopsRate(); got != 1000 {
				t.Errorf("bandwidth-only throttle changed IOPS to %d", got)
			}
		})
	}
}

func TestShareStatsPollsStayStaggeredAcrossProbeTimes(t *testing.T) {
	const interval = GetShareStatsPollInterval
	for _, elapsed := range []time.Duration{time.Second, interval/2 + time.Second, 4*interval - time.Second} {
		for _, offset := range []time.Duration{0, interval/2 + time.Second} {
			delay := shareStatsPollDelay(elapsed, offset)
			if delay < interval/2 || delay >= interval+interval/2 || (elapsed+delay)%interval != offset {
				t.Errorf("probe at %s, slot offset %s: unexpected first poll delay %s", elapsed, offset, delay)
			}
		}
	}
}

func TestEnumerationOnlyThrottleReducesShareIOPS(t *testing.T) {
	oldPacerFactory := sharePacerFactory
	oldStatsFactory := shareStatsSourceFactory
	pacer := &testSharePacer{}
	sharePacerFactory = func() SharePacer { return pacer }
	shareStatsSourceFactory = func(_, _ string, _ azcore.TokenCredential) ResourceStatsSource {
		return shareStatsSourceFunc(func() (ResourceStats, error) {
			return ResourceStats{IopsLimit: 1000, BandwidthLimitBytesPerSec: 100 * 1024 * 1024}, nil
		})
	}
	t.Cleanup(func() {
		StopShareControls()
		sharePacerFactory = oldPacerFactory
		shareStatsSourceFactory = oldStatsFactory
	})

	sc := getOrCreateShareControl("https://stage3.file.core.windows.net/enumeration-only", 1, shareStatsReads)
	if err := ScanPacerAcquire(context.Background(), sc.pacer, 1); err != nil {
		t.Fatal(err)
	}
	if pacer.bytesAcquired != 0 || pacer.opsAcquired != 1 {
		t.Fatalf("enumeration should acquire one IOP and no bandwidth; got bytes=%d ops=%d",
			pacer.bytesAcquired, pacer.opsAcquired)
	}

	for i := 0; i < DefaultRateLimitConfig().ResponseMinEvents; i++ {
		sc.ctrl.HandleResponse(ThrottleIops, 0)
	}
	if sc.ctrl.Mode() != ModeReactive {
		t.Fatalf("enumeration-only IOPS throttling should enter reactive mode, got %s", sc.ctrl.Mode())
	}
	if pacer.iopsRate != 500 {
		t.Fatalf("enumeration-only throttling should halve the share IOPS rate to 500, got %d", pacer.iopsRate)
	}
}
