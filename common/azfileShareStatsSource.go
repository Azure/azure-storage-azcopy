package common

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
)

// azfileShareStatsSource implements ResourceStatsSource by polling the Azure
// Files GetShareStats API with x-ms-file-return-throttling-stats: true. It
// maps the XML ShareThrottlingStats response onto ResourceStats for consumption
// by the RateLimitController.
//
// Lifecycle: one instance per share key. Created by the factory registered via
// RegisterResourceStatsSourceFactory (in shareController.go on the throttle
// branch). The shareController poll loop calls PollStats() every 30s; this
// source does NOT run its own ticker.
type azfileShareStatsSource struct {
	provider *ShareStatsProvider
	traffic  atomic.Uint32

	mu                sync.Mutex
	unsupported       bool
	prevSample        *shareStatsSample
	iopsThrottle      int64
	bandwidthThrottle int64
}

// NewAzfileShareStatsSource creates a ResourceStatsSource for the given share.
// shareURL must include any SAS token required for auth. httpClient should be
// the global AzCopy HTTP client.
func NewAzfileShareStatsSource(shareURL string, httpClient *http.Client, logger ILogger) ResourceStatsSource {
	return newAzfileShareStatsSource(shareURL, httpClient, logger, nil)
}

// newAzfileShareStatsSource additionally takes the credential to use when shareURL
// carries no SAS.
func newAzfileShareStatsSource(shareURL string, httpClient *http.Client, logger ILogger, tokenCred azcore.TokenCredential) *azfileShareStatsSource {
	LogToJobLogWithPrefix(fmt.Sprintf("Initializing azfileShareStatsSource for %s", shareURL), LogInfo)
	return &azfileShareStatsSource{
		provider: NewShareStatsProvider(shareURL, httpClient, logger, tokenCred),
	}
}

func (s *azfileShareStatsSource) addTraffic(traffic shareStatsTraffic) {
	s.traffic.Or(uint32(traffic))
}

// PollStats reports cumulative throttling for the enabled directions. Keep both
// raw counters as baselines, so adding a direction never counts its history.
func (s *azfileShareStatsSource) PollStats() (ResourceStats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unsupported {
		return ResourceStats{}, ErrShareStatsUnsupported
	}

	resp, err := s.provider.FetchStats(context.Background())
	if err != nil {
		if errors.Is(err, ErrShareStatsUnsupported) {
			s.unsupported = true
		}
		return ResourceStats{}, fmt.Errorf("GetShareStats poll: %w", err)
	}

	if resp.ThrottlingStats == nil {
		s.unsupported = true
		TraceShareOnce("nothrottlingstats", LogInfo,
			"GetShareStats returned no ShareThrottlingStats block; share will use uncapped startup and reactive throttling control")
		return ResourceStats{}, ErrShareStatsUnsupported
	}

	ts := resp.ThrottlingStats

	sample := &shareStatsSample{
		timestamp:                 time.Now(),
		startTime:                 ts.StartTime,
		endTime:                   ts.EndTime,
		totalEgressBytes:          ts.TotalEgressBytes,
		totalIngressBytes:         ts.TotalIngressBytes,
		egressThrottledBytes:      ts.EgressThrottledBytes,
		ingressThrottledBytes:     ts.IngressThrottledBytes,
		iopsThrottledRequestCount: ts.IopsThrottledRequestCount,
		iopsLimit:                 ts.IopsLimit,
		bandwidthLimitMiBps:       ts.BandwidthLimitMiBps,
		burstIosAvailable:         ts.BurstIosAvailable,
		burstIosLimit:             ts.BurstIosLimit,
		throttlingAvailable:       true,
	}

	traffic := shareStatsTraffic(s.traffic.Load())
	if traffic == 0 {
		traffic = shareStatsReads
	}
	prev := s.prevSample
	switch {
	case prev == nil:
		s.iopsThrottle = sample.iopsThrottledRequestCount
		if traffic&shareStatsReads != 0 {
			s.bandwidthThrottle += sample.egressThrottledBytes
		}
		if traffic&shareStatsWrites != 0 {
			s.bandwidthThrottle += sample.ingressThrottledBytes
		}
	case !prev.startTime.Equal(sample.startTime):
		s.iopsThrottle, s.bandwidthThrottle = 0, 0
	default:
		s.iopsThrottle += max(sample.iopsThrottledRequestCount-prev.iopsThrottledRequestCount, 0)
		if traffic&shareStatsReads != 0 {
			s.bandwidthThrottle += max(sample.egressThrottledBytes-prev.egressThrottledBytes, 0)
		}
		if traffic&shareStatsWrites != 0 {
			s.bandwidthThrottle += max(sample.ingressThrottledBytes-prev.ingressThrottledBytes, 0)
		}

		if seconds := sample.endTime.Sub(prev.endTime).Seconds(); seconds >= 150 {
			LogToJobLogWithPrefix(fmt.Sprintf("[sharestats] unexpected poll interval: %.1f seconds", seconds), LogError)
		}
		LogToJobLogWithPrefix(fmt.Sprintf("[sharestats] current  %s", sample), LogDebug)
		LogToJobLogWithPrefix(fmt.Sprintf("[sharestats] previous %s", prev), LogDebug)
	}
	s.traceGoodput(sample, prev)
	s.prevSample = sample

	return ResourceStats{
		IopsLimit:                 ts.IopsLimit,
		BandwidthLimitBytesPerSec: ts.BandwidthLimitMiBps * 1024 * 1024,
		IopsThrottleCount:         s.iopsThrottle,
		BandwidthThrottleCount:    s.bandwidthThrottle,
	}, nil
}

func (s *azfileShareStatsSource) traceGoodput(sample, prev *shareStatsSample) {
	logger := AzcopyCurrentJobLogger
	if logger == nil || !logger.ShouldLog(LogDebug) || prev == nil ||
		sample.startTime.IsZero() || prev.endTime.IsZero() ||
		!sample.startTime.Equal(prev.startTime) || !sample.endTime.After(prev.endTime) {
		return
	}
	ingress := sample.totalIngressBytes - prev.totalIngressBytes
	egress := sample.totalEgressBytes - prev.totalEgressBytes
	if ingress < 0 || egress < 0 || (ingress == 0 && egress == 0) {
		return
	}
	seconds := sample.endTime.Sub(prev.endTime).Seconds()
	logger.Log(LogDebug, fmt.Sprintf("[ratelimit] goodput provider=%s share=%s measurement=share_stats scope=share interval=%.3fs ingress_Bps=%.3f egress_Bps=%.3f",
		RateLimitProviderAzureFiles, ShareKeyFromRawURL(s.provider.shareURL), seconds, float64(ingress)/seconds, float64(egress)/seconds))
}

// ShareStatsSourceFactory returns a factory function suitable for registration
// via RegisterResourceStatsSourceFactory. shareURL carries the SAS needed to
// authenticate the raw GetShareStats request; when it is empty the URL is
// rebuilt from the key, which only works for anonymously readable shares.
// tokenCred is used instead when the job authenticates with OAuth.
//
// Registered from jobsAdmin.MainSTE when Azure Files proactive stats are enabled.
func ShareStatsSourceFactory(httpClient *http.Client, logger ILogger) func(shareKey, shareURL string, tokenCred azcore.TokenCredential) ResourceStatsSource {
	return func(shareKey, shareURL string, tokenCred azcore.TokenCredential) ResourceStatsSource {
		LogToJobLogWithPrefix(fmt.Sprintf("Initializing ShareStatsSourceFactory"), LogInfo)
		if shareURL == "" {
			shareURL = "https://" + shareKey
		}
		return newAzfileShareStatsSource(shareURL, httpClient, logger, tokenCred)
	}
}
