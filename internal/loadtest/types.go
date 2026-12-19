package loadtest

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

// Mode controls how each viewer consumes a target stream URL.
type Mode string

const (
	ModeAuto Mode = "auto"
	ModeTS   Mode = "ts"
	ModeHLS  Mode = "hls"
)

// Config defines a load test run.
type Config struct {
	URLs                      []string
	Viewers                   int
	Duration                  time.Duration
	Ramp                      time.Duration
	Timeout                   time.Duration
	StallTimeout              time.Duration
	Mode                      Mode
	UserAgent                 string
	Headers                   map[string]string
	ForwardHeadersCrossOrigin bool
	Insecure                  bool
	MaxRedirects              int
}

// Validate checks Config preconditions before starting a load test.
func (c Config) Validate() error {
	if len(c.URLs) == 0 {
		return errors.New("at least one stream URL is required")
	}
	if c.Viewers <= 0 {
		return errors.New("viewers must be greater than zero")
	}
	if c.Duration < 0 {
		return errors.New("duration cannot be negative")
	}
	if c.Ramp < 0 {
		return errors.New("ramp cannot be negative")
	}
	if c.Timeout < 0 {
		return errors.New("timeout cannot be negative")
	}
	if c.StallTimeout < 0 {
		return errors.New("stall-timeout cannot be negative")
	}
	if c.MaxRedirects < 0 {
		return errors.New("max-redirects cannot be negative")
	}
	if c.Mode != "" && c.Mode != ModeAuto && c.Mode != ModeTS && c.Mode != ModeHLS {
		return fmt.Errorf("invalid mode %q (expected auto, ts, or hls)", c.Mode)
	}
	return nil
}

// ViewerResult captures metrics for a single simulated viewer.
type ViewerResult struct {
	URL              string
	Mode             Mode
	OK               bool
	StatusCode       int
	Redirects        int
	RedirectDuration time.Duration
	TTFB             time.Duration
	StreamTTFB       time.Duration
	BytesRead        int64
	SegmentsFetched  int
	Elapsed          time.Duration
	ClosedEarly      bool
	Canceled         bool
	Error            string
}

// Summary aggregates metrics across all viewers in a run.
type Summary struct {
	Mode                 Mode           `json:"mode"`
	URLs                 int            `json:"urls"`
	RequestedViewers     int            `json:"requested_viewers"`
	StartedViewers       int            `json:"started_viewers"`
	Viewers              int            `json:"viewers"`
	OK                   int            `json:"ok"`
	Failed               int            `json:"failed"`
	Canceled             int            `json:"canceled,omitempty"`
	Aborted              bool           `json:"aborted,omitempty"`
	AbortReason          string         `json:"abort_reason,omitempty"`
	SuccessRatePct       float64        `json:"success_rate_pct"`
	RawSuccessRatePct    float64        `json:"-"`
	DurationSeconds      float64        `json:"duration_seconds"`
	TotalBytes           int64          `json:"total_bytes"`
	AggregateMbps        float64        `json:"aggregate_mbps"`
	MbpsPerViewerMedian  float64        `json:"mbps_per_viewer_median"`
	MbpsPerViewerMin     float64        `json:"mbps_per_viewer_min"`
	TTFBP50Ms            float64        `json:"ttfb_p50_ms"`
	TTFBP95Ms            float64        `json:"ttfb_p95_ms"`
	TTFBP99Ms            float64        `json:"ttfb_p99_ms"`
	TTFBMaxMs            float64        `json:"ttfb_max_ms"`
	RedirectP50Ms        float64        `json:"redirect_p50_ms,omitempty"`
	RedirectP95Ms        float64        `json:"redirect_p95_ms,omitempty"`
	EdgeTTFBP50Ms        float64        `json:"edge_ttfb_p50_ms,omitempty"`
	EdgeTTFBP95Ms        float64        `json:"edge_ttfb_p95_ms,omitempty"`
	TotalSegmentsFetched int            `json:"total_segments_fetched,omitempty"`
	Failures             map[string]int `json:"failures,omitempty"`
}

// Summarize computes percentiles, throughput, and failure counts from viewer results.
func Summarize(cfg Config, results []ViewerResult, wallElapsed time.Duration) Summary {
	requested := cfg.Viewers
	if requested <= 0 {
		requested = len(results)
	}

	s := Summary{
		Mode:             cfg.Mode,
		URLs:             len(cfg.URLs),
		RequestedViewers: requested,
		StartedViewers:   len(results),
		Viewers:          len(results),
		DurationSeconds:  round2(wallElapsed.Seconds()),
		Failures:         map[string]int{},
	}

	var (
		ttfbs      []float64
		redirects  []float64
		edgeTTFBs  []float64
		rates      []float64
		totalBytes int64
	)

	for _, r := range results {
		totalBytes += r.BytesRead
		s.TotalSegmentsFetched += r.SegmentsFetched

		if r.TTFB > 0 {
			ttfbs = append(ttfbs, float64(r.TTFB)/float64(time.Millisecond))
		}
		if r.RedirectDuration > 0 {
			redirects = append(redirects, float64(r.RedirectDuration)/float64(time.Millisecond))
		}
		if r.StreamTTFB > 0 {
			edgeTTFBs = append(edgeTTFBs, float64(r.StreamTTFB)/float64(time.Millisecond))
		}

		if r.OK {
			s.OK++
			if r.Elapsed > 0 {
				mbps := (float64(r.BytesRead) * 8.0) / r.Elapsed.Seconds() / 1_000_000.0
				rates = append(rates, mbps)
			}
		} else {
			s.Failed++
			if r.Canceled {
				s.Canceled++
			}
			key := r.Error
			if key == "" {
				if r.Canceled {
					key = "canceled"
				} else if r.ClosedEarly {
					key = "closed_early"
				} else if r.StatusCode > 0 {
					key = statusBucket(r.StatusCode)
				} else {
					key = "unknown"
				}
			}
			s.Failures[key]++
		}
	}

	if len(s.Failures) == 0 {
		s.Failures = nil
	}

	s.TotalBytes = totalBytes
	denom := requested
	if denom < len(results) {
		denom = len(results)
	}
	if denom > 0 {
		s.RawSuccessRatePct = (float64(s.OK) / float64(denom)) * 100.0
		s.SuccessRatePct = round2(s.RawSuccessRatePct)
	}
	if wallElapsed > 0 {
		s.AggregateMbps = round2((float64(totalBytes) * 8.0) / wallElapsed.Seconds() / 1_000_000.0)
	}

	if len(ttfbs) > 0 {
		sort.Float64s(ttfbs)
		s.TTFBP50Ms = round2(percentile(ttfbs, 0.50))
		s.TTFBP95Ms = round2(percentile(ttfbs, 0.95))
		s.TTFBP99Ms = round2(percentile(ttfbs, 0.99))
		s.TTFBMaxMs = round2(ttfbs[len(ttfbs)-1])
	}
	if len(redirects) > 0 {
		sort.Float64s(redirects)
		s.RedirectP50Ms = round2(percentile(redirects, 0.50))
		s.RedirectP95Ms = round2(percentile(redirects, 0.95))
	}
	if len(edgeTTFBs) > 0 {
		sort.Float64s(edgeTTFBs)
		s.EdgeTTFBP50Ms = round2(percentile(edgeTTFBs, 0.50))
		s.EdgeTTFBP95Ms = round2(percentile(edgeTTFBs, 0.95))
	}
	if len(rates) > 0 {
		sort.Float64s(rates)
		s.MbpsPerViewerMedian = round2(median(rates))
		s.MbpsPerViewerMin = round2(rates[0])
	}

	return s
}

func median(sorted []float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	mid := n / 2
	if n%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2.0
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if len(sorted) == 1 {
		return sorted[0]
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func statusBucket(code int) string {
	return "http_" + itoa(code)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := false
	if n < 0 {
		neg = true
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
