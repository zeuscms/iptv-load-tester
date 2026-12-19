package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/zeuscms/iptv-load-tester/internal/loadtest"
)

type headerFlags map[string]string

func (h headerFlags) String() string { return "" }

func (h headerFlags) Set(value string) error {
	k, v, ok := strings.Cut(value, ":")
	if !ok || strings.TrimSpace(k) == "" {
		return fmt.Errorf("invalid header %q, expected Key: Value", value)
	}
	h[strings.TrimSpace(k)] = strings.TrimSpace(v)
	return nil
}

func main() {
	var (
		urlsFlag                  string
		countFlag                 int
		perURLFlag                int
		viewersFlag               int
		duration                  time.Duration
		ramp                      time.Duration
		timeout                   time.Duration
		stallTimeout              time.Duration
		modeFlag                  string
		userAgent                 string
		insecure                  bool
		forwardHeadersCrossOrigin bool
		jsonOut                   bool
		failUnder                 float64
		headers                   = headerFlags{}
	)

	flag.StringVar(&urlsFlag, "urls", "", "Comma-separated stream URLs or @file with one URL per line (required)")
	flag.IntVar(&countFlag, "count", 0, "Use only the first N URLs from --urls (0 = all)")
	flag.IntVar(&perURLFlag, "per-url", 0, "Concurrent viewers per URL (overrides --viewers when > 0)")
	flag.IntVar(&viewersFlag, "viewers", 10, "Total concurrent viewers distributed round-robin across URLs")
	flag.DurationVar(&duration, "duration", 30*time.Second, "Sustained stream test duration after ramp-up")
	flag.DurationVar(&ramp, "ramp", 5*time.Second, "Ramp-up window over which viewers start")
	flag.DurationVar(&timeout, "timeout", 15*time.Second, "Dial, TLS handshake, and response header timeout")
	flag.DurationVar(&stallTimeout, "stall-timeout", 0, "Max idle read/playlist stall duration before failing a viewer (0 = --timeout)")
	flag.StringVar(&modeFlag, "mode", "auto", "Stream mode: auto, ts, or hls")
	flag.StringVar(&userAgent, "user-agent", "iptv-load-tester/1.0", "HTTP User-Agent header")
	flag.BoolVar(&insecure, "insecure", false, "Skip TLS certificate verification (staging/self-signed nodes)")
	flag.BoolVar(&forwardHeadersCrossOrigin, "forward-headers-cross-origin", false, "Allow sensitive headers (Authorization/Cookie) to be sent across different origins")
	flag.BoolVar(&jsonOut, "json", false, "Output machine-readable JSON summary")
	flag.Float64Var(&failUnder, "fail-under", 0, "Exit non-zero if raw success rate percentage is below this threshold (0-100)")
	flag.Var(&headers, "header", "Extra HTTP header (repeatable, e.g. -header 'Authorization: Bearer ...')")
	flag.Parse()

	if urlsFlag == "" {
		fmt.Fprintln(os.Stderr, "error: --urls is required")
		flag.Usage()
		os.Exit(2)
	}
	if math.IsNaN(failUnder) || math.IsInf(failUnder, 0) || failUnder < 0 || failUnder > 100 {
		fmt.Fprintf(os.Stderr, "error: --fail-under must be between 0 and 100, got %v\n", failUnder)
		os.Exit(2)
	}
	if countFlag < 0 || perURLFlag < 0 {
		fmt.Fprintln(os.Stderr, "error: --count and --per-url cannot be negative")
		os.Exit(2)
	}
	if duration <= 0 {
		fmt.Fprintln(os.Stderr, "error: --duration must be greater than zero")
		os.Exit(2)
	}
	if ramp < 0 || timeout <= 0 || stallTimeout < 0 {
		fmt.Fprintln(os.Stderr, "error: --ramp/--stall-timeout cannot be negative and --timeout must be positive")
		os.Exit(2)
	}

	mode := loadtest.Mode(strings.ToLower(strings.TrimSpace(modeFlag)))
	if mode != loadtest.ModeAuto && mode != loadtest.ModeTS && mode != loadtest.ModeHLS {
		fmt.Fprintf(os.Stderr, "error: invalid --mode %q (expected auto, ts, or hls)\n", modeFlag)
		os.Exit(2)
	}

	urls, err := loadtest.LoadURLs(urlsFlag, countFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	totalViewers := viewersFlag
	if perURLFlag > 0 {
		if len(urls) > math.MaxInt/perURLFlag {
			fmt.Fprintln(os.Stderr, "error: viewer count overflow")
			os.Exit(2)
		}
		totalViewers = len(urls) * perURLFlag
	}

	cfg := loadtest.Config{
		URLs:                      urls,
		Viewers:                   totalViewers,
		Duration:                  duration,
		Ramp:                      ramp,
		Timeout:                   timeout,
		StallTimeout:              stallTimeout,
		Mode:                      mode,
		UserAgent:                 userAgent,
		Headers:                   headers,
		ForwardHeadersCrossOrigin: forwardHeadersCrossOrigin,
		Insecure:                  insecure,
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	summary := loadtest.Run(ctx, cfg)

	if jsonOut {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(summary); err != nil {
			fmt.Fprintf(os.Stderr, "error encoding JSON output: %v\n", err)
			os.Exit(1)
		}
	} else {
		printSummary(summary)
	}

	if summary.Aborted {
		fmt.Fprintf(os.Stderr, "run aborted (%s): started %d/%d viewers\n", summary.AbortReason, summary.StartedViewers, summary.RequestedViewers)
		os.Exit(1)
	}
	if failUnder > 0 && summary.RawSuccessRatePct < failUnder {
		fmt.Fprintf(os.Stderr, "success rate %.4f%% is below threshold %.2f%%\n", summary.RawSuccessRatePct, failUnder)
		os.Exit(1)
	}
}

func printSummary(s loadtest.Summary) {
	fmt.Println("IPTV Load Tester — Summary")
	fmt.Println("----------------------------------------")
	fmt.Printf("Mode:                 %s\n", s.Mode)
	fmt.Printf("Target URLs:          %d\n", s.URLs)
	fmt.Printf("Viewers:              %d/%d started (ok=%d, failed=%d, success=%.2f%%)\n", s.StartedViewers, s.RequestedViewers, s.OK, s.Failed, s.SuccessRatePct)
	if s.Aborted {
		fmt.Printf("Aborted:              true (%s)\n", s.AbortReason)
	}
	fmt.Printf("Wall Duration:        %.2fs\n", s.DurationSeconds)
	fmt.Printf("Aggregate Throughput: %.2f Mbps (%.2f MB total)\n", s.AggregateMbps, float64(s.TotalBytes)/1_000_000.0)
	fmt.Printf("Per-Viewer Mbps (OK): median=%.2f  min=%.2f\n", s.MbpsPerViewerMedian, s.MbpsPerViewerMin)
	fmt.Printf("TTFB (ms):            p50=%.2f  p95=%.2f  p99=%.2f  max=%.2f\n", s.TTFBP50Ms, s.TTFBP95Ms, s.TTFBP99Ms, s.TTFBMaxMs)
	if s.RedirectP50Ms > 0 {
		fmt.Printf("Redirect (ms):        p50=%.2f  p95=%.2f\n", s.RedirectP50Ms, s.RedirectP95Ms)
	}
	if s.EdgeTTFBP50Ms > 0 {
		fmt.Printf("Edge TTFB (ms):       p50=%.2f  p95=%.2f\n", s.EdgeTTFBP50Ms, s.EdgeTTFBP95Ms)
	}
	if s.TotalSegmentsFetched > 0 {
		fmt.Printf("HLS Segments Fetched: %d\n", s.TotalSegmentsFetched)
	}
	if len(s.Failures) > 0 {
		fmt.Println("Failures:")
		for k, v := range s.Failures {
			fmt.Printf("  %-20s %d\n", k, v)
		}
	}
}
