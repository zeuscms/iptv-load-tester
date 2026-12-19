package loadtest

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestLoadURLsCommaAndFile(t *testing.T) {
	urls, err := LoadURLs("http://a.example/1.ts, https://b.example/2.m3u8", 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(urls) != 2 {
		t.Fatalf("expected 2 urls, got %d", len(urls))
	}

	dir := t.TempDir()
	p := filepath.Join(dir, "urls.txt")
	content := "# comment\nhttp://a.example/1.ts\n\nhttps://b.example/2.m3u8\nhttp://c.example/3.ts\n"
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	urls, err = LoadURLs("@"+p, 2)
	if err != nil {
		t.Fatalf("unexpected file error: %v", err)
	}
	if len(urls) != 2 {
		t.Fatalf("expected limit 2, got %d", len(urls))
	}

	if _, err := LoadURLs("http://a.example/1.ts", -1); err == nil {
		t.Fatal("expected error for negative limit")
	}
}

func TestConfigValidate(t *testing.T) {
	if err := (Config{}).Validate(); err == nil {
		t.Fatal("expected error for empty URLs")
	}
	if err := (Config{URLs: []string{"http://a"}, Viewers: 0}).Validate(); err == nil {
		t.Fatal("expected error for 0 viewers")
	}
	if err := (Config{URLs: []string{"http://a"}, Viewers: 1, Ramp: -time.Second}).Validate(); err == nil {
		t.Fatal("expected error for negative ramp")
	}
	if err := (Config{URLs: []string{"http://a"}, Viewers: 1, Mode: "rtmp"}).Validate(); err == nil {
		t.Fatal("expected error for invalid mode")
	}
}

func TestRunTSWithRedirect(t *testing.T) {
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		flusher, _ := w.(http.Flusher)
		chunk := make([]byte, 16*1024)
		for i := 0; i < len(chunk); i += 188 {
			chunk[i] = 0x47
		}
		for {
			select {
			case <-r.Context().Done():
				return
			default:
				if _, err := w.Write(chunk); err != nil {
					return
				}
				if flusher != nil {
					flusher.Flush()
				}
				time.Sleep(15 * time.Millisecond)
			}
		}
	}))
	defer edge.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, edge.URL+"/stream/1.ts", http.StatusFound)
	}))
	defer origin.Close()

	summary := Run(context.Background(), Config{
		URLs:         []string{origin.URL + "/live/1.ts"},
		Viewers:      4,
		Duration:     450 * time.Millisecond,
		Ramp:         100 * time.Millisecond,
		Timeout:      2 * time.Second,
		StallTimeout: 2 * time.Second,
		Mode:         ModeAuto,
	})

	if summary.Aborted {
		t.Fatalf("unexpected abort: %+v", summary)
	}
	if summary.OK != 4 || summary.Failed != 0 {
		t.Fatalf("expected 4 OK, 0 failed; got %+v", summary)
	}
	if summary.TotalBytes == 0 {
		t.Fatalf("expected non-zero TotalBytes; got %+v", summary)
	}
	if summary.RedirectP50Ms <= 0 {
		t.Fatalf("expected RedirectP50Ms > 0; got %+v", summary)
	}
}

func TestRampCancellationNoDataRaceAndMarkedAborted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		chunk := bytes.Repeat([]byte{0x47}, 188)
		for {
			select {
			case <-r.Context().Done():
				return
			default:
				if _, err := w.Write(chunk); err != nil {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()

	summary := Run(ctx, Config{
		URLs:         []string{srv.URL + "/live.ts"},
		Viewers:      20,
		Duration:     2 * time.Second,
		Ramp:         1 * time.Second,
		Timeout:      2 * time.Second,
		StallTimeout: 2 * time.Second,
		Mode:         ModeTS,
	})

	if !summary.Aborted {
		t.Fatalf("expected Aborted=true on parent cancel, got %+v", summary)
	}
	if summary.OK != 0 {
		t.Fatalf("canceled viewers must not be counted as OK, got %+v", summary)
	}
	if summary.RequestedViewers != 20 {
		t.Fatalf("expected RequestedViewers=20, got %d", summary.RequestedViewers)
	}
}

func TestSensitiveHeadersNotForwardedCrossOrigin(t *testing.T) {
	var leakedAuth atomic.Value
	var gotCustom atomic.Value

	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leakedAuth.Store(r.Header.Get("Authorization"))
		gotCustom.Store(r.Header.Get("X-Client-Region"))
		w.Header().Set("Content-Type", "video/mp2t")
		flusher, _ := w.(http.Flusher)
		chunk := bytes.Repeat([]byte{0x47}, 188)
		for {
			select {
			case <-r.Context().Done():
				return
			default:
				if _, err := w.Write(chunk); err != nil {
					return
				}
				if flusher != nil {
					flusher.Flush()
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
	}))
	defer edge.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-token" {
			http.Error(w, "missing auth on origin", http.StatusUnauthorized)
			return
		}
		http.Redirect(w, r, edge.URL+"/edge.ts", http.StatusFound)
	}))
	defer origin.Close()

	summary := Run(context.Background(), Config{
		URLs:     []string{origin.URL + "/live.ts"},
		Viewers:  1,
		Duration: 150 * time.Millisecond,
		Timeout:  2 * time.Second,
		Headers: map[string]string{
			"Authorization":   "Bearer secret-token",
			"X-Client-Region": "eu-central",
		},
	})

	if summary.OK != 1 {
		t.Fatalf("expected OK=1, got %+v", summary)
	}
	if leaked, _ := leakedAuth.Load().(string); leaked != "" {
		t.Fatalf("Authorization header leaked to cross-origin edge: %q", leaked)
	}
	if custom, _ := gotCustom.Load().(string); custom != "eu-central" {
		t.Fatalf("non-sensitive header should still be sent, got %q", custom)
	}
}

func TestTSStalledAfterFirstPacketFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		flusher, _ := w.(http.Flusher)
		_, _ = w.Write(bytes.Repeat([]byte{0x47}, 188))
		if flusher != nil {
			flusher.Flush()
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	summary := Run(context.Background(), Config{
		URLs:         []string{srv.URL + "/stalled.ts"},
		Viewers:      1,
		Duration:     900 * time.Millisecond,
		Timeout:      2 * time.Second,
		StallTimeout: 180 * time.Millisecond,
		Mode:         ModeTS,
	})

	if summary.OK != 0 || summary.Failures["stream_stalled"] != 1 {
		t.Fatalf("expected stream_stalled failure, got %+v", summary)
	}
}

func TestTSEarlyEOFFailsEvenInShortRun(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		_, _ = w.Write(bytes.Repeat([]byte{0x47}, 188))
	}))
	defer srv.Close()

	summary := Run(context.Background(), Config{
		URLs:         []string{srv.URL + "/early.ts"},
		Viewers:      1,
		Duration:     400 * time.Millisecond,
		Timeout:      2 * time.Second,
		StallTimeout: 2 * time.Second,
		Mode:         ModeTS,
	})

	if summary.OK != 0 || summary.Failures["closed_early"] != 1 {
		t.Fatalf("expected closed_early failure, got %+v", summary)
	}
}

func TestRunHLSRedirectedVariantAndByteRange(t *testing.T) {
	var rangeHeader atomic.Value

	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/cdn/v1/playlist.m3u8":
			w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
			fmt.Fprint(w, "#EXTM3U\n#EXT-X-VERSION:4\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:10\n#EXTINF:2.0,\n#EXT-X-BYTERANGE:1024@0\nseg.ts\n#EXTINF:2.0,\n#EXT-X-BYTERANGE:1024@1024\nseg.ts\n#EXT-X-ENDLIST\n")
		case "/cdn/v1/seg.ts":
			rangeHeader.Store(r.Header.Get("Range"))
			w.Header().Set("Content-Type", "video/mp2t")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(bytes.Repeat([]byte{0x47}, 1024))
		default:
			http.NotFound(w, r)
		}
	}))
	defer cdn.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/master.m3u8":
			w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
			fmt.Fprint(w, "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2000000\n/redirect-variant.m3u8\n")
		case "/redirect-variant.m3u8":
			http.Redirect(w, r, cdn.URL+"/cdn/v1/playlist.m3u8", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer origin.Close()

	summary := Run(context.Background(), Config{
		URLs:     []string{origin.URL + "/master.m3u8"},
		Viewers:  2,
		Duration: 2 * time.Second,
		Timeout:  2 * time.Second,
		Mode:     ModeAuto,
	})

	if summary.OK != 2 || summary.TotalSegmentsFetched != 4 {
		t.Fatalf("expected 2 OK viewers and 4 byte-range segments, got %+v", summary)
	}
	if rh, _ := rangeHeader.Load().(string); !strings.HasPrefix(rh, "bytes=") {
		t.Fatalf("expected Range header on BYTERANGE segment, got %q", rh)
	}
}

func TestHLSEmptySegmentFails(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/index.m3u8":
			w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
			fmt.Fprint(w, "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXTINF:2.0,\nempty.ts\n#EXT-X-ENDLIST\n")
		case "/empty.ts":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	summary := Run(context.Background(), Config{
		URLs:     []string{srv.URL + "/index.m3u8"},
		Viewers:  1,
		Duration: 1 * time.Second,
		Timeout:  2 * time.Second,
		Mode:     ModeHLS,
	})

	if summary.OK != 0 || summary.Failures["empty_segment"] != 1 {
		t.Fatalf("expected empty_segment failure, got %+v", summary)
	}
}

func TestSummarizeRawSuccessRateAndEvenMedian(t *testing.T) {
	results := make([]ViewerResult, 4)
	for i, mbps := range []float64{1, 3, 7, 9} {
		results[i] = ViewerResult{
			OK:        true,
			Elapsed:   time.Second,
			BytesRead: int64(mbps * 1_000_000 / 8),
		}
	}
	summary := Summarize(Config{Viewers: 4, URLs: []string{"http://a"}}, results, time.Second)
	if summary.MbpsPerViewerMedian != 5.0 {
		t.Fatalf("expected true median 5.0 for [1,3,7,9], got %.2f", summary.MbpsPerViewerMedian)
	}

	// 1 failure in 30,000 viewers rounds SuccessRatePct to 100.00, but RawSuccessRatePct < 100.
	big := make([]ViewerResult, 30000)
	for i := range big {
		big[i] = ViewerResult{OK: i != 0}
	}
	s2 := Summarize(Config{Viewers: 30000, URLs: []string{"http://a"}}, big, time.Second)
	if s2.RawSuccessRatePct >= 100.0 {
		t.Fatalf("expected RawSuccessRatePct < 100, got %f", s2.RawSuccessRatePct)
	}
}
