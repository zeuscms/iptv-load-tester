package loadtest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadURLsFromListAndFile(t *testing.T) {
	urls, err := LoadURLs("http://example.com/a.ts, https://example.com/b.m3u8", 0)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(urls) != 2 {
		t.Fatalf("expected 2 urls, got %d", len(urls))
	}

	dir := t.TempDir()
	listFile := filepath.Join(dir, "streams.txt")
	content := "# comment\nhttp://127.0.0.1/ch1.ts\n\nhttp://127.0.0.1/ch2.ts\nhttp://127.0.0.1/ch3.ts\n"
	if err := os.WriteFile(listFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	limited, err := LoadURLs("@"+listFile, 2)
	if err != nil {
		t.Fatalf("unexpected error reading @file: %v", err)
	}
	if len(limited) != 2 || limited[1] != "http://127.0.0.1/ch2.ts" {
		t.Fatalf("unexpected limited urls: %+v", limited)
	}

	if _, err := LoadURLs("not-a-url", 0); err == nil {
		t.Fatal("expected error for invalid URL")
	}
}

func TestRunMPEGTSWithRedirect(t *testing.T) {
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "video/mp2t")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		chunk := make([]byte, 16*1024)
		for i := 0; i < 40; i++ {
			select {
			case <-r.Context().Done():
				return
			default:
			}
			_, _ = w.Write(chunk)
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(25 * time.Millisecond)
		}
	}))
	defer edge.Close()

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, edge.URL+"/stream.ts", http.StatusFound)
	}))
	defer origin.Close()

	summary := Run(context.Background(), Config{
		URLs:     []string{origin.URL + "/live/1.ts"},
		Viewers:  6,
		Duration: 450 * time.Millisecond,
		Ramp:     100 * time.Millisecond,
		Timeout:  5 * time.Second,
		Mode:     ModeAuto,
	})

	if summary.Viewers != 6 || summary.OK != 6 || summary.Failed != 0 {
		t.Fatalf("expected 6/6 ok viewers, got %+v", summary)
	}
	if summary.SuccessRatePct != 100 {
		t.Fatalf("expected 100%% success rate, got %.2f", summary.SuccessRatePct)
	}
	if summary.TotalBytes == 0 || summary.TTFBP50Ms <= 0 || summary.RedirectP50Ms <= 0 {
		t.Fatalf("expected non-zero bytes/TTFB/redirect metrics: %+v", summary)
	}
}

func TestRunHLSWithMasterAndMediaPlaylists(t *testing.T) {
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/master.m3u8":
			w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
			_, _ = w.Write([]byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2500000\nvariant.m3u8\n"))
		case "/variant.m3u8":
			w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
			_, _ = w.Write([]byte("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1.0,\nseg1.ts\n#EXTINF:1.0,\nseg2.ts\n#EXT-X-ENDLIST\n"))
		case "/seg1.ts", "/seg2.ts":
			w.Header().Set("Content-Type", "video/mp2t")
			_, _ = w.Write([]byte(strings.Repeat("0123456789abcdef", 1024)))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	summary := Run(context.Background(), Config{
		URLs:     []string{srv.URL + "/master.m3u8"},
		Viewers:  4,
		Duration: 2 * time.Second,
		Ramp:     50 * time.Millisecond,
		Timeout:  5 * time.Second,
		Mode:     ModeAuto,
	})

	if summary.OK != 4 || summary.Failed != 0 {
		t.Fatalf("expected 4/4 HLS viewers ok, got %+v", summary)
	}
	if summary.TotalSegmentsFetched != 8 {
		t.Fatalf("expected 8 segments fetched (4 viewers * 2 segments), got %d", summary.TotalSegmentsFetched)
	}
}

func TestRunRecordsHTTPErrorsAndEarlyClose(t *testing.T) {
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "forbidden", http.StatusForbidden)
	}))
	defer errSrv.Close()

	summary := Run(context.Background(), Config{
		URLs:     []string{errSrv.URL + "/live/denied.ts"},
		Viewers:  3,
		Duration: 300 * time.Millisecond,
		Timeout:  5 * time.Second,
		Mode:     ModeTS,
	})

	if summary.OK != 0 || summary.Failed != 3 {
		t.Fatalf("expected 0/3 ok, got %+v", summary)
	}
	if summary.Failures["http_403"] != 3 {
		t.Fatalf("expected 3 http_403 failures, got %+v", summary.Failures)
	}
}
