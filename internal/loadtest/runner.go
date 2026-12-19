package loadtest

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// LoadURLs parses either a comma-separated URL list or an @file path (one URL per line).
func LoadURLs(spec string, limit int) ([]string, error) {
	var raw []string

	if strings.HasPrefix(spec, "@") {
		path := strings.TrimPrefix(spec, "@")
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read urls file %s: %w", path, err)
		}
		scanner := bufio.NewScanner(strings.NewReader(string(data)))
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			raw = append(raw, line)
		}
		if err := scanner.Err(); err != nil {
			return nil, err
		}
	} else {
		for _, part := range strings.Split(spec, ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				raw = append(raw, trimmed)
			}
		}
	}

	var urls []string
	for _, u := range raw {
		parsed, err := url.Parse(u)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return nil, fmt.Errorf("invalid stream url: %q", u)
		}
		urls = append(urls, u)
		if limit > 0 && len(urls) >= limit {
			break
		}
	}

	if len(urls) == 0 {
		return nil, errors.New("no valid stream URLs provided")
	}

	return urls, nil
}

// Run executes the configured load test until the test deadline or ctx cancellation.
func Run(ctx context.Context, cfg Config) Summary {
	if cfg.Timeout <= 0 {
		cfg.Timeout = 15 * time.Second
	}
	if cfg.Duration <= 0 {
		cfg.Duration = 30 * time.Second
	}
	if cfg.MaxRedirects <= 0 {
		cfg.MaxRedirects = 5
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "iptv-load-tester/1.0"
	}
	if cfg.Mode == "" {
		cfg.Mode = ModeAuto
	}

	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   cfg.Timeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSClientConfig:       &tls.Config{InsecureSkipVerify: cfg.Insecure}, //nolint:gosec // explicit opt-in for staging/self-signed nodes
		MaxIdleConns:          max(cfg.Viewers, 64),
		MaxIdleConnsPerHost:   max(cfg.Viewers, 64),
		IdleConnTimeout:       60 * time.Second,
		ResponseHeaderTimeout: cfg.Timeout,
		DisableCompression:    true,
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	wallStart := time.Now()
	deadline := wallStart.Add(cfg.Ramp + cfg.Duration)
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	results := make([]ViewerResult, cfg.Viewers)
	var wg sync.WaitGroup

	var rampStep time.Duration
	if cfg.Ramp > 0 && cfg.Viewers > 1 {
		rampStep = cfg.Ramp / time.Duration(cfg.Viewers)
	}

	for i := 0; i < cfg.Viewers; i++ {
		if i > 0 && rampStep > 0 {
			timer := time.NewTimer(rampStep)
			select {
			case <-runCtx.Done():
				timer.Stop()
				results = results[:i]
				goto wait
			case <-timer.C:
			}
		}

		target := cfg.URLs[i%len(cfg.URLs)]
		wg.Add(1)
		go func(idx int, streamURL string) {
			defer wg.Done()
			results[idx] = runViewer(runCtx, client, cfg, streamURL, deadline)
		}(i, target)
	}

wait:
	wg.Wait()
	return Summarize(cfg, results, time.Since(wallStart))
}

func runViewer(ctx context.Context, client *http.Client, cfg Config, target string, deadline time.Time) ViewerResult {
	start := time.Now()
	res := ViewerResult{URL: target, Mode: cfg.Mode}

	resp, finalURL, hops, redirectDur, streamReqStart, err := openWithRedirects(ctx, client, cfg, target)
	if err != nil {
		res.Error = classifyErr(err)
		res.Elapsed = time.Since(start)
		return res
	}
	res.Redirects = hops
	res.RedirectDuration = redirectDur
	res.StatusCode = resp.StatusCode

	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		res.Error = statusBucket(resp.StatusCode)
		res.Elapsed = time.Since(start)
		return res
	}

	detected := cfg.Mode
	if detected == ModeAuto {
		if isHLSResponse(finalURL, resp.Header.Get("Content-Type")) {
			detected = ModeHLS
		} else {
			detected = ModeTS
		}
	}
	res.Mode = detected

	if detected == ModeHLS {
		return runHLSViewer(ctx, client, cfg, resp, finalURL, start, streamReqStart, deadline, res)
	}

	return runTSViewer(ctx, resp, start, streamReqStart, deadline, res)
}

func runTSViewer(ctx context.Context, resp *http.Response, start, streamReqStart, deadline time.Time, res ViewerResult) ViewerResult {
	defer resp.Body.Close()

	buf := make([]byte, 64*1024)
	n, err := resp.Body.Read(buf)
	if n > 0 {
		now := time.Now()
		res.TTFB = now.Sub(start)
		res.StreamTTFB = now.Sub(streamReqStart)
		res.BytesRead += int64(n)
	}
	if err != nil {
		res.Elapsed = time.Since(start)
		if errors.Is(err, io.EOF) {
			if time.Now().Add(time.Second).Before(deadline) && ctx.Err() == nil {
				res.ClosedEarly = true
				return res
			}
			res.OK = res.BytesRead > 0
			return res
		}
		if ctx.Err() != nil && res.BytesRead > 0 {
			res.OK = true
			return res
		}
		res.Error = classifyErr(err)
		return res
	}

	for {
		select {
		case <-ctx.Done():
			res.OK = true
			res.Elapsed = time.Since(start)
			return res
		default:
		}

		n, err := resp.Body.Read(buf)
		if n > 0 {
			res.BytesRead += int64(n)
		}
		if err != nil {
			res.Elapsed = time.Since(start)
			if ctx.Err() != nil || !time.Now().Add(time.Second).Before(deadline) {
				res.OK = true
				return res
			}
			if errors.Is(err, io.EOF) {
				res.ClosedEarly = true
				return res
			}
			res.Error = classifyErr(err)
			return res
		}
	}
}

func runHLSViewer(ctx context.Context, client *http.Client, cfg Config, firstResp *http.Response, playlistURL string, start, streamReqStart, deadline time.Time, res ViewerResult) ViewerResult {
	bodyBytes, err := io.ReadAll(io.LimitReader(firstResp.Body, 2*1024*1024))
	firstResp.Body.Close()
	if err != nil {
		res.Error = classifyErr(err)
		res.Elapsed = time.Since(start)
		return res
	}
	res.BytesRead += int64(len(bodyBytes))
	now := time.Now()
	res.TTFB = now.Sub(start)
	res.StreamTTFB = now.Sub(streamReqStart)

	mediaURL := playlistURL
	playlistText := string(bodyBytes)

	// If master playlist, pick the first variant stream URI.
	if variant, ok := parseMasterVariant(mediaURL, playlistText); ok {
		mediaURL = variant
		bodyBytes, err = fetchSmall(ctx, client, cfg, mediaURL)
		if err != nil {
			res.Error = classifyErr(err)
			res.Elapsed = time.Since(start)
			return res
		}
		res.BytesRead += int64(len(bodyBytes))
		playlistText = string(bodyBytes)
	}

	seen := make(map[string]struct{}, 32)
	for {
		segments, targetDur, isEndlist := parseMediaPlaylist(mediaURL, playlistText)
		fetchedThisRound := 0

		for _, segURL := range segments {
			if _, ok := seen[segURL]; ok {
				continue
			}
			seen[segURL] = struct{}{}

			segBytes, err := fetchSegment(ctx, client, cfg, segURL)
			if err != nil {
				if ctx.Err() != nil && res.SegmentsFetched > 0 {
					res.OK = true
					res.Elapsed = time.Since(start)
					return res
				}
				res.Error = classifyErr(err)
				res.Elapsed = time.Since(start)
				return res
			}
			res.BytesRead += segBytes
			res.SegmentsFetched++
			fetchedThisRound++

			if ctx.Err() != nil || !time.Now().Before(deadline) {
				res.OK = res.SegmentsFetched > 0
				res.Elapsed = time.Since(start)
				return res
			}
		}

		if isEndlist {
			res.OK = res.SegmentsFetched > 0
			res.Elapsed = time.Since(start)
			return res
		}

		waitFor := targetDur / 2
		if waitFor < 500*time.Millisecond {
			waitFor = 500 * time.Millisecond
		}
		if fetchedThisRound > 0 && waitFor > 2*time.Second {
			waitFor = 2 * time.Second
		}

		timer := time.NewTimer(waitFor)
		select {
		case <-ctx.Done():
			timer.Stop()
			res.OK = res.SegmentsFetched > 0
			res.Elapsed = time.Since(start)
			return res
		case <-timer.C:
		}

		bodyBytes, err = fetchSmall(ctx, client, cfg, mediaURL)
		if err != nil {
			if ctx.Err() != nil && res.SegmentsFetched > 0 {
				res.OK = true
				res.Elapsed = time.Since(start)
				return res
			}
			res.Error = classifyErr(err)
			res.Elapsed = time.Since(start)
			return res
		}
		res.BytesRead += int64(len(bodyBytes))
		playlistText = string(bodyBytes)
	}
}

func openWithRedirects(ctx context.Context, client *http.Client, cfg Config, target string) (*http.Response, string, int, time.Duration, time.Time, error) {
	current := target
	start := time.Now()
	var redirectDur time.Duration

	for hop := 0; hop <= cfg.MaxRedirects; hop++ {
		reqStart := time.Now()
		req, err := newRequest(ctx, cfg, current)
		if err != nil {
			return nil, current, hop, redirectDur, reqStart, err
		}

		resp, err := client.Do(req)
		if err != nil {
			return nil, current, hop, redirectDur, reqStart, err
		}

		if resp.StatusCode == http.StatusMovedPermanently ||
			resp.StatusCode == http.StatusFound ||
			resp.StatusCode == http.StatusTemporaryRedirect ||
			resp.StatusCode == http.StatusPermanentRedirect {
			loc := resp.Header.Get("Location")
			io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			resp.Body.Close()

			if loc == "" {
				return nil, current, hop, redirectDur, reqStart, errors.New("redirect missing Location header")
			}
			nextURL, err := resolveURL(current, loc)
			if err != nil {
				return nil, current, hop, redirectDur, reqStart, err
			}
			redirectDur = time.Since(start)
			current = nextURL
			continue
		}

		return resp, current, hop, redirectDur, reqStart, nil
	}

	return nil, current, cfg.MaxRedirects, redirectDur, time.Now(), errors.New("too_many_redirects")
}

func fetchSmall(ctx context.Context, client *http.Client, cfg Config, target string) ([]byte, error) {
	resp, _, _, _, _, err := openWithRedirects(ctx, client, cfg, target)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("http_%d", resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
}

func fetchSegment(ctx context.Context, client *http.Client, cfg Config, target string) (int64, error) {
	resp, _, _, _, _, err := openWithRedirects(ctx, client, cfg, target)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return 0, fmt.Errorf("http_%d", resp.StatusCode)
	}
	return io.Copy(io.Discard, resp.Body)
}

func newRequest(ctx context.Context, cfg Config, target string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", cfg.UserAgent)
	for k, v := range cfg.Headers {
		req.Header.Set(k, v)
	}
	return req, nil
}

func resolveURL(base, ref string) (string, error) {
	b, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	r, err := url.Parse(ref)
	if err != nil {
		return "", err
	}
	return b.ResolveReference(r).String(), nil
}

func isHLSResponse(rawURL, contentType string) bool {
	ct := strings.ToLower(contentType)
	if strings.Contains(ct, "mpegurl") {
		return true
	}
	u, err := url.Parse(rawURL)
	if err == nil && strings.HasSuffix(strings.ToLower(u.Path), ".m3u8") {
		return true
	}
	return false
}

func parseMasterVariant(baseURL, content string) (string, bool) {
	expectURI := false
	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#EXT-X-STREAM-INF:") {
			expectURI = true
			continue
		}
		if expectURI && !strings.HasPrefix(line, "#") {
			resolved, err := resolveURL(baseURL, line)
			if err == nil {
				return resolved, true
			}
			return "", false
		}
	}
	return "", false
}

func parseMediaPlaylist(baseURL, content string) (segments []string, targetDuration time.Duration, endlist bool) {
	targetDuration = 4 * time.Second
	scanner := bufio.NewScanner(strings.NewReader(content))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#EXT-X-TARGETDURATION:") {
			raw := strings.TrimPrefix(line, "#EXT-X-TARGETDURATION:")
			if secs, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && secs > 0 {
				targetDuration = time.Duration(secs) * time.Second
			}
			continue
		}
		if line == "#EXT-X-ENDLIST" {
			endlist = true
			continue
		}
		if strings.HasPrefix(line, "#") {
			continue
		}
		if resolved, err := resolveURL(baseURL, line); err == nil {
			segments = append(segments, resolved)
		}
	}
	return segments, targetDuration, endlist
}

func classifyErr(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	if strings.HasPrefix(msg, "http_") || msg == "too_many_redirects" {
		return msg
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	if strings.Contains(strings.ToLower(msg), "connection refused") {
		return "connection_refused"
	}
	if strings.Contains(strings.ToLower(msg), "reset by peer") {
		return "connection_reset"
	}
	return "network_error"
}
