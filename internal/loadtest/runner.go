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
	"sync/atomic"
	"time"
)

const (
	maxPlaylistBytes = 2 * 1024 * 1024
	maxSeenSegments  = 256
)

var (
	errPlaylistTooLarge = errors.New("playlist_too_large")
	errEmptySegment     = errors.New("empty_segment")
	errTooManyRedirects = errors.New("too_many_redirects")
)

type hlsByteRange struct {
	Start int64
	End   int64
}

type hlsSegment struct {
	URL       string
	Key       string
	ByteRange *hlsByteRange
}

// LoadURLs parses either a comma-separated URL list or an @file path (one URL per line).
func LoadURLs(spec string, limit int) ([]string, error) {
	if limit < 0 {
		return nil, errors.New("limit cannot be negative")
	}

	var raw []string

	if strings.HasPrefix(spec, "@") {
		path := strings.TrimPrefix(spec, "@")
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read urls file %s: %w", path, err)
		}
		scanner := bufio.NewScanner(strings.NewReader(string(data)))
		scanner.Buffer(make([]byte, 64*1024), 512*1024)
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
		scheme := strings.ToLower(parsed.Scheme)
		if err != nil || (scheme != "http" && scheme != "https") || parsed.Hostname() == "" {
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
	if err := cfg.Validate(); err != nil {
		return Summary{
			Mode:        cfg.Mode,
			URLs:        len(cfg.URLs),
			Aborted:     true,
			AbortReason: err.Error(),
		}
	}

	if cfg.Timeout == 0 {
		cfg.Timeout = 15 * time.Second
	}
	if cfg.StallTimeout == 0 {
		cfg.StallTimeout = cfg.Timeout
	}
	if cfg.Duration == 0 {
		cfg.Duration = 30 * time.Second
	}
	if cfg.MaxRedirects == 0 {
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
		TLSHandshakeTimeout:   cfg.Timeout,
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
	started := 0

	for i := 0; i < cfg.Viewers; i++ {
		if i > 0 && cfg.Ramp > 0 && cfg.Viewers > 1 {
			scheduled := wallStart.Add(time.Duration(float64(cfg.Ramp) * float64(i) / float64(cfg.Viewers)))
			if wait := time.Until(scheduled); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-runCtx.Done():
					timer.Stop()
					goto wait
				case <-timer.C:
				}
			}
		}

		if runCtx.Err() != nil {
			goto wait
		}

		target := cfg.URLs[i%len(cfg.URLs)]
		idx := i
		started++
		wg.Add(1)
		go func(slot int, streamURL string) {
			defer wg.Done()
			results[slot] = runViewer(ctx, runCtx, client, cfg, streamURL, deadline)
		}(idx, target)
	}

wait:
	wg.Wait()
	summary := Summarize(cfg, results[:started], time.Since(wallStart))
	if ctx.Err() != nil {
		summary.Aborted = true
		summary.AbortReason = classifyErr(ctx.Err())
	} else if started < cfg.Viewers {
		summary.Aborted = true
		summary.AbortReason = "ramp_deadline_exceeded"
	}
	return summary
}

func runViewer(parentCtx, runCtx context.Context, client *http.Client, cfg Config, target string, deadline time.Time) ViewerResult {
	start := time.Now()
	res := ViewerResult{URL: target, Mode: cfg.Mode}

	// Per-viewer cancelable context so TS stall watchdog can abort blocked reads.
	viewerCtx, viewerCancel := context.WithCancel(runCtx)
	defer viewerCancel()

	resp, finalURL, hops, redirectDur, streamReqStart, headerAt, err := openWithRedirects(viewerCtx, client, cfg, target, target)
	res.Redirects = hops
	res.RedirectDuration = redirectDur
	if err != nil {
		if parentCtx.Err() != nil {
			res.Canceled = true
			res.Error = "canceled"
		} else {
			res.Error = classifyErr(err)
		}
		res.Elapsed = time.Since(start)
		return res
	}
	res.StatusCode = resp.StatusCode

	if resp.StatusCode != http.StatusOK {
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
		return runHLSViewer(parentCtx, viewerCtx, client, cfg, resp, target, finalURL, start, streamReqStart, headerAt, deadline, res)
	}

	return runTSViewer(parentCtx, runCtx, viewerCancel, resp, cfg.StallTimeout, start, streamReqStart, res)
}

func runTSViewer(parentCtx, runCtx context.Context, cancelReq context.CancelFunc, resp *http.Response, stallTimeout time.Duration, start, streamReqStart time.Time, res ViewerResult) ViewerResult {
	defer resp.Body.Close()

	var stalled atomic.Bool
	var stallTimer *time.Timer
	if stallTimeout > 0 {
		stallTimer = time.AfterFunc(stallTimeout, func() {
			if runCtx.Err() == nil {
				stalled.Store(true)
				cancelReq()
				_ = resp.Body.Close()
			}
		})
		defer stallTimer.Stop()
	}

	resetStall := func() {
		if stallTimer != nil {
			stallTimer.Reset(stallTimeout)
		}
	}

	buf := make([]byte, 64*1024)
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if res.BytesRead == 0 {
				now := time.Now()
				res.TTFB = now.Sub(start)
				res.StreamTTFB = now.Sub(streamReqStart)
			}
			res.BytesRead += int64(n)
			resetStall()
		}

		if err != nil {
			res.Elapsed = time.Since(start)
			if stalled.Load() {
				res.Error = "stream_stalled"
				return res
			}
			if parentCtx.Err() != nil {
				res.Canceled = true
				res.Error = "canceled"
				return res
			}
			if runCtx.Err() == context.DeadlineExceeded {
				if res.BytesRead > 0 {
					res.OK = true
				} else {
					res.Error = "no_media"
				}
				return res
			}
			if errors.Is(err, io.EOF) {
				res.ClosedEarly = true
				res.Error = "closed_early"
				return res
			}
			res.Error = classifyErr(err)
			return res
		}

		if runCtx.Err() != nil {
			res.Elapsed = time.Since(start)
			if parentCtx.Err() != nil {
				res.Canceled = true
				res.Error = "canceled"
				return res
			}
			res.OK = res.BytesRead > 0
			if !res.OK {
				res.Error = "no_media"
			}
			return res
		}
	}
}

func runHLSViewer(parentCtx, runCtx context.Context, client *http.Client, cfg Config, firstResp *http.Response, originURL, playlistURL string, start, streamReqStart, headerAt, deadline time.Time, res ViewerResult) ViewerResult {
	// Record playlist response-header TTFB before draining the full body.
	res.TTFB = headerAt.Sub(start)
	res.StreamTTFB = headerAt.Sub(streamReqStart)

	bodyBytes, err := readLimitedBody(firstResp.Body, maxPlaylistBytes)
	firstResp.Body.Close()
	if err != nil {
		res.Error = classifyErr(err)
		res.Elapsed = time.Since(start)
		return res
	}
	res.BytesRead += int64(len(bodyBytes))

	mediaURL := playlistURL
	playlistText := string(bodyBytes)

	// If master playlist, pick the first variant stream URI and preserve its final redirected URL.
	if variant, ok, parseErr := parseMasterVariant(mediaURL, playlistText); parseErr != nil {
		res.Error = "invalid_playlist"
		res.Elapsed = time.Since(start)
		return res
	} else if ok {
		bodyBytes, effectiveURL, fetchErr := fetchSmall(runCtx, client, cfg, originURL, variant)
		if fetchErr != nil {
			return finalizeHLSErr(parentCtx, runCtx, start, res, fetchErr)
		}
		mediaURL = effectiveURL
		res.BytesRead += int64(len(bodyBytes))
		playlistText = string(bodyBytes)
	}

	seen := newBoundedSet(maxSeenSegments)
	lastProgressAt := time.Now()
	var mapFetched string

	for {
		segments, mapURL, targetDur, isEndlist, parseErr := parseMediaPlaylist(mediaURL, playlistText)
		if parseErr != nil {
			res.Error = "invalid_playlist"
			res.Elapsed = time.Since(start)
			return res
		}

		if mapURL != "" && mapURL != mapFetched {
			mapBytes, fetchErr := fetchSegment(runCtx, client, cfg, originURL, hlsSegment{URL: mapURL})
			res.BytesRead += mapBytes
			if fetchErr != nil {
				return finalizeHLSErr(parentCtx, runCtx, start, res, fetchErr)
			}
			mapFetched = mapURL
		}

		fetchedThisRound := 0
		for _, seg := range segments {
			if seen.Has(seg.Key) {
				continue
			}
			seen.Add(seg.Key)

			segBytes, fetchErr := fetchSegment(runCtx, client, cfg, originURL, seg)
			res.BytesRead += segBytes
			if fetchErr != nil {
				return finalizeHLSErr(parentCtx, runCtx, start, res, fetchErr)
			}
			if segBytes == 0 {
				res.Error = "empty_segment"
				res.Elapsed = time.Since(start)
				return res
			}

			res.SegmentsFetched++
			fetchedThisRound++
			lastProgressAt = time.Now()

			if parentCtx.Err() != nil {
				res.Canceled = true
				res.Error = "canceled"
				res.Elapsed = time.Since(start)
				return res
			}
			if runCtx.Err() == context.DeadlineExceeded || !time.Now().Before(deadline) {
				res.OK = res.SegmentsFetched > 0
				if !res.OK {
					res.Error = "no_media"
				}
				res.Elapsed = time.Since(start)
				return res
			}
		}

		if isEndlist {
			res.OK = res.SegmentsFetched > 0
			if !res.OK {
				res.Error = "no_media"
			}
			res.Elapsed = time.Since(start)
			return res
		}

		if fetchedThisRound == 0 && cfg.StallTimeout > 0 && time.Since(lastProgressAt) >= cfg.StallTimeout {
			res.Error = "playlist_stalled"
			res.Elapsed = time.Since(start)
			return res
		}

		// RFC 8216 §6.3.4: wait targetDuration when playlist changed, half when unchanged.
		waitFor := targetDur
		if fetchedThisRound == 0 {
			waitFor = targetDur / 2
		}
		if waitFor < 500*time.Millisecond {
			waitFor = 500 * time.Millisecond
		}
		if cfg.StallTimeout > 0 && waitFor > cfg.StallTimeout/2 {
			half := cfg.StallTimeout / 2
			if half >= 100*time.Millisecond {
				waitFor = half
			}
		}

		timer := time.NewTimer(waitFor)
		select {
		case <-runCtx.Done():
			timer.Stop()
			res.Elapsed = time.Since(start)
			if parentCtx.Err() != nil {
				res.Canceled = true
				res.Error = "canceled"
				return res
			}
			if res.SegmentsFetched > 0 && (cfg.StallTimeout <= 0 || time.Since(lastProgressAt) < cfg.StallTimeout) {
				res.OK = true
			} else if res.SegmentsFetched > 0 {
				res.Error = "playlist_stalled"
			} else {
				res.Error = "no_media"
			}
			return res
		case <-timer.C:
		}

		bodyBytes, effectiveURL, fetchErr := fetchSmall(runCtx, client, cfg, originURL, mediaURL)
		if fetchErr != nil {
			return finalizeHLSErr(parentCtx, runCtx, start, res, fetchErr)
		}
		mediaURL = effectiveURL
		res.BytesRead += int64(len(bodyBytes))
		playlistText = string(bodyBytes)
	}
}

func finalizeHLSErr(parentCtx, runCtx context.Context, start time.Time, res ViewerResult, err error) ViewerResult {
	res.Elapsed = time.Since(start)
	if parentCtx.Err() != nil {
		res.Canceled = true
		res.Error = "canceled"
		return res
	}
	if runCtx.Err() == context.DeadlineExceeded && res.SegmentsFetched > 0 {
		res.OK = true
		return res
	}
	res.Error = classifyErr(err)
	return res
}

func openWithRedirects(ctx context.Context, client *http.Client, cfg Config, originURL, target string) (*http.Response, string, int, time.Duration, time.Time, time.Time, error) {
	current := target
	start := time.Now()
	var redirectDur time.Duration

	for hop := 0; hop <= cfg.MaxRedirects; hop++ {
		reqStart := time.Now()
		req, err := newRequest(ctx, cfg, originURL, current)
		if err != nil {
			return nil, current, hop, redirectDur, reqStart, time.Time{}, err
		}

		resp, err := client.Do(req)
		if err != nil {
			return nil, current, hop, redirectDur, reqStart, time.Time{}, err
		}
		headerAt := time.Now()

		if resp.StatusCode == http.StatusMovedPermanently ||
			resp.StatusCode == http.StatusFound ||
			resp.StatusCode == http.StatusSeeOther ||
			resp.StatusCode == http.StatusTemporaryRedirect ||
			resp.StatusCode == http.StatusPermanentRedirect {
			loc := resp.Header.Get("Location")
			resp.Body.Close()

			if loc == "" {
				return nil, current, hop, redirectDur, reqStart, headerAt, errors.New("redirect missing Location header")
			}
			nextURL, err := resolveURL(current, loc)
			if err != nil {
				return nil, current, hop, redirectDur, reqStart, headerAt, err
			}
			redirectDur = time.Since(start)
			current = nextURL
			continue
		}

		return resp, current, hop, redirectDur, reqStart, headerAt, nil
	}

	return nil, current, cfg.MaxRedirects, redirectDur, time.Now(), time.Time{}, errTooManyRedirects
}

func fetchSmall(ctx context.Context, client *http.Client, cfg Config, originURL, target string) ([]byte, string, error) {
	resp, finalURL, _, _, _, _, err := openWithRedirects(ctx, client, cfg, originURL, target)
	if err != nil {
		return nil, target, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, finalURL, fmt.Errorf("http_%d", resp.StatusCode)
	}
	data, err := readLimitedBody(resp.Body, maxPlaylistBytes)
	return data, finalURL, err
}

func fetchSegment(ctx context.Context, client *http.Client, cfg Config, originURL string, seg hlsSegment) (int64, error) {
	reqCtx := ctx
	var cancel context.CancelFunc
	if cfg.StallTimeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, cfg.StallTimeout)
		defer cancel()
	}

	current := seg.URL
	for hop := 0; hop <= cfg.MaxRedirects; hop++ {
		req, err := newRequest(reqCtx, cfg, originURL, current)
		if err != nil {
			return 0, err
		}
		if seg.ByteRange != nil {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", seg.ByteRange.Start, seg.ByteRange.End))
		}

		resp, err := client.Do(req)
		if err != nil {
			return 0, err
		}

		if resp.StatusCode == http.StatusMovedPermanently ||
			resp.StatusCode == http.StatusFound ||
			resp.StatusCode == http.StatusSeeOther ||
			resp.StatusCode == http.StatusTemporaryRedirect ||
			resp.StatusCode == http.StatusPermanentRedirect {
			loc := resp.Header.Get("Location")
			resp.Body.Close()
			if loc == "" {
				return 0, errors.New("redirect missing Location header")
			}
			nextURL, err := resolveURL(current, loc)
			if err != nil {
				return 0, err
			}
			current = nextURL
			continue
		}

		defer resp.Body.Close()
		okStatus := resp.StatusCode == http.StatusOK || (seg.ByteRange != nil && resp.StatusCode == http.StatusPartialContent)
		if !okStatus {
			return 0, fmt.Errorf("http_%d", resp.StatusCode)
		}

		n, copyErr := io.Copy(io.Discard, resp.Body)
		if copyErr != nil {
			return n, copyErr
		}
		if n == 0 {
			return 0, errEmptySegment
		}
		return n, nil
	}

	return 0, errTooManyRedirects
}

func readLimitedBody(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, errPlaylistTooLarge
	}
	return data, nil
}

func newRequest(ctx context.Context, cfg Config, originURL, target string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", cfg.UserAgent)

	sameOrig, downgrade := compareOrigins(originURL, target)
	for k, v := range cfg.Headers {
		if isSensitiveHeader(k) {
			if downgrade {
				continue
			}
			if !sameOrig && !cfg.ForwardHeadersCrossOrigin {
				continue
			}
		}
		req.Header.Set(k, v)
	}
	return req, nil
}

func isSensitiveHeader(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "authorization", "proxy-authorization", "cookie", "x-api-key", "x-auth-token", "x-access-token", "api-key":
		return true
	default:
		return false
	}
}

func compareOrigins(originRaw, targetRaw string) (sameOrigin bool, httpsToHTTP bool) {
	o, err1 := url.Parse(originRaw)
	t, err2 := url.Parse(targetRaw)
	if err1 != nil || err2 != nil {
		return false, false
	}
	oScheme := strings.ToLower(o.Scheme)
	tScheme := strings.ToLower(t.Scheme)
	if oScheme == "https" && tScheme == "http" {
		return false, true
	}
	sameOrigin = oScheme == tScheme &&
		strings.EqualFold(o.Hostname(), t.Hostname()) &&
		effectivePort(o) == effectivePort(t)
	return sameOrigin, false
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if strings.EqualFold(u.Scheme, "https") {
		return "443"
	}
	if strings.EqualFold(u.Scheme, "http") {
		return "80"
	}
	return ""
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

func parseMasterVariant(baseURL, content string) (string, bool, error) {
	expectURI := false
	scanner := bufio.NewScanner(strings.NewReader(content))
	scanner.Buffer(make([]byte, 64*1024), 512*1024)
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
			if err != nil {
				return "", false, err
			}
			return resolved, true, nil
		}
	}
	if err := scanner.Err(); err != nil {
		return "", false, err
	}
	return "", false, nil
}

func parseMediaPlaylist(baseURL, content string) (segments []hlsSegment, mapURL string, targetDuration time.Duration, endlist bool, err error) {
	targetDuration = 4 * time.Second
	var (
		mediaSeq      int64
		hasMediaSeq   bool
		segIndex      int64
		pendingRange  *hlsByteRange
		lastRangeEnd  int64 = -1
		scanner             = bufio.NewScanner(strings.NewReader(content))
	)
	scanner.Buffer(make([]byte, 64*1024), 512*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#EXT-X-TARGETDURATION:") {
			raw := strings.TrimPrefix(line, "#EXT-X-TARGETDURATION:")
			if secs, convErr := strconv.Atoi(strings.TrimSpace(raw)); convErr == nil && secs > 0 {
				targetDuration = time.Duration(secs) * time.Second
			}
			continue
		}
		if strings.HasPrefix(line, "#EXT-X-MEDIA-SEQUENCE:") {
			raw := strings.TrimPrefix(line, "#EXT-X-MEDIA-SEQUENCE:")
			if seq, convErr := strconv.ParseInt(strings.TrimSpace(raw), 10, 64); convErr == nil && seq >= 0 {
				mediaSeq = seq
				hasMediaSeq = true
			}
			continue
		}
		if strings.HasPrefix(line, "#EXT-X-MAP:") {
			if uri := extractQuotedAttr(line, "URI"); uri != "" {
				if resolved, resErr := resolveURL(baseURL, uri); resErr == nil {
					mapURL = resolved
				}
			}
			continue
		}
		if strings.HasPrefix(line, "#EXT-X-BYTERANGE:") {
			spec := strings.TrimSpace(strings.TrimPrefix(line, "#EXT-X-BYTERANGE:"))
			if br, ok := parseByteRange(spec, lastRangeEnd); ok {
				pendingRange = br
				lastRangeEnd = br.End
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

		resolved, resErr := resolveURL(baseURL, line)
		if resErr != nil {
			return nil, "", targetDuration, endlist, resErr
		}

		key := resolved
		if hasMediaSeq {
			key = fmt.Sprintf("seq:%d", mediaSeq+segIndex)
		} else if pendingRange != nil {
			key = fmt.Sprintf("%s#%d-%d", resolved, pendingRange.Start, pendingRange.End)
		}

		segments = append(segments, hlsSegment{
			URL:       resolved,
			Key:       key,
			ByteRange: pendingRange,
		})
		pendingRange = nil
		segIndex++
	}
	if scanErr := scanner.Err(); scanErr != nil {
		return nil, "", targetDuration, endlist, scanErr
	}
	return segments, mapURL, targetDuration, endlist, nil
}

func parseByteRange(spec string, prevEnd int64) (*hlsByteRange, bool) {
	lengthStr, offsetStr, hasOffset := strings.Cut(spec, "@")
	length, err := strconv.ParseInt(strings.TrimSpace(lengthStr), 10, 64)
	if err != nil || length <= 0 {
		return nil, false
	}
	var start int64
	if hasOffset {
		s, err := strconv.ParseInt(strings.TrimSpace(offsetStr), 10, 64)
		if err != nil || s < 0 {
			return nil, false
		}
		start = s
	} else {
		start = prevEnd + 1
	}
	return &hlsByteRange{Start: start, End: start + length - 1}, true
}

func extractQuotedAttr(line, key string) string {
	needle := key + "=\""
	idx := strings.Index(line, needle)
	if idx < 0 {
		return ""
	}
	rest := line[idx+len(needle):]
	end := strings.IndexByte(rest, '"')
	if end < 0 {
		return ""
	}
	return rest[:end]
}

type boundedSet struct {
	limit int
	order []string
	items map[string]struct{}
}

func newBoundedSet(limit int) *boundedSet {
	return &boundedSet{
		limit: limit,
		order: make([]string, 0, limit),
		items: make(map[string]struct{}, limit),
	}
}

func (b *boundedSet) Has(key string) bool {
	_, ok := b.items[key]
	return ok
}

func (b *boundedSet) Add(key string) {
	if _, ok := b.items[key]; ok {
		return
	}
	if len(b.order) >= b.limit {
		oldest := b.order[0]
		delete(b.items, oldest)
		copy(b.order, b.order[1:])
		b.order[len(b.order)-1] = key
	} else {
		b.order = append(b.order, key)
	}
	b.items[key] = struct{}{}
}

func classifyErr(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, errPlaylistTooLarge) {
		return "playlist_too_large"
	}
	if errors.Is(err, errEmptySegment) {
		return "empty_segment"
	}
	if errors.Is(err, errTooManyRedirects) {
		return "too_many_redirects"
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
	lower := strings.ToLower(msg)
	if strings.Contains(lower, "connection refused") {
		return "connection_refused"
	}
	if strings.Contains(lower, "reset by peer") {
		return "connection_reset"
	}
	return "network_error"
}
