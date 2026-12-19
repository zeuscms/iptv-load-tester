# iptv-load-tester

A lightweight, zero-dependency Go load generator for benchmarking **MPEG-TS** and **HLS (`.m3u8`)** IPTV/OTT streaming endpoints, edge load balancers, and origin fanout nodes.

Built by [IPTV CMS](https://iptvcms.com) for capacity testing [Zeus](https://iptvcms.com/zeus) deployments and any standard HTTP streaming server (Nginx, MediaMTX, OvenMediaEngine, Flussonic, Wowza, Nimble Streamer).

## Features

- **MPEG-TS & HLS support (`--mode auto|ts|hls`):** Auto-detects `.m3u8` master/media playlists vs continuous MPEG-TS streams.
- **Redirect-aware latency breakdown:** Separately measures origin redirect latency (`301`/`302`/`307`) and edge/load-balancer Time-To-First-Byte (`TTFB p50/p95/p99/max`).
- **Per-viewer & aggregate throughput:** Reports aggregate Mbps, median/min Mbps per viewer, and total bytes transferred.
- **Failure bucketing & early-disconnect detection:** Separates `http_403`, `http_503`, `timeout`, `connection_refused`, and `closed_early`.
- **CI-friendly:** Supports `--json` output and `--fail-under <pct>` exit-code gating.
- **Zero third-party dependencies:** Standard library Go only.

## Installation

```bash
go install github.com/zeuscms/iptv-load-tester/cmd/iptv-load-tester@latest
```

Or build from source:

```bash
git clone https://github.com/zeuscms/iptv-load-tester.git
cd iptv-load-tester
go build -o iptv-load-tester ./cmd/iptv-load-tester
```

## Usage

### Single MPEG-TS stream (100 concurrent viewers for 60s)

```bash
iptv-load-tester \
  --urls "http://edge.example.com/live/channel1.ts" \
  --viewers 100 \
  --ramp 10s \
  --duration 60s
```

### Multi-channel benchmark from a file (`@urls.txt`, 25 viewers per channel)

```bash
iptv-load-tester \
  --urls @urls.txt \
  --per-url 25 \
  --ramp 15s \
  --duration 120s \
  --json \
  --fail-under 99.0
```

### HLS playlist benchmark with custom header

```bash
iptv-load-tester \
  --urls "https://edge.example.com/hls/ch1/master.m3u8" \
  --mode hls \
  --viewers 50 \
  --duration 45s \
  --header "Referer: https://player.example.com"
```

## Flags

| Flag | Default | Description |
|---|---|---|
| `--urls` | *(required)* | Comma-separated stream URLs or `@file` (one URL per line, `#` comments ignored). |
| `--count` | `0` | Cap the number of URLs read from `--urls` (`0` = all). |
| `--viewers` | `10` | Total concurrent viewers distributed round-robin across URLs. |
| `--per-url` | `0` | Concurrent viewers per URL (overrides `--viewers` when `> 0`). |
| `--duration` | `30s` | Sustained playback duration after ramp-up completes. |
| `--ramp` | `5s` | Linear ramp-up window over which viewers start. |
| `--timeout` | `15s` | Dial and response header timeout. |
| `--mode` | `auto` | Stream protocol mode: `auto`, `ts`, or `hls`. |
| `--header` | — | Extra HTTP header (`Key: Value`, repeatable). |
| `--user-agent` | `iptv-load-tester/1.0` | HTTP `User-Agent` header. |
| `--insecure` | `false` | Skip TLS certificate verification (staging / self-signed nodes). |
| `--json` | `false` | Emit machine-readable JSON summary. |
| `--fail-under` | `0` | Exit with code `1` if success rate (%) falls below this threshold. |

## Example Output

```text
IPTV Load Tester — Summary
----------------------------------------
Mode:                 auto
Target URLs:          4
Viewers:              200 (ok=200, failed=0, success=100.00%)
Wall Duration:        65.04s
Aggregate Throughput: 784.12 Mbps (6375.40 MB total)
Per-Viewer Mbps:      median=3.92  min=3.61
TTFB (ms):            p50=41.20  p95=88.50  p99=124.10  max=151.30
Redirect (ms):        p50=12.40  p95=24.10
Edge TTFB (ms):       p50=28.30  p95=61.90
```

## Related

- [IPTV CMS / Zeus](https://iptvcms.com/zeus) — Self-hosted IPTV & OTT middleware platform
- [Zeus Compatibility Matrix](https://iptvcms.com/compatibility) — Verified players, STBs, protocols & server specs
- [`zeuscms/m3u-epg-checker`](https://github.com/zeuscms/m3u-epg-checker) — M3U & XMLTV EPG validator CLI
- [`zeuscms/zeus-whmcs-module`](https://github.com/zeuscms/zeus-whmcs-module) — WHMCS billing automation module for Zeus

## License

MIT — see [LICENSE](LICENSE).
