# Viewer Probe

Watches live outputs the way a viewer does. It decodes each path with ffmpeg the way a phone, smart TV or IRD would, so faults introduced in packaging, ad insertion, the CDN edge or a contribution link are caught even when everything upstream looks green.

Python 3.8+ standard library only, plus **ffmpeg/ffprobe** and SQLite (built into Python). For SRT link statistics, add **srt-tools** (`srt-live-transmit`).

![Dashboard during a fault test](docs/dashboard-faults.png)

## What it watches

| Source type | Example URL | Extra checks |
|---|---|---|
| HLS | `https://cdn/live/master.m3u8` | every rendition, stale playlists, segment fetch, live-edge latency, SCTE-35 playlist cues |
| DASH | `https://cdn/live/manifest.mpd` | every representation, stale timeline, live-edge latency |
| SRT | `srt://10.0.0.20:9000?mode=caller&latency=200000` | link statistics: round-trip time, lost, resent and dropped packets |
| UDP / RTP (incl. multicast) | `udp://239.1.1.10:5000?localaddr=10.0.0.5` | n/a |
| RTMP / RTSP | `rtmp://10.0.0.30/live/channel1` | n/a |

Any MPEG-TS source (HLS segments, SRT, UDP) is also checked for **SCTE-35 cues** carried in the stream itself.

## Alarms

Every alarm has hysteresis. A condition must hold for `raise_s` to raise and be gone for `clear_s` to clear, so a one-second blip never reaches the wall.

| Alarm | Severity | Trigger |
|---|---|---|
| `down` | FAULT | no decoded output for `stall_s` (decoder is restarted automatically) |
| `black` | FAULT | ≥98 % of pixels below luma 32 |
| `freeze` | FAULT | picture static (suppressed while black) |
| `silence` | FAULT | audio below `level_db` |
| `manifest` | FAULT | manifest unreachable, or all renditions failing |
| `rendition` | WARN | one or more renditions 404 / stale / empty while others work |
| `loudness` | WARN | EBU R128 short-term outside target ± tolerance |
| `true_peak` | WARN | true peak above `max_dbtp` |
| `decode_errors` | WARN | ≥ `per_min` decoder errors per minute (corruption, missing PPS, concealment) |
| `content_mismatch` | WARN | picture matches none of the other paths in the same `group` (wrong feed / wrong slate) |
| `ad_break_stuck` | WARN | ad break (HLS cue or SCTE-35 in the stream) still open after its planned duration + grace |
| `ad_marker` | INFO | every SCTE-35 cue: splice_insert OUT/IN, time_signal segmentation start/end (logged) |
| `srt_link` | WARN | SRT dropped ≥ `drops_per_min` packets (lost for good: damage on screen), or lost ≥ `loss_pct` % in a minute |
| `latency` | WARN | optional: latency above `clock.max_latency_s` (0 = display only) |
| `rendition_return` | INFO | the preferred rendition has been healthy for `return_after_s`: the decoder switches back to it |
| `lip_sync` | WARN | flash/beep test signal: audio more than 60 ms late or 40 ms early (EBU R37) |
| `sync_signal_missing` | WARN | `sync_test` is on but no flash/beep pairs have arrived for 15 s |

**Wrong-content detection.** Each path is fingerprinted once per second with a 64-bit perceptual hash. Paths in the same `group` are compared across a 90 s window, which absorbs the latency differences between CDN, broadcast and contribution paths. With three or more paths in a group, a path is flagged only when at least two healthy references disagree with it. With two paths, both are flagged.

**Rendition fallback and return.** The decoder takes the rendition set by `variant` (`highest`, `lowest` or an index). If that rendition is broken, it falls back to the next working one, the way a player would; the broken rendition still raises `rendition`. Once the preferred rendition has been healthy for 30 s (`manifest.return_after_s`), the decoder switches back to it, without a `down` alarm during the switch.

## Latency

| Source | How it is measured | Shown as |
|---|---|---|
| HLS | wall clock minus the end of the newest segment, from `#EXT-X-PROGRAM-DATE-TIME` | LATENCY s |
| DASH | wall clock minus the end of the newest segment, from `availabilityStartTime` + the `SegmentTimeline` | LATENCY s |
| Any source carrying the test signal | the generator's **clock strip** (below), read from the decoded picture | E2E LATENCY s |

The clock strip gives true end-to-end latency, encoder to probe, on any path: SRT, UDP, RTMP or a CDN. Both machines' clocks must be in sync (NTP). DASH manifests that use `$Number$` templates without a `SegmentTimeline` don't say what has been published, so they show no latency.

## SRT link statistics

When `srt-live-transmit` is installed (`sudo apt install srt-tools`), SRT sources are received through it, and its statistics appear on the tile for the last minute:

- round-trip time
- lost packets, as a percentage
- resent packets
- dropped packets
- receive buffer

**Lost** packets were resent and repaired, so viewers saw nothing. **Dropped** packets arrived too late to repair and caused damage on screen, which is what `srt_link` alarms on. Set `"srt_stats": false` on a source to receive it with ffmpeg directly. SRT URLs keep ffmpeg's form (`latency` in microseconds); the probe converts them.

![SRT link statistics, end-to-end latency and an SCTE-35 ad break](docs/dashboard-srt-scte.png)

## SCTE-35 in MPEG-TS

If ffprobe finds a SCTE-35 data stream, ffmpeg passes its sections to the probe, which decodes them itself with no extra library. It understands `splice_insert` (OUT with break duration, IN) and `time_signal` with segmentation descriptors: Break, Provider/Distributor Ad, and Placement Opportunity start and end. Each cue is logged as `ad_marker`, the tile shows **IN AD BREAK**, and a break that never closes raises `ad_break_stuck`.

## Lip-sync test for contribution links

`tools/bars_sync_gen.py` makes a line-up signal:

- **Picture:** SMPTE HD colour bars with a centre box that flashes white for 2 frames every 2 s
- **Audio:** a 400 Hz bed tone at about −23 LUFS, plus an 80 ms 1 kHz beep at exactly the same instant as the flash
- **Clock strip:** 34 black and white boxes along the top encode each frame's wall-clock time in milliseconds (network outputs; `--no-clock` leaves it out)

![Test signal at the flash](docs/test-signal.png)

```bash
# at the sending end (encoder side), SRT listener on port 9000
python3 tools/bars_sync_gen.py --out "srt://0.0.0.0:9000?mode=listener" --ident "SRT-1 LINE TEST"
# or UDP multicast
python3 tools/bars_sync_gen.py --out "udp://239.1.1.20:5000?pkt_size=1316&ttl=4"
# prove the measurement: send audio 120 ms late on purpose
python3 tools/bars_sync_gen.py --out "udp://127.0.0.1:5101?pkt_size=1316" --offset-ms 120
```

At the receiving end, add `"sync_test": true` to that source; it turns on both lip-sync and clock-strip latency (`"clock_test"` controls the clock on its own). How the probe measures the lip-sync offset:

1. It reads the brightness of the centre box on every frame, at full frame rate, and timestamps each black-to-white jump.
2. It band-passes the audio at 1 kHz, so the bed tone is ignored, measures it in 5 ms blocks and timestamps each beep onset.
3. It pairs each flash with the nearest beep and works out audio time minus video time from the stream timestamps.
4. It reports the median of the last 7 pairs as **AV SYNC ms** on the tile: **+** means audio late, **−** means audio early.

Accuracy is about ±5 ms. In testing over live UDP and SRT links, deliberate offsets of 0, +120 and −80 ms measured +2, +123 and −76 ms.

On a `sync_test` source the static bars don't raise `freeze` while the flashes keep arriving. If the encoder really freezes, the flashes stop and `sync_signal_missing` fires.

![Lip-sync measurement](docs/dashboard-lipsync.png)

## Local OTT test (HLS + DASH)

`tools/local_ott.sh` packages the test signal as live 2-second HLS and DASH and serves it on port 8088, like a tiny CDN origin, so the OTT checks can be tried on one machine:

```bash
tools/local_ott.sh          # start
tools/local_ott.sh stop     # stop
```

Add these to `config.json`:

```json
{"id": "hls",  "name": "HLS (local)",  "type": "hls",  "sync_test": true, "url": "http://127.0.0.1:8088/hls/index.m3u8"},
{"id": "dash", "name": "DASH (local)", "type": "dash", "sync_test": true, "url": "http://127.0.0.1:8088/dash/manifest.mpd"}
```

Expect about 2 s end-to-end latency, against about 0.3 s for the same signal over UDP: OTT has to wait for each segment to finish before it can be published.

## Quick start

```bash
sudo apt install ffmpeg srt-tools
cp config.example.json config.json   # edit sources
python3 probe.py -c config.json
# dashboard: http://<host>:8090/
```

## Run as a service (survives reboot, no login)

```bash
sudo ./deploy/install.sh
journalctl -u viewer-probe -f
```

systemd restarts the probe if it stops, and the probe restarts any ffmpeg decoder that exits or stalls, with backoff. Events still open after a crash are closed at the next start and marked `[closed at probe restart]`.

On Windows, run `python probe.py -c config.json` as a service with NSSM.

## Outputs

- **Dashboard:** `/` is a dark wall view with live thumbnails, LUFS / dBTP / latency / 24 h availability per path, rendition health, an audio trend (5 min / 1 h / 24 h) and an event log.
- **Daily CSV:** `data/reports/faults_YYYY-MM-DD.csv` is written at midnight and lists every fault with its start, end and duration, plus 24 h availability per path. To write one on demand, use `GET /api/report?date=2026-12-21` or `python3 probe.py --report 2026-12-21`.
- **SQLite:** `data/probe.db` holds `events` (every alarm) and `minutes` (per-minute availability, loudness, true peak and latency for each path).
- **API:** `/api/status`, `/api/events?limit=100`, `/api/trend?id=<source>&window=300|3600|86400` and `/healthz`.

## Feeding the AIOps platform

Set `redis.enabled` to publish each alarm transition on `mcr.device.alerts`, so the Device sentinel can pick it up. Set `webhook.enabled` to POST the same JSON. Example message:

```json
{"source": "web_main", "name": "WEB APPS MAIN", "kind": "freeze", "severity": "FAULT",
 "state": "raise", "ts": 1797845903.44, "detail": "picture frozen", "site": "MCR"}
```

`state` is `raise`, `clear` (with `duration`) or `info`.

## Tuning thresholds

Defaults suit news output. Set real values from a week of live measurement: run the probe, read the `minutes` table and the CSVs, then tighten. You can override any threshold globally under `thresholds` or per source under `sources[].thresholds`. Two examples:

- Static graphics or a still slate that is legitimately on air: raise `freeze.raise_s` for that source.
- Paths that carry different regional ads: disable `content_match` for that group, or raise `max_distance`.

## Tested

Tested against a live two-rendition HLS ladder and two UDP MPEG-TS feeds with planted faults: black, freeze, silence, +17.5 dB loud section, a 404 rendition, a feed outage with recovery, and a wrong feed in the group. Every alarm raised and cleared as expected, Redis publishing worked, and the daily CSV was correct. Lip sync was tested separately over live UDP and SRT (see above).

The second round of features was tested the same way:

- **Rendition return:** the preferred HLS rendition started broken, then recovered. The decoder fell back, then switched back after 30 s, with no `down` alarm.
- **DASH latency:** measured on a live DASH stream with a SegmentTimeline.
- **End-to-end latency:** the clock strip read 0.32 s on UDP and 0.43–0.5 s on SRT, the SRT figures including its buffer.
- **SRT statistics:** with 4 % packet loss, 92 packets were lost and resent, 0 were dropped, and no alarm fired. With 20 % loss and a 20 ms buffer, 112 packets were dropped and `srt_link` fired.
- **SCTE-35 in MPEG-TS:** splice_insert OUT (12 s planned) and IN, and a time_signal "Provider Ad Start" with no end, were all decoded; the unclosed break raised `ad_break_stuck`.

## Not covered yet

- Lip sync on live programme content, which needs an AI model such as SyncNet. Contribution links are covered by the flash/beep test signal.
- Macroblocking quality scores (VMAF / blockiness)
- SCTE-35 carried in DASH (`EventStream` / `emsg`)
- Latency for DASH `$Number$` templates without a `SegmentTimeline`
- End-to-end latency without the test signal: HLS and DASH show live-edge latency, and contribution feeds need the clock strip
