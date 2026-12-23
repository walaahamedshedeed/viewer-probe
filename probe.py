#!/usr/bin/env python3
"""
Viewer-Side Probe -- watches live outputs the way a viewer does.

Decodes HLS / DASH / SRT / UDP / RTMP sources with ffmpeg and raises alarms for
stream-down, black, freeze, silence, loudness (EBU R128), true peak, decode
errors, stale manifests, broken renditions, stuck ad breaks and wrong content.

Python 3.8+ standard library only, plus ffmpeg/ffprobe on PATH.
"""
import argparse
import collections
import csv
import datetime as dt
import http.server
import json
import logging
import os
import queue
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import threading
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

LOG = logging.getLogger("probe")
HERE = os.path.dirname(os.path.abspath(__file__))

DEFAULTS = {
    "black":    {"raise_s": 3,  "clear_s": 2},
    "freeze":   {"raise_s": 3,  "clear_s": 2, "detect_s": 2, "noise_db": -60},
    "silence":  {"raise_s": 4,  "clear_s": 2, "detect_s": 1, "level_db": -60},
    "down":     {"stall_s": 8,  "clear_s": 3},
    "loudness": {"target_lufs": -23.0, "tolerance_lu": 3.0, "raise_s": 30, "clear_s": 10},
    "true_peak": {"max_dbtp": -1.0, "raise_s": 2, "clear_s": 10},
    "decode_errors": {"per_min": 20, "clear_s": 60},
    "manifest": {"stale_factor": 3.0, "poll_s": 0, "segment_check_every": 5, "return_after_s": 30},
    "ad_break": {"grace_s": 30},
    "content_match": {"enabled": True, "max_distance": 14, "window_s": 90, "raise_s": 20, "clear_s": 5},
    "srt": {"drops_per_min": 1, "loss_pct": 10.0, "clear_s": 60, "stats_every_packets": 250},
    "clock": {"max_latency_s": 0},          # 0 = show only; > 0 raises 'latency' above that
    # flash/beep lip-sync test signal (tools/bars_sync_gen.py); EBU R37 tolerance by default
    "lip_sync": {"audio_late_ms": 60, "audio_early_ms": 40, "raise_s": 10, "clear_s": 10,
                 "flash_luma": 128, "beep_db": -35, "beep_hz": 1000, "box": [0.42, 0.42, 0.16, 0.16],
                 "pairs": 7, "missing_s": 15},
}

FAULT, WARN, INFO = "FAULT", "WARN", "INFO"


def merge(base, override):
    out = json.loads(json.dumps(base))
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = merge(out[k], v)
        else:
            out[k] = v
    return out


def now():
    return time.time()


def iso(ts):
    return dt.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S") if ts else ""


# --------------------------------------------------------------------------- alarms
class Alarm:
    """Condition with hysteresis: must be true for raise_s to raise, false for clear_s to clear."""

    def __init__(self, kind, severity, raise_s, clear_s):
        self.kind, self.severity = kind, severity
        self.raise_s, self.clear_s = float(raise_s), float(clear_s)
        self.active = False
        self.since = None          # when the alarm was raised
        self._true_since = None
        self._false_since = None
        self.detail = ""

    def update(self, cond, t, detail=""):
        if cond:
            self._false_since = None
            if self._true_since is None:
                self._true_since = t
            if detail:
                self.detail = detail
            if not self.active and t - self._true_since >= self.raise_s:
                self.active, self.since = True, self._true_since
                return "raise"
        else:
            self._true_since = None
            if self.active:
                if self._false_since is None:
                    self._false_since = t
                if t - self._false_since >= self.clear_s:
                    self.active = False
                    return "clear"
        return None


# --------------------------------------------------------------------------- storage
class Store:
    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS events(
            id INTEGER PRIMARY KEY, source TEXT, kind TEXT, severity TEXT,
            start_ts REAL, end_ts REAL, detail TEXT);
        CREATE INDEX IF NOT EXISTS ev_start ON events(start_ts);
        CREATE TABLE IF NOT EXISTS minutes(
            source TEXT, minute INTEGER, seconds INTEGER, ok_seconds INTEGER,
            m_sum REAL, m_n INTEGER, tp_max REAL, latency REAL,
            PRIMARY KEY(source, minute));
        """)
        self.db.commit()

    def open_event(self, source, kind, severity, start, detail):
        with self.lock:
            cur = self.db.execute(
                "INSERT INTO events(source,kind,severity,start_ts,end_ts,detail) VALUES(?,?,?,?,NULL,?)",
                (source, kind, severity, start, detail))
            self.db.commit()
            return cur.lastrowid

    def close_event(self, eid, end, detail=None):
        with self.lock:
            if detail:
                self.db.execute("UPDATE events SET end_ts=?, detail=? WHERE id=?", (end, detail, eid))
            else:
                self.db.execute("UPDATE events SET end_ts=? WHERE id=?", (end, eid))
            self.db.commit()

    def close_dangling(self, t):
        """Events left open by a crash/reboot are closed at startup."""
        with self.lock:
            self.db.execute("UPDATE events SET end_ts=?, detail=detail||' [closed at probe restart]' "
                            "WHERE end_ts IS NULL", (t,))
            self.db.commit()

    def add_minute(self, source, minute, seconds, ok, m_sum, m_n, tp_max, latency):
        with self.lock:
            self.db.execute("""
            INSERT INTO minutes VALUES(?,?,?,?,?,?,?,?)
            ON CONFLICT(source,minute) DO UPDATE SET
              seconds=seconds+excluded.seconds, ok_seconds=ok_seconds+excluded.ok_seconds,
              m_sum=m_sum+excluded.m_sum, m_n=m_n+excluded.m_n,
              tp_max=CASE WHEN excluded.tp_max IS NULL THEN tp_max WHEN tp_max IS NULL THEN excluded.tp_max
                             ELSE max(tp_max, excluded.tp_max) END,
              latency=coalesce(excluded.latency, latency)""",
                            (source, minute, seconds, ok, m_sum, m_n, tp_max, latency))
            self.db.commit()

    def availability(self, source, since):
        with self.lock:
            r = self.db.execute("SELECT sum(seconds), sum(ok_seconds) FROM minutes WHERE source=? AND minute>=?",
                                (source, int(since // 60))).fetchone()
        total, ok = r[0] or 0, r[1] or 0
        return (100.0 * ok / total) if total else None, total

    def trend(self, source, since):
        with self.lock:
            rows = self.db.execute(
                "SELECT minute, CASE WHEN m_n>0 THEN m_sum/m_n END, tp_max FROM minutes "
                "WHERE source=? AND minute>=? ORDER BY minute", (source, int(since // 60))).fetchall()
        return [{"t": m * 60, "m": round(v, 1) if v is not None else None, "tp": tp} for m, v, tp in rows]

    def events(self, since=None, until=None, limit=200):
        q, args = "SELECT id,source,kind,severity,start_ts,end_ts,detail FROM events", []
        if since is not None:
            q += " WHERE start_ts>=? AND start_ts<?"
            args += [since, until or 9e12]
        q += " ORDER BY start_ts DESC LIMIT ?"
        args.append(limit)
        with self.lock:
            rows = self.db.execute(q, args).fetchall()
        return [dict(zip(("id", "source", "kind", "severity", "start", "end", "detail"), r)) for r in rows]


# --------------------------------------------------------------------------- notifications
class Notifier:
    """Publishes alarm transitions to Redis (RESP over a raw socket) and/or a webhook."""

    def __init__(self, cfg, site):
        self.redis = cfg.get("redis", {})
        self.hook = cfg.get("webhook", {})
        self.site = site
        self.q = queue.Queue(maxsize=1000)
        threading.Thread(target=self._run, daemon=True, name="notifier").start()

    def send(self, msg):
        msg["site"] = self.site
        try:
            self.q.put_nowait(msg)
        except queue.Full:
            LOG.warning("notification queue full, dropping %s", msg.get("kind"))

    def _run(self):
        while True:
            msg = self.q.get()
            body = json.dumps(msg)
            if self.redis.get("enabled"):
                try:
                    self._redis_publish(self.redis.get("channel", "mcr.device.alerts"), body)
                except Exception as e:
                    LOG.warning("redis publish failed: %s", e)
            if self.hook.get("enabled") and self.hook.get("url"):
                try:
                    req = urllib.request.Request(self.hook["url"], data=body.encode(),
                                                 headers={"Content-Type": "application/json"})
                    urllib.request.urlopen(req, timeout=5).read()
                except Exception as e:
                    LOG.warning("webhook failed: %s", e)

    def _redis_publish(self, channel, payload):
        def bulk(s):
            b = s.encode()
            return b"$%d\r\n%s\r\n" % (len(b), b)
        with socket.create_connection((self.redis.get("host", "127.0.0.1"), int(self.redis.get("port", 6379))),
                                      timeout=3) as s:
            if self.redis.get("password"):
                s.sendall(b"*2\r\n" + bulk("AUTH") + bulk(self.redis["password"]))
                s.recv(64)
            s.sendall(b"*3\r\n" + bulk("PUBLISH") + bulk(channel) + bulk(payload))
            s.recv(64)


# --------------------------------------------------------------------------- HTTP helpers
def http_get(url, timeout=6, max_bytes=None, headers=None):
    req = urllib.request.Request(url, headers=dict({"User-Agent": "viewer-probe/1.0"}, **(headers or {})))
    t0 = now()
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = r.read(max_bytes) if max_bytes else r.read()
        return r.status, data, r.geturl(), now() - t0


def parse_attrs(s):
    out = {}
    for m in re.finditer(r'([A-Z0-9-]+)=("[^"]*"|[^,]*)', s):
        out[m.group(1)] = m.group(2).strip('"')
    return out


def parse_pdt(s):
    s = s.strip().replace("Z", "+00:00")
    try:
        return dt.datetime.fromisoformat(s).timestamp()
    except ValueError:
        m = re.match(r"(.*\.\d{1,6})\d*([+-]\d\d:?\d\d)$", s)
        if m:
            return dt.datetime.fromisoformat(m.group(1) + m.group(2)).timestamp()
        return None


def parse_iso_dur(s):
    """ISO-8601 duration such as PT1H2M3.5S -> seconds (None if absent)."""
    if not s:
        return None
    m = re.match(r"P(?:(\d+)D)?(?:T(?:([\d.]+)H)?(?:([\d.]+)M)?(?:([\d.]+)S)?)?$", s.strip())
    if not m:
        return None
    d, h, mi, se = (float(x) if x else 0.0 for x in m.groups())
    return d * 86400 + h * 3600 + mi * 60 + se


def parse_media_playlist(text, base):
    pl = {"target": 6.0, "seq": 0, "segments": [], "disc": 0, "cue_out": None, "cue_in": 0, "scte": []}
    pdt, dur, cue_open = None, None, None
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("#EXT-X-TARGETDURATION:"):
            pl["target"] = float(line.split(":", 1)[1])
        elif line.startswith("#EXT-X-MEDIA-SEQUENCE:"):
            pl["seq"] = int(line.split(":", 1)[1])
        elif line.startswith("#EXT-X-PROGRAM-DATE-TIME:"):
            pdt = parse_pdt(line.split(":", 1)[1])
        elif line.startswith("#EXTINF:"):
            dur = float(line.split(":", 1)[1].split(",")[0])
        elif line.startswith("#EXT-X-DISCONTINUITY") and not line.startswith("#EXT-X-DISCONTINUITY-SEQUENCE"):
            pl["disc"] += 1
        elif line.startswith("#EXT-X-CUE-OUT") and not line.startswith("#EXT-X-CUE-OUT-CONT"):
            m = re.search(r"DURATION=([\d.]+)|CUE-OUT:([\d.]+)", line)
            cue_open = {"pdt": pdt, "dur": float(next(g for g in m.groups() if g)) if m else None}
            pl["scte"].append(("cue_out", pdt, cue_open["dur"]))
        elif line.startswith("#EXT-X-CUE-IN"):
            cue_open = None
            pl["cue_in"] += 1
            pl["scte"].append(("cue_in", pdt, None))
        elif line.startswith("#EXT-X-DATERANGE") and "SCTE35" in line:
            a = parse_attrs(line.split(":", 1)[1])
            kind = "scte35_out" if "SCTE35-OUT" in a else "scte35_in" if "SCTE35-IN" in a else "scte35_cmd"
            pl["scte"].append((kind, parse_pdt(a.get("START-DATE", "")) if a.get("START-DATE") else pdt,
                               float(a["PLANNED-DURATION"]) if a.get("PLANNED-DURATION") else None))
        elif line and not line.startswith("#"):
            pl["segments"].append({"uri": urllib.parse.urljoin(base, line), "dur": dur or pl["target"], "pdt": pdt})
            if pdt is not None and dur:
                pdt += dur
            dur = None
    pl["cue_out"] = cue_open
    return pl


class ManifestChecker(threading.Thread):
    """Viewer-side manifest checks for HLS (all renditions) and DASH."""

    def __init__(self, src):
        super().__init__(daemon=True, name="manifest-" + src.id)
        self.src = src
        self.cfg = src.th["manifest"]
        self.variants = []        # [{uri, bw, res, ok, err, last_seq, seq_changed, target, ...}]
        self.decode_uri = None
        self.preferred_uri = None     # the rendition 'variant' asks for
        self.pref_ok_since = None     # when the preferred one became healthy again while we decode another
        self.latency = None
        self.cycle = 0
        self.seen_scte = set()
        self.ok = True
        self.err = ""

    # pick the variant ffmpeg should decode
    def resolve_decode_url(self):
        if self.src.type != "hls":
            return self.src.url
        try:
            self._refresh_master()
        except Exception as e:
            LOG.warning("[%s] master fetch failed: %s", self.src.id, e)
            return self.src.url
        if not self.variants:
            return self.src.url
        pick = self.src.cfg.get("variant", "highest")
        vs = sorted(self.variants, key=lambda v: v["bw"])
        if pick == "lowest":
            order = vs
        elif isinstance(pick, int):
            i = max(0, min(pick, len(vs) - 1))
            order = [vs[i]] + vs[i + 1:] + vs[:i][::-1]
        else:
            order = vs[::-1]
        # decode the preferred rendition; if it is broken, fall back the way a player would
        # (the broken one still raises the 'rendition' alarm from the manifest checks)
        self.preferred_uri = order[0]["uri"]
        self.pref_ok_since = None
        for v in order:
            try:
                _, data, _, _ = http_get(v["uri"], timeout=5)
                if b"#EXTINF" in data:
                    if v is not order[0]:
                        LOG.warning("[%s] preferred rendition unavailable, decoding %s", self.src.id,
                                    v["res"] or v["bw"])
                    self.decode_uri = v["uri"]
                    return v["uri"]
            except Exception:
                continue
        self.decode_uri = order[0]["uri"]
        return self.decode_uri

    def _refresh_master(self):
        _, data, final, _ = http_get(self.src.url)
        text = data.decode("utf-8", "replace")
        if "#EXT-X-STREAM-INF" not in text:
            if not self.variants:
                self.variants = [self._new_variant(final, 0, "")]
            return
        found, attrs = [], None
        for line in text.splitlines():
            line = line.strip()
            if line.startswith("#EXT-X-STREAM-INF:"):
                attrs = parse_attrs(line.split(":", 1)[1])
            elif attrs is not None and line and not line.startswith("#"):
                found.append((urllib.parse.urljoin(final, line), int(attrs.get("BANDWIDTH", 0)),
                              attrs.get("RESOLUTION", "")))
                attrs = None
        old = {v["uri"]: v for v in self.variants}
        self.variants = [old.get(u) or self._new_variant(u, bw, res) for u, bw, res in found]

    @staticmethod
    def _new_variant(uri, bw, res):
        return {"uri": uri, "bw": bw, "res": res, "ok": True, "err": "", "last_seq": None,
                "seq_changed": now(), "target": 6.0, "segments": 0, "last_seg_ms": None}

    def run(self):
        while not self.src.stopping:
            interval = 4.0
            try:
                if self.src.type == "hls":
                    interval = self._check_hls()
                elif self.src.type == "dash":
                    interval = self._check_dash()
                self.ok, self.err = True, ""
            except Exception as e:
                self.ok, self.err = False, f"manifest: {e}"
            if self.cfg.get("poll_s"):
                interval = float(self.cfg["poll_s"])
            self.cycle += 1
            time.sleep(max(1.0, interval))

    def _check_hls(self):
        if self.cycle % 10 == 0:
            self._refresh_master()
        min_target = 6.0
        t = now()
        for v in self.variants:
            try:
                _, data, final, _ = http_get(v["uri"])
                pl = parse_media_playlist(data.decode("utf-8", "replace"), final)
                v["target"] = pl["target"]
                min_target = min(min_target, pl["target"])
                seq_end = pl["seq"] + len(pl["segments"])
                if v["last_seq"] != seq_end:
                    v["last_seq"], v["seq_changed"] = seq_end, t
                stale_for = t - v["seq_changed"]
                v["segments"] = len(pl["segments"])
                err = ""
                if not pl["segments"]:
                    err = "empty playlist"
                elif stale_for > self.cfg["stale_factor"] * pl["target"]:
                    err = f"stale {stale_for:.0f}s"
                elif self.cycle % int(self.cfg["segment_check_every"]) == 0:
                    seg = pl["segments"][-1]
                    try:
                        _, _, _, el = http_get(seg["uri"], timeout=pl["target"] * 2, max_bytes=2048,
                                               headers={"Range": "bytes=0-2047"})
                        v["last_seg_ms"] = round(el * 1000)
                    except Exception as e:
                        err = f"segment: {e}"
                v["ok"], v["err"] = not err, err
                is_decoded = (v["uri"] == self.decode_uri) or (self.decode_uri is None and v is self.variants[0])
                if is_decoded:
                    last = pl["segments"][-1] if pl["segments"] else None
                    if last and last["pdt"]:
                        # live-edge latency: wall clock minus end of newest segment (needs PROGRAM-DATE-TIME)
                        self.latency = max(0.0, t - (last["pdt"] + last["dur"]))
                    self._scte(pl, t)
            except Exception as e:
                v["ok"], v["err"] = False, str(e)[:120]
        self._maybe_return(t)
        return min_target / 2

    def _maybe_return(self, t):
        """Back on a fallback rendition? Return to the preferred one once it has been healthy for a while."""
        if not self.preferred_uri or not self.decode_uri or self.decode_uri == self.preferred_uri:
            self.pref_ok_since = None
            return
        pv = next((v for v in self.variants if v["uri"] == self.preferred_uri), None)
        if not pv or not pv["ok"]:
            self.pref_ok_since = None
            return
        if self.pref_ok_since is None:
            self.pref_ok_since = t
        elif t - self.pref_ok_since >= float(self.cfg.get("return_after_s", 30)):
            self.pref_ok_since = None
            self.src.info_event("rendition_return",
                                f"preferred rendition {pv['res'] or pv['bw']} healthy again: switching back")
            self.src.planned_restart()

    def _scte(self, pl, t):
        for kind, ts, dur in pl["scte"]:
            key = (kind, round(ts or 0, 1))
            if key in self.seen_scte:
                continue
            self.seen_scte.add(key)
            if kind in ("cue_out", "scte35_out"):
                self.src.ad_cue(True, ts or t, dur, f"HLS {kind}")
            elif kind in ("cue_in", "scte35_in"):
                self.src.ad_cue(False, ts or t, None, f"HLS {kind}")
            else:
                self.src.info_event("ad_marker", f"HLS {kind}")
        if len(self.seen_scte) > 500:
            self.seen_scte = set(list(self.seen_scte)[-200:])
        if pl["cue_out"] is None and self.src.ad_open and pl["cue_in"] and \
                not any(k in ("cue_out", "scte35_out") for k, _, _ in pl["scte"]):
            # the cue-out has scrolled out of the window and a cue-in is present: the break is over
            self.src.ad_open = None

    def _check_dash(self):
        """Reachability, staleness and live-edge latency from a dynamic MPD with a SegmentTimeline."""
        _, data, final, _ = http_get(self.src.url)
        root = ET.fromstring(data)
        ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
        ast = parse_pdt(root.get("availabilityStartTime", "")) if root.get("availabilityStartTime") else None
        max_seg = parse_iso_dur(root.get("maxSegmentDuration")) or 6.0
        t = now()
        variants, newest_wall = [], None
        for period in root.iter(ns + "Period"):
            p_start = parse_iso_dur(period.get("start")) or 0.0
            for aset in period.iter(ns + "AdaptationSet"):
                a_tmpl = aset.find(ns + "SegmentTemplate")
                for r in aset.iter(ns + "Representation"):
                    rid = r.get("id")
                    old = next((v for v in self.variants if v["uri"] == rid), None)
                    label = (f'{r.get("width")}x{r.get("height")}' if r.get("width") else
                             "audio" if "audio" in (aset.get("contentType") or "") + (r.get("mimeType") or "")
                             else rid)
                    v = old or self._new_variant(rid, int(r.get("bandwidth", 0) or 0), label)
                    tmpl = r.find(ns + "SegmentTemplate")
                    if tmpl is None:
                        tmpl = a_tmpl
                    end_wall = self._timeline_end(tmpl, ns, ast, p_start)
                    v["ok"], v["err"] = True, ""
                    if end_wall is not None:
                        if v["last_seq"] != round(end_wall, 3):
                            v["last_seq"], v["seq_changed"] = round(end_wall, 3), t
                        stale_for = t - v["seq_changed"]
                        if stale_for > self.cfg["stale_factor"] * max_seg + max_seg:
                            v["ok"], v["err"] = False, f"stale {stale_for:.0f}s"
                        is_video = (aset.get("contentType") == "video" or "video" in (r.get("mimeType") or "")
                                    or "video" in (aset.get("mimeType") or ""))
                        if is_video and (newest_wall is None or end_wall > newest_wall):
                            newest_wall = end_wall
                    variants.append(v)
        self.variants = variants
        # live-edge latency: wall clock minus the end of the newest video segment the MPD offers
        self.latency = max(0.0, t - newest_wall) if newest_wall else None
        return parse_iso_dur(root.get("minimumUpdatePeriod")) or 4.0

    @staticmethod
    def _timeline_end(tmpl, ns, ast, p_start):
        """Wall-clock end of the newest segment in a SegmentTimeline, or None (no timeline / not live)."""
        if tmpl is None or ast is None:
            return None
        tl = tmpl.find(ns + "SegmentTimeline")
        if tl is None:
            return None   # $Number$ template without a timeline: the MPD itself does not say what is published
        ts = float(tmpl.get("timescale", 1))
        pto = float(tmpl.get("presentationTimeOffset", 0))
        pos, end = 0.0, None
        for seg in tl.iter(ns + "S"):
            if seg.get("t") is not None:
                pos = float(seg.get("t"))
            d, r = float(seg.get("d")), int(seg.get("r", 0))
            if r < 0:
                r = 0     # "repeat until the next S": treat as one
            pos += d * (r + 1)
            end = pos
        if end is None:
            return None
        return ast + p_start + (end - pto) / ts

    def rendition_state(self):
        bad = [v for v in self.variants if not v["ok"]]
        detail = "; ".join(f'{v["res"] or v["bw"]}: {v["err"]}' for v in bad)
        return bad, detail


# --------------------------------------------------------------------------- SCTE-35 in MPEG-TS
def crc32_mpeg2(data):
    crc = 0xFFFFFFFF
    for b in data:
        crc ^= b << 24
        for _ in range(8):
            crc = ((crc << 1) ^ 0x04C11DB7) & 0xFFFFFFFF if crc & 0x80000000 else (crc << 1) & 0xFFFFFFFF
    return crc


class BitReader:
    def __init__(self, data):
        self.d, self.pos = data, 0      # pos in bits

    def get(self, n):
        v = 0
        for _ in range(n):
            byte = self.d[self.pos >> 3]
            v = (v << 1) | ((byte >> (7 - (self.pos & 7))) & 1)
            self.pos += 1
        return v

    def skip(self, n):
        self.pos += n

    def byte_pos(self):
        return (self.pos + 7) >> 3


SEG_TYPES = {0x10: "Program Start", 0x11: "Program End", 0x22: "Break Start", 0x23: "Break End",
             0x30: "Provider Ad Start", 0x31: "Provider Ad End", 0x32: "Distributor Ad Start",
             0x33: "Distributor Ad End", 0x34: "Provider Placement Opportunity Start",
             0x35: "Provider Placement Opportunity End", 0x36: "Distributor Placement Opportunity Start",
             0x37: "Distributor Placement Opportunity End"}
SEG_AD_START = {0x22, 0x30, 0x32, 0x34, 0x36, 0x38, 0x3A, 0x44, 0x46}
SEG_AD_END = {0x23, 0x31, 0x33, 0x35, 0x37, 0x39, 0x3B, 0x45, 0x47}


def _splice_time(r):
    if r.get(1):
        r.skip(6)
        return r.get(33) / 90000.0
    r.skip(7)
    return None


def parse_scte35(sec):
    """Decode a splice_info_section (SCTE-35). Returns a dict, or None if it is not a valid section."""
    if len(sec) < 18 or sec[0] != 0xFC or crc32_mpeg2(sec) != 0:
        return None
    if sec[4] & 0x80:
        return {"cmd": "encrypted"}
    cmd_len = ((sec[11] & 0x0F) << 8) | sec[12]
    cmd_type = sec[13]
    r = BitReader(sec[14:])
    out = {"cmd": {0x00: "splice_null", 0x05: "splice_insert", 0x06: "time_signal"}.get(cmd_type, hex(cmd_type)),
           "out": None, "duration": None, "segments": [], "cancel": False}
    try:
        if cmd_type == 0x05:
            r.skip(32)                                  # splice_event_id
            if r.get(1):
                out["cancel"] = True
                return out
            r.skip(7)
            ooni, prog, dflag, immediate = r.get(1), r.get(1), r.get(1), r.get(1)
            r.skip(4)
            if prog and not immediate:
                _splice_time(r)
            if not prog:
                for _ in range(r.get(8)):
                    r.skip(8)
                    if not immediate:
                        _splice_time(r)
            if dflag:
                r.skip(7)                               # auto_return + reserved
                out["duration"] = r.get(33) / 90000.0
            r.skip(32)
            out["out"] = bool(ooni)
        elif cmd_type == 0x06:
            _splice_time(r)
        end = 14 + (cmd_len if cmd_len != 0xFFF else r.byte_pos())
        dl = (sec[end] << 8) | sec[end + 1]
        i, stop = end + 2, min(end + 2 + dl, len(sec) - 4)
        while i + 2 <= stop:
            tag, ln = sec[i], sec[i + 1]
            body = sec[i + 2:i + 2 + ln]
            if tag == 0x02 and body[:4] == b"CUEI":
                d = BitReader(body[4:])
                d.skip(32)
                if not d.get(1):
                    d.skip(7)
                    prog, dflag, dnr = d.get(1), d.get(1), d.get(1)
                    d.skip(5)
                    if not prog:
                        for _ in range(d.get(8)):
                            d.skip(48)
                    dur = d.get(40) / 90000.0 if dflag else None
                    d.get(8)
                    d.skip(8 * d.get(8))                # upid
                    type_id = d.get(8)
                    out["segments"].append({"type_id": type_id, "duration": dur,
                                            "name": SEG_TYPES.get(type_id, hex(type_id))})
            i += 2 + ln
    except IndexError:
        pass
    return out


def split_sections(buf):
    """Pull complete SCTE-35 sections off the front of a byte buffer. Returns (sections, rest)."""
    secs = []
    while True:
        j = buf.find(b"\xFC")
        if j < 0:
            return secs, b""
        buf = buf[j:]
        if len(buf) < 3:
            return secs, buf
        n = (((buf[1] & 0x0F) << 8) | buf[2]) + 3
        if len(buf) < n:
            return secs, buf
        sec = buf[:n]
        if crc32_mpeg2(sec) == 0:
            secs.append(sec)
            buf = buf[n:]
        else:
            buf = buf[1:]                               # not a section start: resync


def srt_url_for_slt(url):
    """ffmpeg-style srt:// URL (latency in microseconds) -> srt-live-transmit URL (milliseconds)."""
    u = urllib.parse.urlsplit(url)
    q = urllib.parse.parse_qsl(u.query)
    keep = {"mode", "passphrase", "pbkeylen", "streamid", "maxbw", "oheadbw", "tlpktdrop", "nakreport",
            "lossmaxttl", "transtype", "messageapi", "payloadsize", "adapter", "enforcedencryption"}
    out = []
    for k, v in q:
        if k in ("latency", "rcvlatency", "peerlatency"):
            ms = int(float(v) / 1000) if float(v) >= 10000 else int(float(v))
            out.append((k, str(ms)))
        elif k == "connect_timeout":
            out.append(("conntimeo", v))
        elif k in keep:
            out.append((k, v))
    return urllib.parse.urlunsplit((u.scheme, u.netloc, u.path, urllib.parse.urlencode(out), ""))


# --------------------------------------------------------------------------- sources
RE_PROG = re.compile(r"^out_time_us=(\d+)")
RE_SPEED = re.compile(r"^speed=\s*([\d.]+)x")
RE_BLACK = re.compile(r"\[Parsed_blackframe.*pblack:(\d+)")
RE_FREEZE_S = re.compile(r"freezedetect\.freeze_start")
RE_FREEZE_E = re.compile(r"freezedetect\.freeze_end")
RE_SIL_S = re.compile(r"silence_start:")
RE_SIL_E = re.compile(r"silence_end:")
RE_R128 = re.compile(r"\[Parsed_ebur128.*?M:\s*(-?[\d.]+|-inf)\s+S:\s*(-?[\d.]+|-inf)\s+I:\s*(-?[\d.]+)\s*LUFS"
                     r".*?LRA:\s*([\d.]+).*?(?<!F)TPK:\s*([-\d.\sinf]+)dBFS")
RE_FTPK = re.compile(r"FTPK:\s*([-\d.\sinf]+)dBFS")
RE_DECERR = re.compile(r"(error while decoding|corrupt|concealing|non-existing PPS|Invalid NAL|"
                       r"missing picture|decode_slice_header error|Packet corrupt|PES packet size mismatch)",
                       re.I)


RE_META = re.compile(r"\[Parsed_(a?metadata)_\d+ @ [^\]]+\] (?:frame:\d+\s+pts:\S+\s+pts_time:(\S+)|lavfi\.\S+=(\S+))")


def _num(s):
    """Parse an ffmpeg level; '-inf'/'nan' (digital silence) become -120 so the JSON stays valid."""
    try:
        v = float(s)
    except ValueError:
        return -120.0
    return v if v == v and abs(v) != float("inf") else -120.0


class Source:
    def __init__(self, cfg, app):
        self.cfg, self.app = cfg, app
        self.id = cfg["id"]
        self.name = cfg.get("name", self.id)
        self.note = cfg.get("note", "")
        self.group = cfg.get("group")
        self.type = cfg.get("type") or self._guess_type(cfg["url"])
        self.url = cfg["url"]
        self.priority = cfg.get("priority", False)
        self.th = merge(merge(DEFAULTS, app.cfg.get("thresholds")), cfg.get("thresholds"))
        self.stopping = False
        self.proc = None
        self.has_v = self.has_a = False
        self.info = {}
        self.started = now()
        self.restarts = 0
        self.ff_started = 0.0
        self.last_progress = 0.0
        self.out_us = -1
        self.speed = None
        self.last_black = 0.0
        self.frozen = False
        self.silent = False
        self.m = self.s = self.i = self.lra = None
        self.tp_window = collections.deque(maxlen=10)   # 10 x 100 ms frames
        self.decode_errs = collections.deque()
        self.hashes = collections.deque(maxlen=int(self.th["content_match"]["window_s"]) + 5)
        self.mtrend = collections.deque(maxlen=3600)     # 1 Hz momentary loudness, last hour
        self.minute_acc = None
        self.snap = os.path.join(app.data_dir, "snaps", f"{self.id}.jpg")
        self.events = {}                                 # kind -> event id
        th = self.th
        self.alarms = {
            "down":     Alarm("down", FAULT, 0, th["down"]["clear_s"]),
            "black":    Alarm("black", FAULT, th["black"]["raise_s"], th["black"]["clear_s"]),
            "freeze":   Alarm("freeze", FAULT, th["freeze"]["raise_s"], th["freeze"]["clear_s"]),
            "silence":  Alarm("silence", FAULT, th["silence"]["raise_s"], th["silence"]["clear_s"]),
            "loudness": Alarm("loudness", WARN, th["loudness"]["raise_s"], th["loudness"]["clear_s"]),
            "true_peak": Alarm("true_peak", WARN, th["true_peak"]["raise_s"], th["true_peak"]["clear_s"]),
            "decode_errors": Alarm("decode_errors", WARN, 0, th["decode_errors"]["clear_s"]),
            "content_mismatch": Alarm("content_mismatch", WARN, th["content_match"]["raise_s"],
                                      th["content_match"]["clear_s"]),
        }
        self.ad_open = None                              # (start wall time, planned duration s)
        self.scte_idx = None                             # ordinal of the SCTE-35 data stream (0:d:N)
        self.clock_test = bool(cfg.get("clock_test", cfg.get("sync_test", False)))
        self.clock_lat = collections.deque(maxlen=50)    # (wall, latency ms) from the clock strip
        self.srt_relay = (self.type == "srt" and cfg.get("srt_stats", True) is not False
                          and shutil.which("srt-live-transmit") is not None)
        self.relay = None
        self.srt = {}                                    # latest SRT link statistics
        self.srt_hist = collections.deque(maxlen=120)    # (wall, recv, lost, retrans, dropped) cumulative
        self.quiet_until = 0.0                           # no 'down' alarm during a planned decoder restart
        self.sync_test = bool(cfg.get("sync_test"))
        self.sync_cur = {}                               # latest pts_time per metadata filter
        self.sync_prev = {"metadata": 0.0, "ametadata": -200.0}
        self.v_edges = collections.deque(maxlen=20)      # flash onsets (stream seconds)
        self.a_edges = collections.deque(maxlen=40)      # beep onsets (stream seconds)
        self.sync_offsets = collections.deque(maxlen=int(self.th["lip_sync"]["pairs"]))
        self.last_sync_pair = 0.0
        if self.sync_test:
            ls = self.th["lip_sync"]
            self.alarms["lip_sync"] = Alarm("lip_sync", WARN, ls["raise_s"], ls["clear_s"])
            self.alarms["sync_signal_missing"] = Alarm("sync_signal_missing", WARN, ls["missing_s"], 4)
        self.alarms["ad_break_stuck"] = Alarm("ad_break_stuck", WARN, 0, 5)
        if self.type == "srt":
            self.alarms["srt_link"] = Alarm("srt_link", WARN, 0, th["srt"]["clear_s"])
        if th["clock"].get("max_latency_s"):
            self.alarms["latency"] = Alarm("latency", WARN, 10, 10)
        self.manifest = None
        if self.type in ("hls", "dash"):
            self.manifest = ManifestChecker(self)
            self.alarms["rendition"] = Alarm("rendition", WARN, 0, 10)
            self.alarms["manifest"] = Alarm("manifest", FAULT, 0, 5)

    @staticmethod
    def _guess_type(url):
        u = url.lower()
        for p in ("srt", "udp", "rtp", "rtmp", "rtsp"):
            if u.startswith(p + "://") or u.startswith(p + "s://"):
                return p
        if ".mpd" in u:
            return "dash"
        return "hls"

    # ---------------- ffmpeg lifecycle
    def start(self):
        if self.manifest:
            self.manifest.start()
        threading.Thread(target=self._run, daemon=True, name="ff-" + self.id).start()

    def _input_opts(self, url):
        t = self.type
        if t in ("hls", "dash"):
            return ["-rw_timeout", "10000000", "-reconnect", "1", "-reconnect_streamed", "1",
                    "-reconnect_delay_max", "4"], url
        if t in ("udp", "rtp"):
            if "?" not in url:
                url += "?fifo_size=1000000&overrun_nonfatal=1&timeout=5000000"
            return [], url
        if t in ("rtmp", "rtsp"):
            return ["-rw_timeout", "10000000"], url
        return [], url  # srt: put latency/timeout params in the URL

    def _ffprobe(self, url):
        opts, url = self._input_opts(url)
        cmd = ["ffprobe", "-v", "error", "-show_streams", "-of", "json"] + opts + [url]
        try:
            out = subprocess.run(cmd, capture_output=True, timeout=25).stdout
            streams = json.loads(out or b"{}").get("streams", [])
        except Exception as e:
            LOG.warning("[%s] ffprobe failed: %s", self.id, e)
            return False
        v = next((s for s in streams if s.get("codec_type") == "video"), None)
        a = next((s for s in streams if s.get("codec_type") == "audio"), None)
        self.has_v, self.has_a = bool(v), bool(a)
        data = [s for s in streams if s.get("codec_type") == "data"]
        self.scte_idx = next((i for i, s in enumerate(data) if s.get("codec_name") == "scte_35"), None)
        self.info = {
            "video": f'{v.get("height", "?")}{"i" if v.get("field_order") in ("tt", "bb", "tb", "bt") else "p"}'
                     f'{self._fps(v.get("avg_frame_rate") or v.get("r_frame_rate"))} {v.get("codec_name", "")}'
                     if v else "",
            "audio": f'{a.get("codec_name", "")} {a.get("channels", "?")}ch {a.get("sample_rate", "")}'
                     if a else "",
        }
        return self.has_v or self.has_a

    @staticmethod
    def _fps(r):
        try:
            n, d = r.split("/")
            f = float(n) / float(d)
            return f"{f:.2f}".rstrip("0").rstrip(".")
        except Exception:
            return ""

    def _build_cmd(self, url, fds=None, from_stdin=False):
        th, fds = self.th, fds or {}
        opts, url = self._input_opts(url)
        cmd = ["ffmpeg", "-hide_banner", "-nostats", "-loglevel", "info", "-progress", "pipe:2"]
        if from_stdin:      # SRT arrives through srt-live-transmit (for its link statistics)
            cmd += ["-f", "mpegts", "-i", "pipe:0"]
        else:
            cmd += ["-nostdin"] + opts + ["-i", url]
        graph, maps = [], []
        sync = self.sync_test and self.has_v and self.has_a
        clock = "clock" in fds and self.has_v
        vin, ain = "[0:v:0]", "[0:a:0]"
        vbranches = (["vsyn"] if sync else []) + (["vclkin"] if clock else [])
        if vbranches:
            graph.append(f"[0:v:0]split={len(vbranches) + 1}[vmain]" + "".join(f"[{b}]" for b in vbranches))
            vin = "[vmain]"
        if clock:
            # the generator's binary clock: 34 boxes along the top 4 % -> 34 grey bytes per frame
            graph.append("[vclkin]crop=iw:ih*0.02:0:ih*0.01,scale=34:1:flags=area,format=gray[vclk]")
            maps += ["-map", "[vclk]", "-f", "rawvideo", f"pipe:{fds['clock']}"]
        if "scte" in fds:
            maps += ["-map", f"0:d:{self.scte_idx}", "-c", "copy", "-f", "data", f"pipe:{fds['scte']}"]
        if sync:
            ls = th["lip_sync"]
            bx, by, bw, bh = ls["box"]
            # full frame rate on the sync branch: flash timing is frame-accurate (40 ms at 25 fps)
            graph.append(f"[vsyn]crop=iw*{bw}:ih*{bh}:iw*{bx}:ih*{by},signalstats,"
                         "metadata=mode=print:key=lavfi.signalstats.YAVG[vsync]")
            # 1 kHz band-pass so the 400 Hz bed tone is ignored; 5 ms analysis blocks
            graph.append(f"[0:a:0]asplit=2[amain][asyn];[asyn]bandpass=f={ls['beep_hz']}:width_type=q:w=4,"
                         "asetnsamples=n=240:p=0,astats=metadata=1:reset=1:measure_perchannel=none:"
                         "measure_overall=RMS_level,ametadata=mode=print:key=lavfi.astats.Overall.RMS_level[async]")
            maps += ["-map", "[vsync]", "-f", "null", "-", "-map", "[async]", "-f", "null", "-"]
            ain = "[amain]"
        if self.has_v:
            graph.append(
                f"{vin}fps=5,scale=480:-2,split=3[va][vh][vs];"
                f"[va]blackframe=amount=98:threshold=32,"
                f"freezedetect=n={th['freeze']['noise_db']}dB:d={th['freeze']['detect_s']}[vo];"
                "[vh]fps=1,scale=9:8,format=gray[vhash];"
                "[vs]fps=1/2,scale=480:-2[vsnap]")
            maps += ["-map", "[vo]", "-f", "null", "-",
                     "-map", "[vsnap]", "-q:v", "6", "-update", "1", "-y", self.snap,
                     "-map", "[vhash]", "-f", "rawvideo", "pipe:1"]
        if self.has_a:
            graph.append(
                f"{ain}ebur128=peak=true:framelog=info,"
                f"silencedetect=n={th['silence']['level_db']}dB:d={th['silence']['detect_s']}[ao]")
            maps += ["-map", "[ao]", "-f", "null", "-"]
        return cmd + ["-filter_complex", ";".join(graph)] + maps

    def _run(self):
        backoff = 2
        while not self.stopping:
            url = self.manifest.resolve_decode_url() if self.manifest else self.url
            if not self._ffprobe(url):
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)
                continue
            # extra output pipes: clock strip bytes, SCTE-35 sections
            pipes = {}
            if self.clock_test and self.has_v:
                pipes["clock"] = os.pipe()
            if self.scte_idx is not None:
                pipes["scte"] = os.pipe()
            stdin = None
            if self.srt_relay:
                stdin = self._start_relay(url)
            cmd = self._build_cmd(url, {k: w for k, (r, w) in pipes.items()}, from_stdin=stdin is not None)
            LOG.info("[%s] starting ffmpeg (%s%s)", self.id, self.type, ", via srt-live-transmit" if stdin else "")
            t0 = self.ff_started = now()
            self.out_us = -1          # out_time restarts at 0 for every new ffmpeg process
            self.v_edges.clear(); self.a_edges.clear(); self.sync_cur.clear(); self.clock_lat.clear()
            try:
                self.proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=-1,
                                             stdin=stdin if stdin is not None else subprocess.DEVNULL,
                                             pass_fds=tuple(w for r, w in pipes.values()))
            except FileNotFoundError:
                LOG.error("ffmpeg not found on PATH")
                return
            finally:
                for r, w in pipes.values():
                    os.close(w)
                if stdin is not None:
                    stdin.close()
            if "clock" in pipes:
                threading.Thread(target=self._read_clock, args=(pipes["clock"][0],), daemon=True).start()
            if "scte" in pipes:
                threading.Thread(target=self._read_scte, args=(pipes["scte"][0],), daemon=True).start()
            if self.has_v:
                threading.Thread(target=self._read_hashes, args=(self.proc,), daemon=True).start()
            self._read_stderr(self.proc)
            self.proc.wait()
            self._stop_relay()
            self.frozen = self.silent = False
            if self.stopping:
                break
            self.restarts += 1
            backoff = 2 if now() - t0 > 60 else min(backoff * 2, 60)
            LOG.warning("[%s] ffmpeg exited (rc=%s), restarting in %ss", self.id, self.proc.returncode, backoff)
            time.sleep(backoff)

    def kill(self):
        for p in (self.proc, self.relay):
            if p and p.poll() is None:
                try:
                    p.terminate()
                    p.wait(3)
                except Exception:
                    p.kill()

    # ---------------- SRT through srt-live-transmit (link statistics)
    def _start_relay(self, url):
        r, w = os.pipe()
        every = int(self.th["srt"]["stats_every_packets"])
        cmd = ["srt-live-transmit", "-q", f"-s:{every}", "-pf:json", "-f", f"-statsout:/dev/fd/{w}",
               srt_url_for_slt(url), "file://con"]
        try:
            self.relay = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, pass_fds=(w,))
        finally:
            os.close(w)
        threading.Thread(target=self._read_srt_stats, args=(r,), daemon=True).start()
        return self.relay.stdout

    def _stop_relay(self):
        p, self.relay = self.relay, None
        if p and p.poll() is None:
            p.terminate()
            try:
                p.wait(3)
            except Exception:
                p.kill()

    def _read_srt_stats(self, fd):
        with os.fdopen(fd, "rb", buffering=0) as f:
            for raw in f:
                try:
                    st = json.loads(raw)
                except ValueError:
                    continue
                rc, link = st.get("recv", {}), st.get("link", {})
                t = now()
                self.srt_hist.append((t, rc.get("packets", 0), rc.get("packetsLost", 0),
                                      rc.get("packetsRetransmitted", 0), rc.get("packetsDropped", 0)))
                self.srt.update({"rtt_ms": round(link.get("rtt", 0), 1), "mbps": round(rc.get("mbitRate", 0), 2),
                                 "buffer_ms": rc.get("msBuf"), "latency_ms": rc.get("msTsbPdDelay"), "at": t})

    def srt_window(self, t, window=60):
        """Packets received, lost, resent and dropped over the last minute."""
        h = [x for x in self.srt_hist if t - x[0] <= window]
        if len(h) < 2:
            return None
        a, b = h[0], h[-1]
        recv, lost, rtx, drop = (b[i] - a[i] for i in (1, 2, 3, 4))
        if recv < 0:    # counters restarted (new connection)
            return None
        return {"recv": recv, "lost": lost, "retrans": rtx, "dropped": drop,
                "loss_pct": round(100.0 * lost / max(1, recv + lost), 2)}

    # ---------------- clock strip (end-to-end latency) and SCTE-35 readers
    def _read_clock(self, fd):
        with os.fdopen(fd, "rb", buffering=0) as f:
            buf = b""
            while True:
                chunk = f.read(34 * 25)
                if not chunk:
                    return
                buf += chunk
                while len(buf) >= 34:
                    b, buf = buf[:34], buf[34:]
                    if b[0] < 160 or b[33] > 90 or now() - self.ff_started < 5:
                        continue        # no strip in this picture, or still catching up after connecting
                    v = 0
                    for x in b[1:33]:
                        v = (v << 1) | (1 if x > 128 else 0)
                    d = (int(time.time() * 1000) - v) % (1 << 32)
                    if d > (1 << 31):
                        d -= 1 << 32
                    if -2000 < d < 120000:
                        self.clock_lat.append((now(), d))

    def clock_latency(self):
        recent = [d for t, d in self.clock_lat if now() - t < 5]
        if len(recent) < 5:
            return None
        recent.sort()
        return max(0.0, recent[len(recent) // 2] / 1000.0)

    def _read_scte(self, fd):
        with os.fdopen(fd, "rb", buffering=0) as f:
            buf = b""
            while True:
                chunk = f.read(4096)
                if not chunk:
                    return
                secs, buf = split_sections(buf + chunk)
                for sec in secs:
                    self._on_scte(parse_scte35(sec))

    def _on_scte(self, cue):
        if not cue or cue["cmd"] == "splice_null":
            return          # heartbeats
        t = now()
        if cue["cmd"] == "splice_insert" and not cue["cancel"]:
            self.ad_cue(cue["out"], t, cue["duration"] if cue["out"] else None,
                        "SCTE-35 splice_insert " + ("OUT" if cue["out"] else "IN"))
        elif cue["cmd"] == "time_signal" and cue["segments"]:
            for sg in cue["segments"]:
                if sg["type_id"] in SEG_AD_START:
                    self.ad_cue(True, t, sg["duration"], f"SCTE-35 {sg['name']}")
                elif sg["type_id"] in SEG_AD_END:
                    self.ad_cue(False, t, None, f"SCTE-35 {sg['name']}")
                else:
                    self.info_event("ad_marker", f"SCTE-35 {sg['name']}")
        else:
            self.info_event("ad_marker", f"SCTE-35 {cue['cmd']}" + (" (cancel)" if cue["cancel"] else ""))

    def _read_hashes(self, proc):
        while True:
            b = proc.stdout.read(72)
            if not b or len(b) < 72:
                return
            bits = 0
            for y in range(8):
                row = b[y * 9:(y + 1) * 9]
                for x in range(8):
                    bits = (bits << 1) | (1 if row[x] > row[x + 1] else 0)
            self.hashes.append((now(), bits))

    def _read_stderr(self, proc):
        for raw in iter(proc.stderr.readline, b""):
            line = raw.decode("utf-8", "replace").rstrip()
            t = now()
            m = RE_PROG.match(line)
            if m:
                us = int(m.group(1))
                if us > self.out_us:
                    self.out_us, self.last_progress = us, t
                continue
            m = RE_SPEED.match(line)
            if m:
                self.speed = float(m.group(1))
                continue
            if "metadata_" in line:
                m = RE_META.search(line)
                if m:
                    self._sync_line(m.group(1), m.group(2), m.group(3))
                continue
            if "Parsed_ebur128" in line:
                m = RE_R128.search(line)
                if m:
                    self.m, self.s, self.i, self.lra = (_num(m.group(1)), _num(m.group(2)),
                                                        _num(m.group(3)), _num(m.group(4)))
                    f = RE_FTPK.search(line)
                    if f:
                        self.tp_window.append(max(_num(x) for x in f.group(1).split()))
                continue
            if RE_BLACK.search(line):
                self.last_black = t
            elif RE_FREEZE_S.search(line):
                self.frozen = True
            elif RE_FREEZE_E.search(line):
                self.frozen = False
            elif RE_SIL_S.search(line):
                self.silent = True
            elif RE_SIL_E.search(line):
                self.silent = False
            elif RE_DECERR.search(line) and t - self.ff_started > 10:
                # joining a live stream mid-GOP always produces a burst of errors: ignore the first 10 s
                self.decode_errs.append(t)

    # ---------------- lip sync (flash/beep)
    def _sync_line(self, kind, pts, val):
        if pts is not None:
            try:
                self.sync_cur[kind] = float(pts)
            except ValueError:
                pass
            return
        t = self.sync_cur.get(kind)
        if t is None:
            return
        v, ls, prev = _num(val), self.th["lip_sync"], self.sync_prev[kind]
        if kind == "metadata":
            if v > ls["flash_luma"] >= prev:
                self.v_edges.append(t)
        else:
            if v > ls["beep_db"] >= prev:
                self.a_edges.append(t)
            self._sync_pair(t)
        self.sync_prev[kind] = v

    def _sync_pair(self, apts):
        """Pair each flash with the nearest beep once audio has moved 0.9 s past it."""
        while self.v_edges and apts > self.v_edges[0] + 0.9:
            v = self.v_edges.popleft()
            near = [a for a in self.a_edges if abs(a - v) < 0.9]
            if near:
                a = min(near, key=lambda x: abs(x - v))
                self.sync_offsets.append((a - v) * 1000.0)
                self.last_sync_pair = now()
        while self.a_edges and self.a_edges[0] < apts - 5:
            self.a_edges.popleft()

    def sync_ms(self):
        if not self.sync_offsets or now() - self.last_sync_pair > 10:
            return None
        o = sorted(self.sync_offsets)
        return o[len(o) // 2]

    # ---------------- per-second evaluation
    def tick(self, t, peers):
        if self.stopping:
            return
        th = self.th
        running = self.proc is not None and self.proc.poll() is None
        stalled = t - self.last_progress > th["down"]["stall_s"]
        quiet = t - max(self.last_progress, self.ff_started)
        if running and quiet > max(th["down"]["stall_s"] * 2, 20):
            LOG.warning("[%s] no progress for %.0fs, restarting decoder", self.id, quiet)
            self.kill()
        down = (not running) or stalled
        if not self.last_progress and t - self.started < th["down"]["stall_s"] + 20:
            down = False  # startup grace while ffprobe/ffmpeg connect
        if t < self.quiet_until and not self.alarms["down"].active:
            down = False  # planned decoder restart (e.g. back to the preferred rendition)
        self._apply("down", down, t, "no decoded output" if down else "")

        if not down:
            is_black = self.has_v and t - self.last_black < 1.5
            self._apply("black", is_black, t, "picture black")
            # a test pattern is static by design: while its flash/beep keeps arriving the feed is alive
            test_alive = self.sync_test and t - self.last_sync_pair < 5
            self._apply("freeze", self.has_v and self.frozen and not is_black and not test_alive, t,
                        "picture frozen")
            self._apply("silence", self.has_a and self.silent, t, f"audio below {th['silence']['level_db']} dBFS")
            lo = th["loudness"]
            off = (self.has_a and not self.silent and self.s is not None and self.s > -70 and
                   abs(self.s - lo["target_lufs"]) > lo["tolerance_lu"])
            self._apply("loudness", off, t, f"short-term {self.s:.1f} LUFS vs {lo['target_lufs']}" if off else "")
            tp = max(self.tp_window) if self.tp_window else None
            over = tp is not None and tp > th["true_peak"]["max_dbtp"]
            self._apply("true_peak", over, t, f"true peak {tp:.1f} dBTP" if over else "")
            while self.decode_errs and t - self.decode_errs[0] > 60:
                self.decode_errs.popleft()
            n = len(self.decode_errs)
            self._apply("decode_errors", n >= th["decode_errors"]["per_min"], t, f"{n} decode errors/min")
            self._apply("content_mismatch", *self._mismatch(t, peers))
            if self.sync_test:
                ls, off = th["lip_sync"], self.sync_ms()
                bad = off is not None and (off > ls["audio_late_ms"] or off < -ls["audio_early_ms"])
                why = (f"audio {abs(off):.0f} ms {'late' if off > 0 else 'early'}" if off is not None else "")
                self._apply("lip_sync", bad, t, why)
                missing = (self.has_v and self.has_a and t - self.ff_started > 15 and
                           t - self.last_sync_pair > ls["missing_s"])
                self._apply("sync_signal_missing", missing, t, "no flash/beep pairs detected")

        if self.manifest:
            bad, detail = self.manifest.rendition_state()
            allbad = bool(self.manifest.variants) and len(bad) == len(self.manifest.variants)
            self._apply("manifest", (not self.manifest.ok) or allbad, t,
                        self.manifest.err or "all renditions failing")
            self._apply("rendition", bool(bad) and not allbad, t, detail)


        stuck, why = self.ad_stuck(t)
        self._apply("ad_break_stuck", stuck, t, why)
        if "srt_link" in self.alarms:
            w, sth = self.srt_window(t), th["srt"]
            bad = bool(w) and (w["dropped"] >= sth["drops_per_min"] or w["loss_pct"] >= sth["loss_pct"])
            self._apply("srt_link", bad and not down, t,
                        f"{w['dropped']} packets dropped, {w['loss_pct']}% lost in the last minute" if bad else "")
        if "latency" in self.alarms:
            lat, mx = self.latency(), th["clock"]["max_latency_s"]
            self._apply("latency", lat is not None and lat > mx, t,
                        f"latency {lat:.1f} s (limit {mx} s)" if lat is not None else "")

        # trends / minute accounting
        if self.m is not None and not down:
            self.mtrend.append((t, self.m if self.m > -70 else -70))
        ok = not any(a.active and a.severity == FAULT for a in self.alarms.values())
        minute = int(t // 60)
        acc = self.minute_acc
        if acc and acc["minute"] != minute:
            self.app.store.add_minute(self.id, acc["minute"], acc["n"], acc["ok"], acc["m_sum"], acc["m_n"],
                                      acc["tp"], acc["lat"])
            acc = None
        if acc is None:
            acc = self.minute_acc = {"minute": minute, "n": 0, "ok": 0, "m_sum": 0.0, "m_n": 0, "tp": None,
                                     "lat": None}
        acc["n"] += 1
        acc["ok"] += 1 if ok else 0
        if self.m is not None and self.m > -70 and not down:
            acc["m_sum"] += self.m
            acc["m_n"] += 1
        if self.tp_window and not down:
            acc["tp"] = max(acc["tp"] if acc["tp"] is not None else -200, max(self.tp_window))
        lat = self.latency()
        if lat is not None:
            acc["lat"] = lat

    def flush_minute(self):
        acc = self.minute_acc
        if acc and acc["n"]:
            self.app.store.add_minute(self.id, acc["minute"], acc["n"], acc["ok"], acc["m_sum"], acc["m_n"],
                                      acc["tp"], acc["lat"])
            self.minute_acc = None

    def _mismatch(self, t, peers):
        cm = self.th["content_match"]
        if not cm.get("enabled") or not self.group or not self.has_v or not self.hashes:
            return False, t, ""
        ts, h = self.hashes[-1]
        if t - ts > 3 or self.alarms["black"].active or self.alarms["freeze"].active:
            return False, t, ""
        others = [p for p in peers if p is not self and p.group == self.group and p.hashes and
                  not p.alarms["down"].active and not p.alarms["black"].active]
        group_size = sum(1 for p in peers if p.group == self.group)
        if not others or (group_size > 2 and len(others) < 2):
            return False, t, ""   # with 3+ paths we need two healthy references to know who is wrong
        best = 64
        for p in others:
            for _, ph in p.hashes:
                best = min(best, bin(h ^ ph).count("1"))
        bad = best > cm["max_distance"]
        return bad, t, (f"picture differs from {', '.join(p.name for p in others)} (distance {best})"
                        if bad else "")

    def _apply(self, kind, cond, t, detail=""):
        a = self.alarms[kind]
        tr = a.update(cond, t, detail)
        if tr == "raise":
            self.events[kind] = self.app.store.open_event(self.id, kind, a.severity, a.since, a.detail)
            LOG.warning("[%s] %s %s: %s", self.id, a.severity, kind, a.detail)
            self.app.notify.send({"source": self.id, "name": self.name, "kind": kind, "severity": a.severity,
                                  "state": "raise", "ts": a.since, "detail": a.detail})
        elif tr == "clear":
            dur = t - (a.since or t)
            eid = self.events.pop(kind, None)
            if eid:
                self.app.store.close_event(eid, t)
            LOG.info("[%s] cleared %s after %.0fs", self.id, kind, dur)
            self.app.notify.send({"source": self.id, "name": self.name, "kind": kind, "severity": a.severity,
                                  "state": "clear", "ts": t, "duration": round(dur, 1), "detail": a.detail})

    def planned_restart(self, quiet_s=25):
        self.quiet_until = now() + quiet_s
        self.kill()

    # ---------------- ad breaks (HLS tags and SCTE-35 in MPEG-TS)
    def ad_cue(self, is_out, start, planned, label):
        self.info_event("ad_marker", f"{label}" + (f" planned {planned:.0f}s" if planned else ""))
        self.ad_open = (start, planned) if is_out else None

    def ad_stuck(self, t):
        if not self.ad_open:
            return False, ""
        start, dur = self.ad_open
        limit = (dur or 120) + self.th["ad_break"]["grace_s"]
        running = t - start
        return running > limit, f"ad break open {running:.0f}s (planned {f'{dur:.0f}' if dur else '?'}s)"

    def info_event(self, kind, detail):
        t = now()
        eid = self.app.store.open_event(self.id, kind, INFO, t, detail)
        self.app.store.close_event(eid, t)
        self.app.notify.send({"source": self.id, "name": self.name, "kind": kind, "severity": INFO,
                              "state": "info", "ts": t, "detail": detail})

    def latency(self):
        """End-to-end latency from the clock strip if present, else the manifest's live-edge latency."""
        c = self.clock_latency() if self.clock_test else None
        if c is not None:
            return c
        return self.manifest.latency if self.manifest else None

    def latency_source(self):
        if self.clock_test and self.clock_latency() is not None:
            return "clock"
        return "manifest" if self.manifest and self.manifest.latency is not None else None

    def status(self):
        active = [{"kind": a.kind, "severity": a.severity, "since": a.since, "detail": a.detail}
                  for a in self.alarms.values() if a.active]
        sev = FAULT if any(a["severity"] == FAULT for a in active) else WARN if active else "OK"
        av, cov = self.app.availability(self.id)
        tp = max(self.tp_window) if self.tp_window else None
        st = {
            "id": self.id, "name": self.name, "note": self.note, "type": self.type, "group": self.group,
            "priority": self.priority, "state": sev, "alarms": active,
            "has_video": self.has_v, "has_audio": self.has_a, "info": self.info,
            "flags": {"A": self.has_a, "V": self.has_v,
                      "S": not self.alarms["down"].active},
            "m": self.m, "s": self.s, "i": self.i, "lra": self.lra, "tp": tp,
            "latency": round(self.latency(), 2) if self.latency() is not None else None,
            "latency_source": self.latency_source(),
            "srt": dict(self.srt, **(self.srt_window(now()) or {})) if self.srt else None,
            "ad_open": bool(self.ad_open),
            "sync_test": self.sync_test,
            "sync_ms": round(self.sync_ms()) if self.sync_ms() is not None else None,
            "speed": self.speed, "restarts": self.restarts,
            "availability": av, "coverage_s": cov,
            "snap": f"/snap/{self.id}.jpg?t={int(os.path.getmtime(self.snap))}"
                    if self.has_v and os.path.exists(self.snap) else None,
        }
        if self.manifest:
            st["renditions"] = [{"res": v["res"], "bw": v["bw"], "ok": v["ok"], "err": v["err"],
                                 "decoded": v["uri"] == self.manifest.decode_uri,
                                 "seg_ms": v["last_seg_ms"]} for v in self.manifest.variants]
        return st


# --------------------------------------------------------------------------- app
class App:
    def __init__(self, cfg_path):
        with open(cfg_path) as f:
            self.cfg = json.load(f)
        self.site = self.cfg.get("site", "MCR")
        self.title = self.cfg.get("title", "VIEWER PROBE")
        self.data_dir = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(cfg_path)),
                                                     self.cfg.get("data_dir", "data")))
        for d in ("snaps", "reports"):
            os.makedirs(os.path.join(self.data_dir, d), exist_ok=True)
        self.store = Store(os.path.join(self.data_dir, "probe.db"))
        self.store.close_dangling(now())
        self.notify = Notifier(self.cfg, self.site)
        self.sources = [Source(s, self) for s in self.cfg["sources"] if s.get("enabled", True)]
        ids = [s.id for s in self.sources]
        if len(ids) != len(set(ids)):
            raise SystemExit("source ids must be unique")
        self.started = now()
        self._av_cache = {}
        self.last_report_day = dt.date.today()

    def availability(self, sid):
        c = self._av_cache.get(sid)
        if c and now() - c[0] < 30:
            return c[1], c[2]
        av, cov = self.store.availability(sid, now() - 86400)
        self._av_cache[sid] = (now(), round(av, 3) if av is not None else None, cov)
        return self._av_cache[sid][1], cov

    def write_report(self, day):
        start = dt.datetime.combine(day, dt.time()).timestamp()
        rows = self.store.events(start, start + 86400, limit=100000)
        path = os.path.join(self.data_dir, "reports", f"faults_{day.isoformat()}.csv")
        with open(path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["source", "name", "kind", "severity", "start", "end", "duration_s", "detail"])
            names = {s.id: s.name for s in self.sources}
            for r in sorted(rows, key=lambda r: r["start"]):
                dur = round(r["end"] - r["start"], 1) if r["end"] else ""
                w.writerow([r["source"], names.get(r["source"], ""), r["kind"], r["severity"], iso(r["start"]),
                            iso(r["end"]) if r["end"] else "OPEN", dur, r["detail"]])
            w.writerow([])
            w.writerow(["source", "name", "availability_24h_%", "monitored_s"])
            for s in self.sources:
                av, cov = self.store.availability(s.id, start)
                w.writerow([s.id, s.name, f"{av:.3f}" if av is not None else "", cov])
        LOG.info("wrote %s", path)
        return path

    def status(self):
        srcs = [s.status() for s in self.sources]
        return {
            "site": self.site, "title": self.title, "now": now(), "uptime": now() - self.started,
            "counts": {"sources": len(srcs),
                       "ok": sum(1 for s in srcs if s["state"] == "OK"),
                       "warn": sum(1 for s in srcs if s["state"] == WARN),
                       "fault": sum(1 for s in srcs if s["state"] == FAULT)},
            "sources": srcs,
        }

    def ticker(self):
        while True:
            t = now()
            for s in self.sources:
                try:
                    s.tick(t, self.sources)
                except Exception:
                    LOG.exception("tick failed for %s", s.id)
            today = dt.date.today()
            if today != self.last_report_day:
                for s in self.sources:
                    s.flush_minute()
                try:
                    self.write_report(self.last_report_day)
                except Exception:
                    LOG.exception("daily report failed")
                self.last_report_day = today
            time.sleep(max(0.0, 1.0 - (now() - t)))

    def run(self):
        for s in self.sources:
            s.start()
        threading.Thread(target=self.ticker, daemon=True, name="ticker").start()
        host, port = self.cfg.get("listen", "0.0.0.0:8090").rsplit(":", 1)
        srv = http.server.ThreadingHTTPServer((host, int(port)), make_handler(self))
        srv.daemon_threads = True

        def stop(*_):
            LOG.info("stopping")
            threading.Thread(target=srv.shutdown, daemon=True).start()
            procs = []
            for s in self.sources:          # signal every process first, then wait: fast shutdown
                s.stopping = True
                for p in (s.proc, s.relay):
                    if p and p.poll() is None:
                        p.terminate()
                        procs.append(p)
                s.flush_minute()
            deadline = now() + 3
            for p in procs:
                try:
                    p.wait(max(0.1, deadline - now()))
                except Exception:
                    p.kill()

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        LOG.info("dashboard on http://%s:%s/  (%d sources)", host, port, len(self.sources))
        srv.serve_forever()
        srv.server_close()
        LOG.info("stopped")


def make_handler(app):
    static = os.path.join(HERE, "static")

    class H(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def _send(self, code, body, ctype="application/json", extra=None):
            if isinstance(body, (dict, list)):
                body = json.dumps(body).encode()
            elif isinstance(body, str):
                body = body.encode()
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            u = urllib.parse.urlparse(self.path)
            q = dict(urllib.parse.parse_qsl(u.query))
            p = u.path
            try:
                if p in ("/", "/index.html"):
                    with open(os.path.join(static, "index.html"), "rb") as f:
                        return self._send(200, f.read(), "text/html; charset=utf-8")
                if p == "/api/status":
                    return self._send(200, app.status())
                if p == "/api/events":
                    return self._send(200, app.store.events(limit=int(q.get("limit", 100))))
                if p == "/api/trend":
                    sid, win = q.get("id"), int(q.get("window", 300))
                    src = next((s for s in app.sources if s.id == sid), None)
                    if not src:
                        return self._send(404, {"error": "unknown source"})
                    if win <= 3600:
                        cut = now() - win
                        pts = [{"t": t, "m": round(m, 1)} for t, m in src.mtrend if t >= cut]
                    else:
                        pts = app.store.trend(sid, now() - win)
                    return self._send(200, {"id": sid, "window": win, "points": pts})
                if p == "/api/report":
                    day = dt.date.fromisoformat(q.get("date", dt.date.today().isoformat()))
                    path = app.write_report(day)
                    with open(path, "rb") as f:
                        return self._send(200, f.read(), "text/csv",
                                          {"Content-Disposition": f'attachment; filename="{os.path.basename(path)}"'})
                if p.startswith("/snap/"):
                    sid = os.path.basename(p)[:-4]
                    src = next((s for s in app.sources if s.id == sid), None)
                    if src and os.path.exists(src.snap):
                        with open(src.snap, "rb") as f:
                            return self._send(200, f.read(), "image/jpeg")
                    return self._send(404, b"", "image/jpeg")
                if p == "/healthz":
                    return self._send(200, {"ok": True, "uptime": now() - app.started})
                self._send(404, {"error": "not found"})
            except (BrokenPipeError, ConnectionResetError):
                pass
            except Exception as e:
                LOG.exception("http error")
                self._send(500, {"error": str(e)})

    return H


def main():
    ap = argparse.ArgumentParser(description="Viewer-side stream probe")
    ap.add_argument("-c", "--config", default=os.path.join(HERE, "config.json"))
    ap.add_argument("-v", "--verbose", action="store_true")
    ap.add_argument("--report", metavar="YYYY-MM-DD", help="write the fault CSV for a day and exit")
    args = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(message)s")
    app = App(args.config)
    if args.report:
        print(app.write_report(dt.date.fromisoformat(args.report)))
        return
    app.run()


if __name__ == "__main__":
    main()
