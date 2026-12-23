#!/usr/bin/env python3
"""
Colour bars + tone + flash/beep lip-sync test signal, built on ffmpeg.

Picture: SMPTE HD colour bars with a sync box in the centre. The box is black,
         and turns white for 2 frames every --period seconds.
Clock:   a strip of black/white boxes along the top encodes the wall-clock time of each frame in
         milliseconds (network outputs only), so the probe can measure end-to-end latency.
         Sender and probe clocks must be in sync (NTP).
Audio:   continuous 400 Hz bed tone at -24 dBFS, about -23 LUFS (keeps silence alarms quiet)
         plus an 80 ms 1 kHz beep at -10 dBFS at exactly the same instant as the flash.

The viewer probe (sources[].sync_test = true) finds each flash and each beep and
reports the A/V offset in milliseconds. Use --offset-ms to send a deliberate error
and prove the measurement, e.g. --offset-ms 120 makes the audio 120 ms late.

Examples
  # SRT listener on port 9000 (the probe connects as caller)
  python3 bars_sync_gen.py --out "srt://0.0.0.0:9000?mode=listener"
  # UDP multicast
  python3 bars_sync_gen.py --out "udp://239.1.1.20:5000?pkt_size=1316&ttl=4"
  # 60 s file with audio 80 ms late
  python3 bars_sync_gen.py --out test_late80.ts --duration 60 --offset-ms 80
"""
import argparse
import shutil
import signal
import subprocess
import sys
import time

# sync box geometry as fractions of the frame (the probe crops the same area)
BOX = (0.42, 0.42, 0.16, 0.16)   # x, y, w, h


CLOCK_BOXES = 34   # white marker + 32 time bits (MSB first) + black marker
CLOCK_H = 0.04     # strip height as a fraction of the frame (top of picture)


def clock_strip():
    """Binary wall clock along the top of the picture, read back by the probe for end-to-end latency.

    setpts swaps each frame's time for the real wall clock (RTCTIME, microseconds since 1970) so the boxes
    can show it; a second setpts puts the frame-counted timestamps back for the encoder.
    The value is milliseconds since 1970, modulo 2^32 (wraps every ~49 days; the probe handles that).
    """
    n = CLOCK_BOXES
    f = f",setpts=RTCTIME/(TB*1000000),drawbox=x=0:y=0:w=iw:h=ih*{CLOCK_H}:c=black:t=fill"
    f += f",drawbox=x=0:y=0:w=iw/{n}+1:h=ih*{CLOCK_H}:c=white:t=fill"          # left marker: always white
    val = "mod(floor(t*1000),4294967296)"
    for i in range(1, 33):
        bit = 32 - i
        f += (f",drawbox=x=iw*{i}/{n}:y=0:w=iw/{n}+1:h=ih*{CLOCK_H}:c=white:t=fill"
              f":enable='eq(mod(floor({val}/{2 ** bit}),2),1)'")
    return f + ",setpts=N/(FRAME_RATE*TB)"


def build(a):
    w, h = map(int, a.size.split("x"))
    fps, per, flash = a.fps, a.period, 2 / a.fps          # flash = 2 frames
    bx, by, bw, bh = (int(w * BOX[0]), int(h * BOX[1]), int(w * BOX[2]), int(h * BOX[3]))
    on = f"lt(mod(t,{per}),{flash:.4f})"
    v = (f"smptehdbars=s={w}x{h}:r={fps},format=yuv420p,"
         f"drawbox=x={bx}:y={by}:w={bw}:h={bh}:c=black:t=fill,"
         f"drawbox=x={bx}:y={by}:w={bw}:h={bh}:c=white:t=fill:enable='{on}'")
    if a.ident:
        font = f":fontfile='{a.font}'" if a.font else ""
        v += (f",drawtext=text='{a.ident}'{font}:fontcolor=white:fontsize={h // 18}:"
              f"x=(w-text_w)/2:y=h*0.80:box=1:boxcolor=black@0.6:boxborderw=12")
        v += (f",drawtext=text='%{{localtime\\:%T}}'{font}:fontcolor=white:fontsize={h // 22}:"
              f"x=(w-text_w)/2:y=h*0.88:box=1:boxcolor=black@0.6:boxborderw=8")
    beep_dur = 0.08
    beep = f"lt(mod(t,{per}),{beep_dur})"
    # ffmpeg's sine source is fixed at -18 dBFS: bed -> about -23 LUFS, beep -> -10 dBFS
    aud = (f"sine=f=400:r=48000,volume={a.bed_db + 18}dB[bed];"
           f"sine=f=1000:r=48000,volume=8dB,volume=0:enable='not({beep})'[bp];"
           f"[bed][bp]amix=inputs=2:normalize=0,aformat=channel_layouts=stereo")
    if a.offset_ms > 0:            # audio late
        aud += f",adelay={a.offset_ms}:all=1"
    live = "://" in a.out
    if live:                       # pace lavfi sources at real time for network outputs
        v += ",realtime"
        aud += ",arealtime"
        if not a.no_clock:
            v += clock_strip()
    graph = f"{v}[vout];{aud}[aout]"
    if a.offset_ms < 0:            # audio early: delay the picture instead
        graph = graph.replace("[vout]", f",setpts=PTS+{-a.offset_ms / 1000:.3f}/TB[vout]", 1)

    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "warning", "-nostdin", "-y",
           "-filter_complex", graph, "-map", "[vout]", "-map", "[aout]"]
    if a.duration:
        cmd += ["-t", str(a.duration)]
    gop = int(fps * 2)
    cmd += ["-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
            "-b:v", a.vbitrate, "-maxrate", a.vbitrate, "-bufsize", a.vbitrate,
            "-g", str(gop), "-keyint_min", str(gop), "-sc_threshold", "0", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-b:a", "192k", "-ar", "48000"]
    fmt = "mpegts"
    if a.out.startswith("rtmp://"):
        fmt = "flv"
    elif a.out.endswith(".mp4"):
        fmt = "mp4"
    cmd += ["-f", fmt, "-mpegts_flags", "+resend_headers"] if fmt == "mpegts" else ["-f", fmt]
    return cmd + [a.out]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, help="srt://, udp://, rtmp:// URL or a file (.ts/.mp4)")
    ap.add_argument("--size", default="1920x1080")
    ap.add_argument("--fps", type=int, default=25)
    ap.add_argument("--period", type=float, default=2.0, help="seconds between flash/beeps")
    ap.add_argument("--offset-ms", type=int, default=0, help="deliberate sync error; + = audio late")
    ap.add_argument("--duration", type=float, help="stop after N seconds (default: run forever)")
    ap.add_argument("--vbitrate", default="8M")
    ap.add_argument("--bed-db", type=float, default=-24.0, help="400 Hz bed tone level in dBFS (per channel)")
    ap.add_argument("--ident", help="caption text, e.g. 'SRT-1 LINE TEST' (needs a font: see --font)")
    ap.add_argument("--font", help="path to a .ttf font for --ident")
    ap.add_argument("--no-clock", action="store_true", help="leave out the binary clock strip (latency test)")
    ap.add_argument("--print", action="store_true", help="print the ffmpeg command and exit")
    a = ap.parse_args()
    cmd = build(a)
    if a.print:
        print(" ".join(f'"{c}"' if any(ch in c for ch in " ;[]'") else c for c in cmd))
        return
    if not shutil.which("ffmpeg"):
        sys.exit("ffmpeg not found on PATH")
    print(f"sending bars + tone + sync to {a.out}  (offset {a.offset_ms} ms, Ctrl+C to stop)", flush=True)
    live = "://" in a.out and not a.duration
    proc = None

    def stop(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)        # pkill / systemd stop: take ffmpeg down too
    try:
        while True:
            proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL)
            rc = proc.wait()
            if not live:
                sys.exit(rc)
            # an SRT listener exits when its caller disconnects: start listening again
            print(f"ffmpeg exited ({rc}), restarting in 1 s", flush=True)
            time.sleep(1)
    except KeyboardInterrupt:
        if proc and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(3)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    main()
