#!/bin/bash
# Local OTT test: the bars/sync generator packaged as live HLS and DASH, served on http://127.0.0.1:8088
#   HLS:  http://127.0.0.1:8088/hls/index.m3u8
#   DASH: http://127.0.0.1:8088/dash/manifest.mpd
# Stop everything with:  tools/local_ott.sh stop
set -u
DIR=/tmp/ott
PORT_UDP=5200
PORT_HTTP=8088
SIZE="${SIZE:-640x360}"      # keep it light: a laptop also has to decode every stream
VBITRATE="${VBITRATE:-1M}"
HERE="$(cd "$(dirname "$0")" && pwd)"

if [ "${1:-}" = "stop" ]; then
    pkill -f "bars_sync_gen.py --out udp://127.0.0.1:$PORT_UDP"
    pkill -f "udp://127.0.0.1:$PORT_UDP?fifo_size"
    pkill -f "http.server $PORT_HTTP"
    echo "local OTT test stopped"
    exit 0
fi

mkdir -p "$DIR/hls" "$DIR/dash"
rm -f "$DIR"/hls/* "$DIR"/dash/*

# 1. test signal (bars, tone, flash/beep, clock strip) as UDP
python3 "$HERE/bars_sync_gen.py" --out "udp://127.0.0.1:$PORT_UDP?pkt_size=1316" \
    --size "$SIZE" --vbitrate "$VBITRATE" > /tmp/ott_gen.log 2>&1 &

# 2. packager: the same stream as 2-second HLS segments and 2-second DASH segments
ffmpeg -nostdin -hide_banner -loglevel error \
    -i "udp://127.0.0.1:$PORT_UDP?fifo_size=1000000&overrun_nonfatal=1" \
    -map 0:v -map 0:a -c copy -f hls -hls_time 2 -hls_list_size 6 \
        -hls_flags delete_segments+program_date_time "$DIR/hls/index.m3u8" \
    -map 0:v -map 0:a -c copy -tag:v avc1 -tag:a mp4a -f dash -seg_duration 2 -window_size 6 \
        -use_timeline 1 -use_template 1 "$DIR/dash/manifest.mpd" > /tmp/ott_pack.log 2>&1 &

# 3. web server, like a tiny CDN origin
(cd "$DIR" && python3 -m http.server "$PORT_HTTP" > /tmp/ott_http.log 2>&1 &)

echo "local OTT test running:"
echo "  HLS:  http://127.0.0.1:$PORT_HTTP/hls/index.m3u8"
echo "  DASH: http://127.0.0.1:$PORT_HTTP/dash/manifest.mpd"
echo "stop with: $0 stop"
