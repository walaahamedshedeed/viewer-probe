#!/bin/bash
# Install the probe as a boot-time service (runs with nobody logged in).
set -euo pipefail
command -v ffmpeg >/dev/null || { echo "install ffmpeg first (apt install ffmpeg)"; exit 1; }
command -v srt-live-transmit >/dev/null || echo "note: install srt-tools for SRT link statistics (apt install srt-tools)"
id probe >/dev/null 2>&1 || useradd --system --home /opt/viewer-probe --shell /usr/sbin/nologin probe
mkdir -p /opt/viewer-probe
cp -r "$(dirname "$0")/.."/{probe.py,static,tools} /opt/viewer-probe/
[ -f /opt/viewer-probe/config.json ] || cp "$(dirname "$0")/../config.example.json" /opt/viewer-probe/config.json
chown -R probe:probe /opt/viewer-probe
cp "$(dirname "$0")/viewer-probe.service" /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now viewer-probe
echo "Edit /opt/viewer-probe/config.json, then: systemctl restart viewer-probe"
echo "Logs: journalctl -u viewer-probe -f    Dashboard: http://$(hostname -I | awk '{print $1}'):8090/"
