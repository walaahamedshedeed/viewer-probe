# Viewer Probe: Python standard library + ffmpeg (with SRT) + srt-tools (SRT link statistics)
FROM python:3.12-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends ffmpeg srt-tools \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY probe.py ./
COPY static ./static
COPY tools ./tools
COPY config.example.json ./

# settings come from a mounted /app/config.json; data (db, CSVs, thumbnails) lives in /app/data
VOLUME ["/app/data"]
EXPOSE 8090
CMD ["python3", "probe.py", "-c", "/app/config.json"]
