#!/usr/bin/env bash
# Cache hit vs cache miss (recompute from raw events) latency comparison.
# Uses wrk (sudo apt-get install -y wrk) against a running service.
# Usage: ./scripts/cache-bench.sh [http://hl-ses.local]
#
# The Redis key TTL is 30s (CACHE_TTL_MS=30000), so each run is kept short
# (10s by default) and cache is primed right before each measurement.
set -euo pipefail

HOST=${1:-http://hl-ses.local}
DEVICE=${DEVICE:-sensor-00}
DURATION=${DURATION:-10s}
CONNS=${CONNS:-8}
THREADS=${THREADS:-2}

if ! command -v wrk >/dev/null 2>&1; then
  echo "wrk не установлен: sudo apt-get install -y wrk"
  exit 1
fi

prime() {
  local i v
  for i in $(seq 1 60); do
    v=$((100 + RANDOM % 3))
    curl -s -o /dev/null -X POST "$HOST/api/v1/events" \
      -H 'Content-Type: application/json' \
      -d "{\"device_id\":\"$DEVICE\",\"value\":$v.0}" || true
  done
}

echo "== Prime cache: 60 events for $DEVICE =="
prime

echo "== CACHE HIT: GET /api/v1/predict?device_id=$DEVICE =="
wrk -t"$THREADS" -c"$CONNS" -d"$DURATION" --latency \
  "$HOST/api/v1/predict?device_id=$DEVICE" | tee /tmp/hl-cache-hit.txt

echo "== Prime cache again (events list TTL 30s) =="
prime

echo "== CACHE MISS / RECOMPUTE: GET /api/v1/predict?device_id=$DEVICE&nocache=1 =="
wrk -t"$THREADS" -c"$CONNS" -d"$DURATION" --latency \
  "$HOST/api/v1/predict?device_id=$DEVICE&nocache=1" | tee /tmp/hl-cache-miss.txt

echo
echo "Сводка (Latency Avg и p50/p95) сохранена в /tmp/hl-cache-hit.txt и /tmp/hl-cache-miss.txt"
