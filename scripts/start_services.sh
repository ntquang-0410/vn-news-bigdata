#!/usr/bin/env bash
# Khởi động crawler hàng loạt liên tục + vòng đồng bộ Drive định kỳ.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
if [ -f "$ROOT/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  . "$ROOT/.env"
  set +a
fi
DATA_ROOT="${LAKEHOUSE_DATA_DIR:-$ROOT/data}"
OUT="${CRAWL_OUTPUT_DIR:-$DATA_ROOT/output}"
STAGING="${DRIVE_STAGING_DIR:-$ROOT/.drive_staging}"
INTERVAL="${DRIVE_SYNC_INTERVAL:-120}"
CYCLE_SLEEP="${CYCLE_SLEEP:-1800}"
MAX_PAGES="${MAX_PAGES:-20}"
DELAY="${DELAY:-1.0}"
WORKERS="${CRAWL_WORKERS:-${WORKERS:-4}}"
RPS="${CRAWL_RPS:-${RPS:-1.0}}"
RCLONE_REMOTE="${DRIVE_RCLONE_REMOTE:-gdrive}"
REMOTE_PATH="${DRIVE_REMOTE_PATH:-VietnamNewsLakehouse/output}"

mkdir -p "$OUT/logs" "$STAGING"
# Xoá cờ dừng cũ để service có thể chạy
rm -f "$OUT/.stop_bulk" "$OUT/.stop_drive_sync"

cd "$ROOT"

if [ -f "$OUT/.bulk_continuous.pid" ] && kill -0 "$(cat "$OUT/.bulk_continuous.pid")" 2>/dev/null; then
  echo "Crawler continuous đã chạy (PID $(cat "$OUT/.bulk_continuous.pid"))"
else
  setsid nohup python3 scripts/run_bulk_continuous.py \
    --out "$OUT" --staging "$STAGING" \
    --delay "$DELAY" --workers "$WORKERS" --rps "$RPS" \
    --cycle-sleep "$CYCLE_SLEEP" --max-pages "$MAX_PAGES" \
    --download-images \
    --rclone-remote "$RCLONE_REMOTE" --remote-path "$REMOTE_PATH" \
    >> "$OUT/logs/nohup_bulk.log" 2>&1 < /dev/null &
  echo $! > "$OUT/.bulk_continuous.pid"
  echo "Đã khởi động crawler continuous PID $(cat "$OUT/.bulk_continuous.pid")"
fi

if [ -f "$OUT/.drive_sync_loop.pid" ] && kill -0 "$(cat "$OUT/.drive_sync_loop.pid")" 2>/dev/null; then
  echo "Drive sync loop đã chạy (PID $(cat "$OUT/.drive_sync_loop.pid"))"
else
  setsid nohup python3 scripts/run_drive_sync_loop.py \
    --interval "$INTERVAL" --out "$OUT" --staging "$STAGING" \
    --rclone-remote "$RCLONE_REMOTE" --remote-path "$REMOTE_PATH" --checksums \
    >> "$OUT/logs/nohup_drive_sync.log" 2>&1 < /dev/null &
  echo $! > "$OUT/.drive_sync_loop.pid"
  echo "Đã khởi động Drive sync loop PID $(cat "$OUT/.drive_sync_loop.pid")"
fi
