#!/usr/bin/env bash
# Dừng crawler continuous và vòng đồng bộ Drive một cách an toàn.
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

mkdir -p "$OUT"
touch "$OUT/.stop_bulk" "$OUT/.stop_drive_sync"
echo "Đã tạo cờ dừng: $OUT/.stop_bulk và $OUT/.stop_drive_sync"
echo "Crawler/sync sẽ dừng trong vài giây..."

for i in $(seq 1 20); do
  alive=0
  for f in "$OUT/.bulk_continuous.pid" "$OUT/.drive_sync_loop.pid"; do
    if [ -f "$f" ]; then
      pid="$(cat "$f" 2>/dev/null || true)"
      if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        alive=1
      fi
    fi
  done
  if [ "$alive" -eq 0 ]; then
    break
  fi
  sleep 1
done

for f in "$OUT/.bulk_continuous.pid" "$OUT/.drive_sync_loop.pid"; do
  if [ -f "$f" ]; then
    pid="$(cat "$f" 2>/dev/null || true)"
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      echo "Tiến trình $pid chưa thoát, gửi SIGTERM..."
      kill "$pid" 2>/dev/null || true
    fi
  fi
done
echo "Đã yêu cầu dừng. Kiểm tra: ./scripts/status_services.sh"
