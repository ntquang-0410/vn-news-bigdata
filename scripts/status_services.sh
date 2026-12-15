#!/usr/bin/env bash
# Xem trạng thái crawler continuous + Drive sync loop.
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

echo "Data root : $DATA_ROOT"
echo "Output    : $OUT"
echo "Staging   : $STAGING"
echo

for name in bulk_continuous drive_sync_loop; do
  pidfile="$OUT/.$name.pid"
  if [ -f "$pidfile" ]; then
    pid="$(cat "$pidfile" 2>/dev/null || true)"
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      echo "[RUNNING] $name PID=$pid"
    else
      echo "[STOPPED] $name (pidfile cũ PID=$pid)"
    fi
  else
    echo "[STOPPED] $name (chưa có pidfile)"
  fi
done

echo
echo "Stop flags:"
for f in "$OUT/.stop_bulk" "$OUT/.stop_drive_sync"; do
  [ -e "$f" ] && echo "  - $f (đang tồn tại)" || echo "  - $f (không có)"
done

echo
if [ -f "$OUT/bulk_continuous_state.json" ]; then
  echo "State:"
  python3 - "$OUT/bulk_continuous_state.json" <<'PY'
import json,sys
d=json.load(open(sys.argv[1]))
print({k:d.get(k) for k in ('cycle','categories_total','completed_categories','failed_categories','updated_at','stopped_at')})
print('last_category:', (d.get('last_category') or {}).get('url'))
PY
fi
echo
echo "Sizes:"
du -sh "$OUT" "$STAGING" 2>/dev/null || true
echo
echo "Bulk log tail:"
tail -5 "$OUT/logs/bulk_continuous.log" 2>/dev/null || true
echo
echo "Drive sync log tail:"
tail -5 "$OUT/logs/drive_sync.log" 2>/dev/null || true
