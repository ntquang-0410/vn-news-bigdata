#!/usr/bin/env bash
# Cài đặt môi trường local cho thành viên mới (venv + dependencies + .env + test).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [ ! -d ".venv" ]; then
  echo "[1/4] Tạo virtualenv .venv ..."
  "$PYTHON_BIN" -m venv .venv
else
  echo "[1/4] Đã có .venv"
fi

# shellcheck disable=SC1091
. .venv/bin/activate

echo "[2/4] Cài dependencies ..."
python -m pip install --quiet --upgrade pip
python -m pip install --quiet -r requirements.txt

if [ ! -f ".env" ]; then
  echo "[3/4] Tạo .env từ .env.example (hãy chỉnh đường dẫn/Drive nếu cần)"
  cp .env.example .env
else
  echo "[3/4] Đã có .env"
fi

echo "[4/4] Chạy unit tests ..."
python -m unittest discover -s tests >/dev/null
echo "Tests OK."

cat <<'EOF'

Sẵn sàng chạy crawler:
  source .venv/bin/activate
  python scripts/check_readiness.py
  python run.py "https://vnexpress.net/<bai-bao>-<id>.html" --download-images
  python crawl_categories.py tree
  python scripts/run_bulk_continuous.py --once --max-pages 2 --limit-articles 20

Đồng bộ Google Drive (tuỳ chọn):
  rclone config                 # tạo remote tên "gdrive" cho tài khoản của bạn
  python scripts/sync_to_drive.py --checksums

Xem chi tiết: README.md, scripts/README.md, crawler/README.md
EOF
