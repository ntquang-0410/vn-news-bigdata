#!/usr/bin/env bash
# Khởi tạo Apache Superset idempotent và chạy server tại cổng 8088.
set -euo pipefail

export FLASK_APP="${FLASK_APP:-superset}"
export SUPERSET_CONFIG_PATH="${SUPERSET_CONFIG_PATH:-/app/superset_config.py}"
export SUPERSET_DATA_DIR="${SUPERSET_DATA_DIR:-/app/superset_home}"

ADMIN_USER="${SUPERSET_ADMIN_USER:-admin}"
ADMIN_PASSWORD="${SUPERSET_ADMIN_PASSWORD:-admin}"
ADMIN_EMAIL="${SUPERSET_ADMIN_EMAIL:-admin@example.com}"

mkdir -p "${SUPERSET_DATA_DIR}"

# Nếu .env chưa điền secret, sinh khóa tạm cho container hiện tại để demo vẫn chạy.
if [ -z "${SUPERSET_SECRET_KEY:-}" ]; then
  export SUPERSET_SECRET_KEY="$(python -c 'import secrets; print(secrets.token_hex(32))')"
  echo "[superset] SUPERSET_SECRET_KEY chưa đặt -> dùng khóa tạm cho phiên container này."
fi

echo "[superset] 1/4 Nâng cấp metadata database..."
superset db upgrade

echo "[superset] 2/4 Đảm bảo tài khoản admin '${ADMIN_USER}'..."
if superset fab list-users 2>/dev/null | grep -Fq "${ADMIN_USER}"; then
  echo "[superset] Tài khoản '${ADMIN_USER}' đã tồn tại, bỏ qua tạo mới."
else
  superset fab create-admin \
    --username "${ADMIN_USER}" \
    --firstname "Superset" \
    --lastname "Admin" \
    --email "${ADMIN_EMAIL}" \
    --password "${ADMIN_PASSWORD}" || true
fi

echo "[superset] 3/4 Khởi tạo roles/permissions mặc định..."
superset init

echo "[superset] 4/4 Khởi động Superset tại http://0.0.0.0:8088 ..."
exec superset run -h 0.0.0.0 -p 8088 --with-threads
