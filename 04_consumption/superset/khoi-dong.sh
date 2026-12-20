#!/bin/bash
# Chuẩn bị Superset lần đầu (chạy lại nhiều lần vẫn an toàn) rồi bật web.
set -e

if [ -z "$SUPERSET_SECRET_KEY" ] || [ -z "$SUPERSET_ADMIN_PASSWORD" ]; then
  echo "THIẾU biến trong .env: SUPERSET_SECRET_KEY và SUPERSET_ADMIN_PASSWORD đều phải có giá trị." >&2
  exit 1
fi

superset db upgrade

# Tạo tài khoản admin lần đầu; đã có rồi thì bỏ qua
superset fab create-admin --username admin --firstname Admin --lastname Lakehouse \
  --email admin@example.com --password "$SUPERSET_ADMIN_PASSWORD" || true

superset init

# Khai sẵn kết nối tới Azure Synapse Serverless SQL (nếu .env đã điền đủ).
# Mật khẩu được mã hóa ký tự đặc biệt (ví dụ @) trước khi ghép vào địa chỉ kết nối.
if [ -n "$SYNAPSE_SQL_ENDPOINT" ] && [ -n "$SYNAPSE_SQL_USER" ] && [ -n "$SYNAPSE_SQL_PASSWORD" ]; then
  URI=$(python - <<'PY'
import os, urllib.parse as u
print("mssql+pymssql://%s:%s@%s:1433/%s" % (
    u.quote_plus(os.environ["SYNAPSE_SQL_USER"]),
    u.quote_plus(os.environ["SYNAPSE_SQL_PASSWORD"]),
    os.environ["SYNAPSE_SQL_ENDPOINT"],
    os.environ.get("SYNAPSE_SQL_DATABASE", "vn_news_lakehouse")))
PY
)
  superset set-database-uri -d "Synapse (vn_news_lakehouse)" -u "$URI" || true
else
  echo "Chưa có SYNAPSE_SQL_* trong .env, bỏ qua bước khai sẵn kết nối Synapse."
fi

# Bản 4.1.1 để lệnh chạy web ở /usr/bin/run-server.sh (bản 6.x thì ở /app/docker/entrypoints/)
if [ -x /usr/bin/run-server.sh ]; then
  exec /usr/bin/run-server.sh
else
  exec /app/docker/entrypoints/run-server.sh
fi
