#!/bin/bash
# Chuẩn bị Superset lần đầu (chạy lại nhiều lần vẫn an toàn) rồi bật web
set -e
superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname Lakehouse \
  --email admin@example.com --password "$SUPERSET_ADMIN_PASSWORD" || true
superset init
# Khai sẵn kết nối tới Lakehouse qua Trino (catalog delta)
superset set-database-uri -d "Lakehouse (Trino)" -u "trino://superset@trino:8080/delta" || true
exec /app/docker/entrypoints/run-server.sh
