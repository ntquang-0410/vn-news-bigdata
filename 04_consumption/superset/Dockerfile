# Lớp 5 - Apache Superset 4.1.1 (bản chốt trong AGENTS.md) + driver nối Azure Synapse (pymssql)
FROM apache/superset:4.1.1

USER root

# Cài pymssql vào đúng Python đang chạy Superset (bản 4.1.1: /usr/local/bin/python, dùng pip)
RUN python -m pip install --no-cache-dir pymssql && python -c "import pymssql; print('pymssql', pymssql.__version__)"

COPY superset_config.py /app/pythonpath/superset_config.py
COPY tao_dashboard.py /app/tao_dashboard.py
COPY khoi-dong.sh /app/khoi-dong.sh
# Bỏ ký tự CR nếu file bị đổi sang kiểu xuống dòng Windows khi tải về bằng git trên Windows
RUN sed -i 's/\r$//' /app/khoi-dong.sh && chmod +x /app/khoi-dong.sh

USER superset
CMD ["/app/khoi-dong.sh"]
