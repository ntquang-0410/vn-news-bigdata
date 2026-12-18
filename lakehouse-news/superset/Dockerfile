# Superset 6.1.0 + driver để nối Trino
FROM apache/superset:6.1.0
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache trino==0.340.0   # 0.341 đòi Python 3.11, Superset 6.1 dùng 3.10
COPY khoi-dong.sh /app/khoi-dong.sh
RUN chmod +x /app/khoi-dong.sh
USER superset
CMD ["/app/khoi-dong.sh"]
