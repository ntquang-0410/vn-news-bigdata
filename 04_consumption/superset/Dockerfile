# Apache Superset 4.1.1 + driver SQL Server (pymssql) cho Azure Synapse Serverless SQL
FROM apache/superset:4.1.1

USER root

RUN pip install --no-cache-dir \
        "pymssql>=2.3.0" \
        "sqlalchemy>=1.4,<2.0"

COPY superset_config.py /app/superset_config.py
COPY init_superset.sh /app/init_superset.sh
RUN chmod +x /app/init_superset.sh

ENV SUPERSET_CONFIG_PATH=/app/superset_config.py \
    SUPERSET_DATA_DIR=/app/superset_home \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Ho_Chi_Minh

USER superset
WORKDIR /app

ENTRYPOINT ["/bin/bash", "/app/init_superset.sh"]
