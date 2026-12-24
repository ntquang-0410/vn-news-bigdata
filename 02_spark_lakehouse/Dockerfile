# Spark 4.2.1 (Scala 2.13, Java 21) + Python 3.10 cho Lớp 2/3
# Delta Lake 4.4.1, Kafka connector và Azure ADLS connector được nạp qua
# spark-submit --packages theo AGENTS.md (không bake cứng trong image).
# LanceDB + pyarrow + tantivy (Full-Text Chunking/Hybrid Search trên az://) được
# cài từ requirements.txt cùng underthesea/qdrant-client/sentence-transformers.
FROM apache/spark:4.2.1-python3

USER root

ENV HOME=/home/spark \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=Asia/Ho_Chi_Minh

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tzdata libgomp1 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /home/spark/.ivy2 /opt/spark/work-dir \
    && chown -R spark:spark /home/spark /opt/spark/work-dir

# Giữ cache Ivy trong HOME của user spark (tránh lỗi /nonexistent/.ivy2)
RUN mkdir -p /opt/spark/conf \
    && printf 'spark.jars.ivy /home/spark/.ivy2\nspark.sql.session.timeZone Asia/Ho_Chi_Minh\n' > /opt/spark/conf/spark-defaults.conf \
    && chown -R spark:spark /opt/spark/conf

COPY requirements.txt /tmp/requirements.txt
# Cài torch bản CPU trước để tránh kéo theo CUDA wheels nặng hàng GB trong image laptop
RUN pip3 install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch \
    && pip3 install --no-cache-dir -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

ENV PATH="/opt/spark/bin:${PATH}" \
    PYTHONPATH="/opt/spark/work-dir:/opt/spark/python:/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.9-src.zip"

USER spark
WORKDIR /opt/spark/work-dir
