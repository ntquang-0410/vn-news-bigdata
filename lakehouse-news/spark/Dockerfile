# Spark 4.2.1 (Scala 2.13, Java 21, Python 3.10) + Delta Lake 4.4.1
FROM apache/spark:4.2.1-python3

USER root
# 1. Delta Lake, đọc ghi S3 (RustFS), đọc Kafka
ENV GOI_THU_VIEN=io.delta:delta-spark_4.2_2.13:4.4.1,org.apache.hadoop:hadoop-aws:3.5.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1
COPY them-thu-vien.sh /tmp/them-thu-vien.sh
RUN bash /tmp/them-thu-vien.sh && rm /tmp/them-thu-vien.sh

# 2. Bộ kết nối Hive Metastore 4.0.1. Bộ có sẵn trong Spark là Hive 2.3,
#    gọi lệnh get_table mà Metastore 4 đã bỏ, nên phải tải bộ mới.
COPY tai-hive4-client.py /tmp/tai-hive4-client.py
RUN /opt/spark/bin/spark-submit --driver-java-options "-Duser.home=/tmp/h" /tmp/tai-hive4-client.py \
 && mkdir -p /opt/hive4-client && cp /tmp/h/.ivy2.5.2/jars/*.jar /opt/hive4-client/ \
 && echo "Hive 4 client: $(ls /opt/hive4-client | wc -l) thư viện" \
 && rm -rf /tmp/h /tmp/tai-hive4-client.py

# 3. Thư viện Python: tách từ tiếng Việt
RUN pip3 install --no-cache-dir underthesea==9.5.0

# Thư mục nhà cho người dùng spark (Python và các thư viện cần chỗ ghi cache)
RUN mkdir -p /home/spark && chown spark:spark /home/spark
ENV HOME=/home/spark PATH="/opt/spark/bin:${PATH}"
USER spark
