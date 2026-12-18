"""BRONZE: đọc topic Kafka "tin-tho", ghi nguyên văn vào bảng Delta bronze.tin_tho.

Thường được pipeline.py gọi. Chạy riêng (chỉ khi đã tắt pipeline):
  spark-submit bronze_tu_kafka.py            # chạy mãi, mỗi 30 giây gom một đợt
  spark-submit bronze_tu_kafka.py --mot-lan  # đọc hết tin đang chờ rồi dừng
Mỗi đợt lấy tối đa --toi-da-moi-dot tin. Tin dư nằm chờ trong Kafka: đây là chỗ xử lý nghẽn.
"""
import time
from datetime import datetime

from pyspark.sql import SparkSession, functions as F

CHECKPOINT = "s3a://lakehouse/_checkpoints/bronze_tin_tho"   # nơi Spark nhớ đã đọc Kafka tới đâu


def tao_bang(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS bronze LOCATION 's3a://lakehouse/bronze'")
    spark.sql("""
      CREATE TABLE IF NOT EXISTS bronze.tin_tho (
        kafka_key STRING, gia_tri STRING, kafka_partition INT, kafka_offset BIGINT,
        thoi_diem_kafka TIMESTAMP, thoi_diem_nap TIMESTAMP, ngay_nap DATE)
      USING delta PARTITIONED BY (ngay_nap)""")


def bat_dau(spark, chu_ky="30 seconds", toi_da_moi_dot=200, mot_lan=False):
    """Bắt đầu luồng Kafka -> Bronze, trả về đối tượng luồng (StreamingQuery)."""
    doc = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", "kafka:9092")
           .option("subscribe", "tin-tho")
           .option("startingOffsets", "earliest")
           .option("maxOffsetsPerTrigger", toi_da_moi_dot)   # giới hạn mỗi đợt để không quá tải
           .option("failOnDataLoss", "false")
           .load())
    bronze = doc.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("gia_tri"),      # giữ nguyên JSON, kể cả HTML gốc
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("thoi_diem_kafka"),
        F.current_timestamp().alias("thoi_diem_nap"),
    ).withColumn("ngay_nap", F.to_date("thoi_diem_nap"))
    ghi = (bronze.writeStream.format("delta").queryName("bronze")
           .option("checkpointLocation", CHECKPOINT).outputMode("append"))
    ghi = ghi.trigger(availableNow=True) if mot_lan else ghi.trigger(processingTime=chu_ky)
    return ghi.toTable("bronze.tin_tho")


def mo_ta_tien_do(tp):
    """Một dòng tóm tắt một đợt: số tin nhận, tốc độ, số tin còn tồn trong Kafka."""
    nguon = tp["sources"][0]
    ton = (nguon.get("metrics") or {}).get("avgOffsetsBehindLatest", "?")
    return (f"[{datetime.now():%H:%M:%S}] Bronze đợt {tp['batchId']}: nhận {tp['numInputRows']} tin, "
            f"xử lý {tp.get('processedRowsPerSecond', 0):.1f} tin/giây, tồn trung bình mỗi phân vùng {ton}")


if __name__ == "__main__":
    import argparse
    p = argparse.ArgumentParser()
    p.add_argument("--mot-lan", action="store_true")
    p.add_argument("--toi-da-moi-dot", type=int, default=200)
    p.add_argument("--chu-ky", default="30 seconds")
    a = p.parse_args()
    spark = SparkSession.builder.appName("bronze-tu-kafka").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    tao_bang(spark)
    q = bat_dau(spark, a.chu_ky, a.toi_da_moi_dot, a.mot_lan)
    da_in = -1
    while q.isActive:
        tp = q.lastProgress
        if tp and tp["batchId"] != da_in:
            da_in = tp["batchId"]
            print(mo_ta_tien_do(tp), flush=True)
        time.sleep(2)
    q.awaitTermination()
