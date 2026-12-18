"""PIPELINE TỰ CHẠY: một chương trình Spark chạy mãi, gồm hai luồng song song.

  Luồng 1  Kafka  -> Bronze             mỗi 30 giây (tối đa N tin mỗi đợt, tin dư chờ trong Kafka)
  Luồng 2  Bronze -> Silver -> Gold     mỗi 2 phút, chỉ chạy khi Bronze có tin mới

Vì sao gộp vào một chương trình:
  - Khởi động Spark một lần (mỗi lần khởi động mất gần 1 phút), tiết kiệm RAM.
  - Mỗi bảng chỉ có một nơi ghi. Delta trên kho kiểu S3 (RustFS) chỉ an toàn khi
    các lần ghi cùng một bảng đến từ cùng một chương trình Spark.
  - Hai luồng nhớ tiến độ bằng checkpoint: tắt bật lại thì chạy tiếp, không mất, không lặp.

Chạy bởi dịch vụ "pipeline" trong docker-compose.yml. Khi pipeline đang chạy, KHÔNG chạy
bronze_tu_kafka.py, silver.py, gold.py bằng tay (sẽ thành hai nơi ghi cùng một bảng).
"""
import argparse
import time
from datetime import datetime

from pyspark.sql import SparkSession

import bronze_tu_kafka as bronze
import gold
import silver

p = argparse.ArgumentParser()
p.add_argument("--chu-ky-bronze", default="30 seconds")
p.add_argument("--chu-ky-silver", default="2 minutes")
p.add_argument("--toi-da-moi-dot", type=int, default=200, help="số tin Kafka tối đa mỗi đợt Bronze")
p.add_argument("--don-dep-sau", type=int, default=30, help="cứ bao nhiêu đợt Silver (có bài mới) thì gom file nhỏ một lần")
a = p.parse_args()

spark = SparkSession.builder.appName("pipeline").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
for m in (bronze, silver):
    m.tao_bang(spark)


def log(s):
    print(f"[{datetime.now():%H:%M:%S}] {s}", flush=True)


def dot_silver_gold(df, batch_id):
    t = time.time()
    so_tin_tot = silver.xu_ly_dot(df, batch_id)
    if so_tin_tot:
        gold.tinh_gold(spark)
        log(f"Gold đã cập nhật ({time.time() - t:.0f} giây cho cả Silver và Gold)")
    if batch_id and batch_id % a.don_dep_sau == 0:
        # Mỗi đợt 30 giây tạo vài file nhỏ; gom lại cho Trino đọc nhanh hơn
        spark.sql("OPTIMIZE bronze.tin_tho")
        spark.sql("OPTIMIZE silver.bai_viet")
        log("Đã gom file nhỏ của Bronze và Silver (OPTIMIZE)")


q_bronze = bronze.bat_dau(spark, a.chu_ky_bronze, a.toi_da_moi_dot)
q_silver = silver.bat_dau(spark, dot_silver_gold, a.chu_ky_silver)
log(f"Pipeline đã chạy: Bronze mỗi {a.chu_ky_bronze} (tối đa {a.toi_da_moi_dot} tin), "
    f"Silver và Gold mỗi {a.chu_ky_silver}")

da_in = -1
while q_bronze.isActive and q_silver.isActive:
    tp = q_bronze.lastProgress
    if tp and tp["batchId"] != da_in:
        da_in = tp["batchId"]
        if tp["numInputRows"]:            # chỉ in khi có tin, cho nhật ký gọn
            print(bronze.mo_ta_tien_do(tp), flush=True)
    time.sleep(2)

# Một luồng dừng vì lỗi: báo lỗi rồi thoát, Docker sẽ tự khởi động lại (restart: unless-stopped)
spark.streams.awaitAnyTermination()
