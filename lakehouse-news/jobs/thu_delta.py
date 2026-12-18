"""Bài thử: Spark ghi bảng Delta lên RustFS, khai bảng vào Hive Metastore,
rồi thử MERGE, UPDATE, DELETE, xem lịch sử và time travel."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("thu-delta").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

def buoc(t): print(f"\n===== {t}")

buoc("1. Tạo database trên RustFS")
spark.sql("CREATE DATABASE IF NOT EXISTS thu LOCATION 's3a://lakehouse/thu'")
spark.sql("DROP TABLE IF EXISTS thu.bai_bao")

buoc("2. Ghi bảng Delta từ bài mẫu của Quang")
bai = spark.read.json("file:///opt/lakehouse/data/mau/bai_mau.jsonl")
bai.write.format("delta").saveAsTable("thu.bai_bao")
spark.sql("SELECT nguon, chuyen_muc, tieu_de, length(noi_dung) AS so_ky_tu FROM thu.bai_bao").show(truncate=False)

buoc("3. MERGE: 1 bài trùng địa chỉ + 2 bài mới (trong đợt có 1 bài lặp)")
cot = ["url", "nguon", "chuyen_muc", "tieu_de", "mo_ta", "noi_dung", "ngay_dang", "thoi_diem_thu_thap"]
moi = spark.createDataFrame([
    (bai.first()["url"], "vnexpress", "Giáo dục", "Bài trùng", "", "", "2026-12-14T07:00:00+07:00", "2026-12-14T09:00:00+00:00"),
    ("https://vd.vn/a", "tuoitre", "Thể thao", "Việt Nam thắng 2-0", "", "nội dung a", "2026-12-14T08:00:00+07:00", "2026-12-14T09:00:00+00:00"),
    ("https://vd.vn/a", "tuoitre", "Thể thao", "Việt Nam thắng 2-0", "", "nội dung a", "2026-12-14T08:00:00+07:00", "2026-12-14T09:00:00+00:00"),
    ("https://vd.vn/b", "dantri", "Kinh doanh", "Giá vàng tăng", "", "nội dung b", "2026-12-14T08:30:00+07:00", "2026-12-14T09:00:00+00:00"),
], cot).select(*bai.columns).dropDuplicates(["url"])
moi.createOrReplaceTempView("moi")
spark.sql("""MERGE INTO thu.bai_bao t USING moi s ON t.url = s.url
             WHEN NOT MATCHED THEN INSERT *""")
print("Số bài sau MERGE (mong đợi 3):", spark.table("thu.bai_bao").count())

buoc("4. UPDATE và DELETE")
spark.sql("UPDATE thu.bai_bao SET chuyen_muc = 'Kinh tế' WHERE url = 'https://vd.vn/b'")
spark.sql("DELETE FROM thu.bai_bao WHERE url = 'https://vd.vn/a'")
spark.sql("SELECT url, chuyen_muc FROM thu.bai_bao ORDER BY url").show(truncate=False)

buoc("5. Lịch sử thay đổi (_delta_log)")
spark.sql("DESCRIBE HISTORY thu.bai_bao").select("version", "operation").show()

buoc("6. Time travel: xem lại bản số 1 (trước UPDATE và DELETE)")
spark.sql("SELECT url, chuyen_muc FROM thu.bai_bao VERSION AS OF 1 ORDER BY url").show(truncate=False)

buoc("7. Schema enforcement: ghi thêm cột lạ phải bị từ chối")
try:
    spark.createDataFrame([("x", 1)], ["url", "cot_la"]).write.format("delta").mode("append").saveAsTable("thu.bai_bao")
    print("KHÔNG bị chặn (sai)")
except Exception as e:
    print("Bị chặn đúng:", type(e).__name__)

buoc("8. Vị trí bảng trong Metastore")
spark.sql("DESCRIBE DETAIL thu.bai_bao").select("format", "location", "numFiles").show(truncate=False)
spark.stop()
