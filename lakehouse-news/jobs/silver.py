"""SILVER: lấy các tin MỚI trong bronze.tin_tho, bóc JSON, làm sạch, tách từ tiếng Việt,
bỏ bài trùng rồi MERGE vào silver.bai_viet. Tin hỏng vào silver.bai_loi.
Làm sạch gồm: bỏ chú thích ảnh và dòng tên tác giả trong nội dung; cột the_sach là từ khóa do báo
gắn, đã viết thường, gộp cách viết và bỏ thẻ rác ("tin nóng", "news"...).

Mỗi lần chạy chỉ xử lý phần Bronze chưa xử lý (nhớ bằng checkpoint), không làm lại cả bảng.
Thường được pipeline.py gọi. Chạy riêng (chỉ khi đã tắt pipeline): spark-submit silver.py
"""
import html
import re
import unicodedata
from pyspark.sql import SparkSession, functions as F, types as T, Window

# Đổi cách làm sạch thì đọc lại Bronze từ đầu bằng checkpoint mới (xem README, mục "Dựng lại Silver")
#   v2: thêm cột the_sach, bỏ chú thích ảnh   v3: thêm thẻ rác "báo tuổi trẻ"
#   v4: thêm thẻ rác "báo dân trí", "bạn đọc dân trí", "báo điện tử tuổi trẻ"
CHECKPOINT = "s3a://lakehouse/_checkpoints/silver_bai_viet_v4"

COT_BAI_VIET = """url STRING, nguon STRING, chuyen_muc_bao STRING, tieu_de STRING, mo_ta STRING, noi_dung STRING,
    tac_gia STRING, tu_khoa ARRAY<STRING>, ngay_dang TIMESTAMP, ngay_sua TIMESTAMP,
    thoi_diem_thu_thap TIMESTAMP, so_tu INT, tu_tach ARRAY<STRING>, the_sach ARRAY<STRING>,
    cap_nhat_luc TIMESTAMP"""
COT_BAI_LOI = "kafka_key STRING, nguon STRING, ly_do STRING, kafka_offset BIGINT, thoi_diem_nap TIMESTAMP"


def tao_bang(spark):
    spark.sql("CREATE DATABASE IF NOT EXISTS silver LOCATION 's3a://lakehouse/silver'")
    if spark.catalog.tableExists("silver.bai_viet") and "the_sach" not in spark.table("silver.bai_viet").columns:
        # Bảng kiểu cũ: cất một bản sao (bai_viet_cu, bai_loi_cu) rồi làm rỗng để dựng lại từ Bronze
        for ten, cot in (("bai_viet", COT_BAI_VIET), ("bai_loi", COT_BAI_LOI)):
            spark.sql(f"CREATE TABLE IF NOT EXISTS silver.{ten}_cu USING delta AS SELECT * FROM silver.{ten}")
            spark.sql(f"CREATE OR REPLACE TABLE silver.{ten} ({cot}) USING delta")
        print("Silver: đã cất bảng cũ vào silver.bai_viet_cu, silver.bai_loi_cu; sẽ dựng lại từ Bronze", flush=True)
    spark.sql(f"CREATE TABLE IF NOT EXISTS silver.bai_viet ({COT_BAI_VIET}) USING delta")
    spark.sql(f"CREATE TABLE IF NOT EXISTS silver.bai_loi ({COT_BAI_LOI}) USING delta")


KHUON = T.StructType([T.StructField(c, T.StringType()) for c in
    ["url", "nguon", "chuyen_muc_bao", "tieu_de", "mo_ta", "noi_dung", "tac_gia",
     "ngay_dang", "ngay_sua", "thoi_diem_thu_thap", "html_tho"]] +
    [T.StructField("tu_khoa", T.ArrayType(T.StringType()))])


@F.udf(T.StringType())
def chuan_nfc(s):
    return unicodedata.normalize("NFC", s) if s else s


@F.udf(T.ArrayType(T.StringType()))
def tach_tu(s):
    """Tách từ tiếng Việt: 'giáo dục' thành một từ 'giáo_dục'. Bỏ dấu câu và số."""
    if not s:
        return []
    from underthesea import word_tokenize
    return [w.lower().replace(" ", "_") for w in word_tokenize(s) if any(c.isalpha() for c in w)]


# Đoạn ngắn kết thúc bằng ghi công ảnh: "... (Ảnh: Minh Chiến).", "... - Ảnh: AFP", "Đồ họa: Đức Hùng"
CHU_THICH = re.compile(r"(?:^|[\s(\-–|])(?:Ảnh|Đồ họa|Nguồn ảnh)(?:\s*,\s*(?:video|clip))?\s*:\s*[^:!?\n]{1,80}$")


def la_dong_tac_gia(p):
    """Dòng cuối bài chỉ có tên người viết: "Hải My", "Quang Dũng tổng hợp", "Hoàng Lan (Theo SCMP)"."""
    if len(p) > 80:
        return False
    ten = re.sub(r"\s*\((?:Theo|theo|Nguồn)[^)]*\)\s*$", "", p).strip()
    if not ten:
        return True
    tu = re.sub(r"\s+tổng hợp$", "", ten).split()
    return 2 <= len(tu) <= 5 and all(w[0].isupper() and w.rstrip(",").isalpha() for w in tu)


@F.udf(T.StringType())
def lam_sach_noi_dung(noi_dung, tac_gia):
    if not noi_dung:
        return noi_dung
    doan = [p.strip() for p in noi_dung.split("\n\n")]
    doan = [p for p in doan if p and not (len(p) <= 300 and CHU_THICH.search(p))]
    while doan and (doan[-1] == tac_gia or la_dong_tac_gia(doan[-1])):
        doan.pop()
    return "\n\n".join(doan)


# Thẻ không nói lên chuyện gì đang xảy ra: nhãn loại tin, tên chuyên trang, tên báo
THE_RAC = {"tin nóng", "tin", "news", "tin mới", "tin tức", "tin nhanh", "design", "infographic", "infographics",
           "video", "ảnh", "photo", "media", "emagazine", "longform", "vnexpress", "dân trí", "tuổi trẻ",
           "tuổi trẻ online", "hồ sơ phá án", "luật sư tư vấn", "quỹ hy vọng", "mặt trời hy vọng",
           "ánh sáng học đường", "liên quan đến việt nam", "đọc báo", "báo điện tử dantri", "thời sự", "báo tuổi trẻ",
           "báo dân trí", "bạn đọc dân trí", "báo điện tử tuổi trẻ"}
# Nhiều cách viết của cùng một thứ
GOP_THE = {"tp.hcm": "tp hcm", "tphcm": "tp hcm", "tp. hcm": "tp hcm", "thành phố hồ chí minh": "tp hcm",
           "hoa kỳ": "mỹ", "trí tuệ nhân tạo": "ai", "giá vàng hôm nay": "giá vàng", "covid": "covid-19",
           "covid 19": "covid-19", "đầu tư chứng khoán": "chứng khoán", "mua bán chứng khoán": "chứng khoán"}
# Thẻ meta keywords trong HTML (Spark trích ở phía Java, không gửi cả trang sang Python cho đỡ tốn RAM)
META_TU_KHOA = [r'<meta[^>]+name="keywords"[^>]*content="([^"]*)"',
                r'<meta[^>]+content="([^"]*)"[^>]*name="keywords"']


@F.udf(T.ArrayType(T.StringType()))
def loc_the(tu_khoa, meta):
    ds = tu_khoa or (meta.split(",") if meta else [])     # meta: cho bài cũ của Dân Trí
    kq = []
    for t in ds or []:
        t = " ".join(unicodedata.normalize("NFC", html.unescape(t or "")).lower().split())
        t = GOP_THE.get(t, t)
        if t and t not in THE_RAC and t not in kq and any(c.isalpha() for c in t):
            kq.append(t)
    return kq


def xu_ly_dot(df, batch_id):
    """Xử lý một đợt tin mới của Bronze. Trả về số tin tốt trong đợt."""
    spark = df.sparkSession
    bai = df.select("kafka_key", "kafka_offset", "thoi_diem_nap",
                    F.from_json("gia_tri", KHUON).alias("b")).select("kafka_key", "kafka_offset", "thoi_diem_nap", "b.*")
    bai = (bai.withColumn("tieu_de", F.trim(chuan_nfc("tieu_de")))
              .withColumn("mo_ta", F.trim(chuan_nfc("mo_ta")))
              .withColumn("noi_dung", F.trim(chuan_nfc("noi_dung")))
              .withColumn("meta_tu_khoa", F.coalesce(
                  F.nullif(F.regexp_extract("html_tho", META_TU_KHOA[0], 1), F.lit("")),
                  F.regexp_extract("html_tho", META_TU_KHOA[1], 1)))
              .drop("html_tho")     # bỏ HTML trước các bước Python; bản gốc đã có ở Bronze
              .withColumn("noi_dung", lam_sach_noi_dung("noi_dung", "tac_gia"))
              .withColumn("the_sach", loc_the("tu_khoa", "meta_tu_khoa"))
              .withColumn("chuyen_muc_bao", F.trim("chuyen_muc_bao"))
              .withColumn("ngay_dang", F.to_timestamp("ngay_dang"))
              .withColumn("ngay_sua", F.coalesce(F.to_timestamp("ngay_sua"), "ngay_dang"))
              .withColumn("thoi_diem_thu_thap", F.to_timestamp("thoi_diem_thu_thap")))
    ly_do = (F.when(F.col("url").isNull(), "thiếu url")
              .when(F.col("tieu_de").isNull() | (F.col("tieu_de") == ""), "thiếu tiêu đề")
              .when(F.col("noi_dung").isNull() | (F.length("noi_dung") < 200), "nội dung trống hoặc quá ngắn")
              .when(F.col("ngay_dang").isNull(), "thiếu ngày đăng"))
    bai = bai.withColumn("ly_do", ly_do).cache()

    (bai.where("ly_do IS NOT NULL")
        .select("kafka_key", "nguon", "ly_do", "kafka_offset", "thoi_diem_nap")
        .write.format("delta").mode("append").saveAsTable("silver.bai_loi"))

    tot = bai.where("ly_do IS NULL")
    moi_nhat = Window.partitionBy("url").orderBy(F.col("ngay_sua").desc(), F.col("thoi_diem_thu_thap").desc())
    tot = (tot.withColumn("_r", F.row_number().over(moi_nhat)).where("_r = 1")   # bỏ trùng trong cùng đợt
              .withColumn("so_tu", F.size(F.split("noi_dung", r"\s+")))
              .withColumn("tu_tach", tach_tu(F.concat_ws(". ", "tieu_de", "mo_ta", "noi_dung")))
              .withColumn("cap_nhat_luc", F.current_timestamp())
              .select(*spark.table("silver.bai_viet").columns))
    tot.createOrReplaceTempView("dot_moi")
    # Bài đã có: chỉ cập nhật khi báo sửa bài (ngay_sua mới hơn). Bài chưa có: thêm vào.
    tot.sparkSession.sql("""
      MERGE INTO silver.bai_viet t USING dot_moi s ON t.url = s.url
      WHEN MATCHED AND s.ngay_sua > t.ngay_sua THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *""")
    n_loi = bai.where("ly_do IS NOT NULL").count()
    n = bai.count()
    print(f"Silver đợt {batch_id}: {n} tin, {n_loi} tin lỗi", flush=True)
    bai.unpersist()
    return n - n_loi


def bat_dau(spark, xu_ly=xu_ly_dot, chu_ky="2 minutes", mot_lan=False, toi_da_moi_dot="32m"):
    """Luồng Bronze -> Silver: mỗi chu kỳ lấy phần Bronze mới và gọi xu_ly(df, batch_id).
    Mỗi đợt đọc tối đa khoảng `toi_da_moi_dot` dữ liệu Bronze, phần dư để đợt sau,
    để RAM không vọt lên khi dữ liệu dồn về nhiều."""
    ghi = (spark.readStream.option("maxBytesPerTrigger", toi_da_moi_dot).table("bronze.tin_tho")
           .writeStream.foreachBatch(xu_ly).queryName("silver")
           .option("checkpointLocation", CHECKPOINT))
    ghi = ghi.trigger(availableNow=True) if mot_lan else ghi.trigger(processingTime=chu_ky)
    return ghi.start()


if __name__ == "__main__":
    spark = SparkSession.builder.appName("silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    tao_bang(spark)
    bat_dau(spark, mot_lan=True).awaitTermination()
    spark.stop()
