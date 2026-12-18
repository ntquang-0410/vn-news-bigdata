"""GOLD: tổng hợp từ silver.bai_viet thành các bảng nhỏ cho biểu đồ.
Bảng Gold nhỏ nên mỗi lần tính lại toàn bộ (Delta vẫn giữ lịch sử từng lần).
Thường được pipeline.py gọi sau mỗi đợt Silver. Chạy riêng (chỉ khi đã tắt pipeline): spark-submit gold.py"""
from pyspark.sql import SparkSession

# Bỏ luôn từ nằm trong quá nhiều bài (giống maxDF của CountVectorizer): IDF một mình chưa đủ hạ
# các từ chung như "tổ_chức", "sử_dụng". Khi còn ít bài thì cho phép tối thiểu 20 bài.
TY_LE_BAI_TOI_DA = 0.10

# Từ khóa đang tăng: so ngày đang xét với tối đa 7 ngày liền trước, TÍNH RIÊNG TỪNG BÁO
# (báo nào có dữ liệu ít ngày hơn cũng không làm lệch báo khác)
SO_BAI_TOI_THIEU = 4        # thẻ phải có ít nhất 4 bài trong ngày (mỗi báo mỗi ngày chỉ khoảng 200 bài)
NGAY_NEN_TOI_THIEU = 3      # phải có dữ liệu của ít nhất 3 ngày trước đó
BAI_NEN_TOI_THIEU = 200     # và ít nhất 200 bài để làm nền so sánh


# Chỉ đếm từ ghép (có dấu _ sau khi tách từ), bỏ các từ quá phổ biến, không mang nghĩa (bổ sung dần khi xem kết quả)
TU_DUNG = ["là", "và", "của", "có", "được", "cho", "các", "những", "với", "trong", "không", "này", "người",
           "một", "đã", "khi", "để", "từ", "theo", "tại", "về", "cũng", "như", "ra", "đến", "sẽ", "nhiều",
           "năm", "ngày", "bị", "vào", "đó", "lại", "nhưng", "nên", "còn", "thì", "mà", "hơn", "trên", "sau",
           "vì", "do", "nói", "rất", "đang", "phải", "chỉ", "cùng", "nếu", "làm", "anh", "chị", "ông", "bà",
           "tôi", "họ", "mình", "em", "gì", "nhất", "tháng", "giờ", "thể", "việc", "điều", "hiện", "qua",
           # từ ghép quá chung hoặc là tên báo
           "có_thể", "tiếp_tục", "đồng_thời", "hiện_nay", "hiện_tại", "thời_gian", "trong_khi", "tuy_nhiên",
           "bên_cạnh", "cho_biết", "thực_hiện", "dân_trí", "tuổi_trẻ", "vnexpress", "theo_đó", "không_chỉ",
           "trước_đó", "sau_đó", "khoảng", "người_dân", "đơn_vị", "hoạt_động", "thông_tin", "chia_sẻ",
           "cho_rằng", "tham_gia", "trường_hợp", "vấn_đề", "liên_quan", "nhằm", "ngoài_ra"]


def tinh_gold(spark):
    """Tính lại các bảng Gold từ silver.bai_viet."""
    spark.sql("CREATE DATABASE IF NOT EXISTS gold LOCATION 's3a://lakehouse/gold'")
    spark.createDataFrame([(w,) for w in TU_DUNG], ["tu"]).createOrReplaceTempView("tu_dung")

    spark.sql("""CREATE OR REPLACE TABLE gold.bai_theo_ngay USING delta AS
      SELECT to_date(ngay_dang) AS ngay, nguon, chuyen_muc_bao,
             count(*) AS so_bai, round(avg(so_tu)) AS so_tu_trung_binh
      FROM silver.bai_viet GROUP BY 1, 2, 3""")

    spark.sql("""CREATE OR REPLACE TABLE gold.bai_theo_gio USING delta AS
      SELECT date_trunc('HOUR', ngay_dang) AS gio, nguon, count(*) AS so_bai
      FROM silver.bai_viet GROUP BY 1, 2""")

    # TF-IDF:  diem = so_bai * idf,  idf = ln((N + 1) / (df + 1))   (cùng công thức IDF của Spark MLlib)
    #   so_bai = số bài trong NGÀY có từ đó;  df = số bài trong TOÀN KHO có từ đó;  N = tổng số bài
    spark.sql(f"""CREATE OR REPLACE TABLE gold.tu_khoa_theo_ngay USING delta AS
      WITH tu AS (
        SELECT to_date(ngay_dang) AS ngay, url, explode(array_distinct(tu_tach)) AS tu FROM silver.bai_viet),
      dem AS (
        SELECT ngay, tu, count(*) AS so_bai FROM tu
        WHERE tu LIKE '%\\_%' AND tu NOT IN (SELECT tu FROM tu_dung) GROUP BY 1, 2),
      tong AS (SELECT count(*) AS n FROM silver.bai_viet),
      kho AS (SELECT tu, sum(so_bai) AS df FROM dem GROUP BY tu),
      diem AS (
        SELECT d.ngay, d.tu, d.so_bai, round(ln((t.n + 1) / (k.df + 1)), 4) AS idf,
               round(d.so_bai * ln((t.n + 1) / (k.df + 1)), 2) AS diem
        FROM dem d JOIN kho k ON d.tu = k.tu CROSS JOIN tong t
        WHERE k.df <= greatest(t.n * {TY_LE_BAI_TOI_DA}, 20)),
      xep AS (SELECT *, row_number() OVER (PARTITION BY ngay ORDER BY diem DESC, tu) AS hang FROM diem)
      SELECT ngay, tu, so_bai, idf, diem, hang FROM xep WHERE hang <= 100""")

    # Số bài theo từng thẻ từng ngày (để vẽ đường xu hướng). Bỏ thẻ quá hiếm cho bảng gọn.
    spark.sql("""CREATE OR REPLACE TABLE gold.the_theo_ngay USING delta AS
      WITH t AS (SELECT to_date(ngay_dang) AS ngay, nguon, explode(the_sach) AS the FROM silver.bai_viet),
      hay AS (SELECT the FROM t GROUP BY the HAVING count(*) >= 5)
      SELECT t.ngay, t.nguon, t.the, count(*) AS so_bai FROM t JOIN hay ON t.the = hay.the GROUP BY 1, 2, 3""")

    # lan_tang = tỷ lệ bài có thẻ trong ngày / tỷ lệ trong các ngày nền (cộng 1, cộng 2 để khỏi chia cho 0)
    # ky_vong  = số bài lẽ ra có thẻ này nếu giữ tỷ lệ như các ngày nền
    # diem     = (so_bai - ky_vong) / sqrt(ky_vong + 1): thẻ nhiều bài và tăng thật thì điểm cao,
    #            thẻ chỉ 4 bài mà nền bằng 0 không còn đứng trên thẻ 9 bài tăng vừa phải. Xếp hạng theo diem.
    spark.sql(f"""CREATE OR REPLACE TABLE gold.tu_khoa_dang_tang USING delta AS
      WITH tong AS (SELECT to_date(ngay_dang) AS ngay, nguon, count(*) AS n FROM silver.bai_viet GROUP BY 1, 2),
      nen AS (
        SELECT t.ngay, t.nguon, t.n, count(p.ngay) AS so_ngay_nen, coalesce(sum(p.n), 0) AS n_nen
        FROM tong t LEFT JOIN tong p
          ON p.nguon = t.nguon AND p.ngay >= date_sub(t.ngay, 7) AND p.ngay < t.ngay GROUP BY 1, 2, 3),
      dem AS (
        SELECT ngay, nguon, the, count(*) AS so_bai
        FROM (SELECT to_date(ngay_dang) AS ngay, nguon, explode(the_sach) AS the FROM silver.bai_viet)
        GROUP BY 1, 2, 3),
      truoc AS (
        SELECT d.ngay, d.nguon, d.the, d.so_bai, coalesce(sum(p.so_bai), 0) AS so_bai_nen
        FROM dem d LEFT JOIN dem p ON p.nguon = d.nguon AND p.the = d.the
          AND p.ngay >= date_sub(d.ngay, 7) AND p.ngay < d.ngay
        WHERE d.so_bai >= {SO_BAI_TOI_THIEU} GROUP BY 1, 2, 3, 4),
      kq AS (
        SELECT c.ngay, c.nguon, c.the, c.so_bai, n.n AS tong_bai, c.so_bai_nen, n.n_nen AS tong_bai_nen,
               n.so_ngay_nen,
               round(((c.so_bai + 1) / (n.n + 2)) / ((c.so_bai_nen + 1) / (n.n_nen + 2)), 2) AS lan_tang,
               round(n.n * (c.so_bai_nen + 1) / (n.n_nen + 2), 2) AS ky_vong
        FROM truoc c JOIN nen n ON c.ngay = n.ngay AND c.nguon = n.nguon
        WHERE n.so_ngay_nen >= {NGAY_NEN_TOI_THIEU} AND n.n_nen >= {BAI_NEN_TOI_THIEU})
      SELECT *, round((so_bai - ky_vong) / sqrt(ky_vong + 1), 2) AS diem,
             row_number() OVER (PARTITION BY ngay, nguon
               ORDER BY (so_bai - ky_vong) / sqrt(ky_vong + 1) DESC, so_bai DESC, the) AS hang
      FROM kq""")


if __name__ == "__main__":
    spark = SparkSession.builder.appName("gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    tinh_gold(spark)
    for b in ["bai_theo_ngay", "bai_theo_gio", "tu_khoa_theo_ngay", "the_theo_ngay", "tu_khoa_dang_tang"]:
        print(f"gold.{b}: {spark.table('gold.' + b).count()} dòng")
    spark.stop()
