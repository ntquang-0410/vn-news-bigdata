# Chạy lúc dựng image: để Spark tự tải bộ kết nối Hive Metastore 4.0.1 (chế độ maven).
# Không có Metastore thật nên bước kết nối sẽ lỗi, nhưng thư viện đã tải xong.
from pyspark.sql import SparkSession
spark = (SparkSession.builder.master("local[1]")
         .config("spark.sql.catalogImplementation", "hive")
         .config("spark.sql.hive.metastore.version", "4.0.1")
         .config("spark.sql.hive.metastore.jars", "maven")
         .config("spark.hadoop.hive.metastore.uris", "thrift://127.0.0.1:1")
         .config("spark.hadoop.hive.metastore.connect.retries", "1")
         .getOrCreate())
try:
    spark.sql("SHOW DATABASES").collect()
except Exception as e:
    print("Đúng như dự kiến, không có Metastore:", type(e).__name__)
spark.stop()
