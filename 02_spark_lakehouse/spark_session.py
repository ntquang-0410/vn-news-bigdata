"""Khởi tạo SparkSession cho Lớp 2/3 (Delta Lake 4.4.1 + Azure ADLS Gen2).

Quy ước:
- ``local_mode=True``: chạy unit test / thử nghiệm trên thư mục local, không cần Azure.
- ``local_mode=False``: cấu hình khóa ADLS Gen2 từ ``AZURE_STORAGE_ACCOUNT`` và
  ``AZURE_STORAGE_KEY`` (đọc qua ``os.getenv``, tuyệt đối không hardcode secret).
- Các gói Delta/Kafka/hadoop-azure dùng đúng phiên bản chốt trong AGENTS.md.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Mapping

REPO_ROOT = Path(__file__).resolve().parent.parent

DELTA_PACKAGE = "io.delta:delta-spark_4.2_2.13:4.4.1"
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1"
HADOOP_AZURE_PACKAGE = "org.apache.hadoop:hadoop-azure:3.4.1"
DEFAULT_SPARK_PACKAGES = ",".join(
    [DELTA_PACKAGE, KAFKA_PACKAGE, HADOOP_AZURE_PACKAGE]
)

TIMEZONE_VN = "Asia/Ho_Chi_Minh"


def load_local_env() -> None:
    """Nạp ``.env`` cục bộ nếu có python-dotenv (biến môi trường container ưu tiên)."""
    try:
        from dotenv import load_dotenv
    except ImportError:  # pragma: no cover - môi trường tối giản không cài dotenv
        return
    for candidate in (Path.cwd() / ".env", REPO_ROOT / ".env"):
        if candidate.is_file():
            load_dotenv(candidate, override=False)


def get_storage_account() -> str:
    load_local_env()
    return os.getenv("AZURE_STORAGE_ACCOUNT", "").strip()


def get_storage_container() -> str:
    load_local_env()
    return os.getenv("AZURE_STORAGE_CONTAINER", "lakehouse").strip() or "lakehouse"


def default_base_uri() -> str:
    """Trả về gốc dữ liệu: ``abfss://`` nếu có account, ngược lại local mirror."""
    load_local_env()
    account = get_storage_account()
    container = get_storage_container()
    if account:
        return f"abfss://{container}@{account}.dfs.core.windows.net"
    local_root = os.getenv("ADLS_LOCAL_ROOT", str(REPO_ROOT / ".lakehouse_local"))
    path = Path(local_root).expanduser()
    if not path.is_absolute():
        path = (REPO_ROOT / path).resolve()
    return str(path)


def join_uri(base: str, *parts: str) -> str:
    """Ghép URI/path kiểu POSIX cho cả ``abfss://`` và local path."""
    cleaned = [str(p).strip("/") for p in parts if str(p).strip("/")]
    root = base.rstrip("/")
    return "/".join([root, *cleaned]) if cleaned else root


def build_spark_session(
    app_name: str,
    local_mode: bool = False,
    extra_conf: Mapping[str, Any] | None = None,
):
    """Tạo SparkSession cấu hình Delta Lake 4.4.1 + ADLS Gen2.

    Lưu ý: gói jar (Delta/Kafka/hadoop-azure) được khai báo qua
    ``spark.jars.packages``; khi chạy bằng ``spark-submit --packages ...``
    cùng tọa độ thì Spark dùng lại đúng dependency.
    """
    load_local_env()
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)

    # Máy laptop/VM 4 GB RAM: mặc định 1 core để chỉ có tối đa 1 Python worker
    # (underthesea nạp ~460 MB/worker), tránh OOM khi chạy TF-IDF cùng JVM 1536m.
    master = os.getenv("SPARK_MASTER", "").strip() or "local[1]"
    builder = builder.master(master)

    conf: dict[str, str] = {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.sql.session.timeZone": TIMEZONE_VN,
        "spark.sql.shuffle.partitions": os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"),
        "spark.databricks.delta.schema.autoMerge.enabled": "false",
    }

    packages = os.getenv("SPARK_JARS_PACKAGES", DEFAULT_SPARK_PACKAGES).strip()
    if packages:
        conf["spark.jars.packages"] = packages

    if local_mode:
        local_root = os.getenv(
            "ADLS_LOCAL_ROOT", str(REPO_ROOT / ".lakehouse_local")
        )
        root_path = Path(local_root).expanduser()
        if not root_path.is_absolute():
            root_path = (REPO_ROOT / root_path).resolve()
        conf["spark.sql.warehouse.dir"] = str(root_path / "spark-warehouse")
        conf.setdefault("spark.ui.enabled", os.getenv("SPARK_UI_ENABLED", "false"))
    else:
        account = get_storage_account()
        storage_key = os.getenv("AZURE_STORAGE_KEY", "").strip()
        if account and storage_key:
            # AGENTS.md: xác thực ADLS Gen2 bằng account key qua cấu hình Hadoop
            conf[f"spark.hadoop.fs.azure.account.auth.type.{account}.dfs.core.windows.net"] = "SharedKey"
            conf[f"spark.hadoop.fs.azure.account.key.{account}.dfs.core.windows.net"] = storage_key

    if extra_conf:
        conf.update({str(k): str(v) for k, v in extra_conf.items()})

    for key, value in conf.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark
