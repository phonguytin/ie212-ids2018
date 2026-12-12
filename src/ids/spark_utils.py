"""Hàm khởi tạo SparkSession và các tiện ích đọc/ghi JSON, đo thời gian, ghi log."""
from __future__ import annotations

import json
import os
import time
from contextlib import contextmanager
from pathlib import Path


def get_spark(
    app: str = "ids2018",
    master: str | None = None,
    driver_memory: str | None = None,
    shuffle_partitions: int | None = None,
    extra: dict | None = None,
):
    """Tạo hoặc lấy lại SparkSession với cấu hình chuẩn cho Spark 4.0.1."""
    from pyspark.sql import SparkSession

    master = master or os.environ.get("SPARK_MASTER")
    builder = SparkSession.builder.appName(app)
    # Khi chạy qua spark-submit, JVM đã nhận --master; chỉ đặt local[*] khi chạy python trực tiếp.
    if master:
        builder = builder.master(master)
    elif not os.environ.get("SPARK_ENV_LOADED"):
        builder = builder.master("local[*]")

    builder = (
        builder
        # Spark 4 bật ANSI mặc định; tắt để chuỗi không hợp lệ ép kiểu thành NULL thay vì báo lỗi.
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.adaptive.enabled", "true")
        # Giữ cột phân vùng `day` kiểu chuỗi '2018-02-14' (không tự suy diễn thành DateType).
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.ui.showConsoleProgress", "false")
    )

    mem = driver_memory or os.environ.get("SPARK_DRIVER_MEMORY")
    if mem:
        builder = builder.config("spark.driver.memory", mem)
    parts = shuffle_partitions or os.environ.get("SPARK_SHUFFLE_PARTITIONS")
    if parts:
        builder = builder.config("spark.sql.shuffle.partitions", str(parts))
    for k, v in (extra or {}).items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


@contextmanager
def timer(store: dict, key: str):
    """Context manager đo thời gian thực thi (giây) và lưu vào `store[key]`."""
    t0 = time.perf_counter()
    try:
        yield
    finally:
        store[key] = round(time.perf_counter() - t0, 3)


def write_json(obj, path: str | Path):
    """Ghi đối tượng Python ra file JSON UTF-8, tự tạo thư mục cha nếu chưa tồn tại."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, ensure_ascii=False, default=_json_default)
    print(f"[ids] wrote {path}")


def read_json(path: str | Path):
    """Đọc nội dung file JSON UTF-8."""
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def _json_default(obj):
    """Chuyển đổi các kiểu dữ liệu NumPy sang kiểu chuẩn Python khi xuất JSON."""
    try:
        import numpy as np

        if isinstance(obj, np.integer):
            return int(obj)
        if isinstance(obj, np.floating):
            return float(obj)
        if isinstance(obj, np.ndarray):
            return obj.tolist()
    except ImportError:
        pass
    raise TypeError(f"Không thể tuần tự hoá sang JSON: {type(obj)}")


def log(msg: str):
    """In dòng log kèm mốc giờ hiện tại và flush ngay lập tức."""
    print(f"[ids {time.strftime('%H:%M:%S')}] {msg}", flush=True)
