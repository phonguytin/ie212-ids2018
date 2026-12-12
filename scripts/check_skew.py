"""Kiểm tra train/serve skew: chấm điểm cùng một ngày dữ liệu theo hai đường độc lập.

  1. Parquet đã làm sạch (đường batch, giống lúc huấn luyện).
  2. CSV gốc đọc dạng chuỗi rồi ép kiểu double (giống dữ liệu job streaming nhận từ Kafka).

Nếu tỷ lệ cảnh báo của hai đường trùng khớp thì các bước tiền xử lý nằm trong `PipelineModel`
đã bảo đảm batch và streaming áp dụng cùng một phép biến đổi.

Cách chạy:
    docker compose --profile batch run --rm batch python3 scripts/check_skew.py
    docker compose --profile batch run --rm batch python3 scripts/check_skew.py --day 2018-02-14 --threshold 0.314
"""
from __future__ import annotations

import argparse
import glob

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from ids import schema as S
from ids.spark_utils import get_spark, read_json


def alert_rate(model, df, thr: float, name: str):
    """Chấm điểm DataFrame bằng mô hình nhị phân và in tỷ lệ cảnh báo theo từng nhãn."""
    p = vector_to_array(F.col("bin_prob"))[1]
    rows = (
        model.transform(df)
        .select("label", p.alias("p"))
        .groupBy("label")
        .agg(
            F.count("*").alias("n"),
            F.avg((F.col("p") >= thr).cast("double")).alias("alert_rate"),
            F.avg("p").alias("mean_p"),
        )
        .orderBy("label")
        .collect()
    )
    print(f"\n== {name} (ngưỡng {thr})")
    for r in rows:
        print(
            f"  {r['label']:<28} n={r['n']:>9,}  "
            f"tỷ lệ cảnh báo={r['alert_rate']:.4f}  p trung bình={r['mean_p']:.4f}"
        )


def main():
    """Điểm vào CLI so sánh kết quả chấm điểm giữa Parquet batch và CSV kiểu streaming."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--day", default="2018-02-14", help="Ngày cần đối chiếu (YYYY-MM-DD)")
    ap.add_argument(
        "--threshold",
        type=float,
        default=None,
        help="Ngưỡng cảnh báo (mặc định lấy trong models/deploy.json)",
    )
    ap.add_argument("--models", default="models")
    ap.add_argument("--parquet", default="work/parquet/clean")
    ap.add_argument("--data", default="data")
    a = ap.parse_args()

    spark = get_spark("check-skew", "local[4]")
    deploy = read_json(f"{a.models}/deploy.json")
    thr = a.threshold if a.threshold is not None else deploy.get("default_threshold", 0.5)
    model = PipelineModel.load(f"{a.models}/{deploy.get('binary_model', 'binary')}")

    alert_rate(
        model,
        spark.read.parquet(a.parquet).filter(F.col("day") == a.day),
        thr,
        f"Parquet ngày {a.day}",
    )

    csv_files = [
        p for p in sorted(glob.glob(f"{a.data}/*.csv")) if S.day_from_filename(p) == a.day
    ]
    if not csv_files:
        raise SystemExit(f"Không tìm thấy CSV của ngày {a.day} trong {a.data}/")

    raw = spark.read.option("header", True).csv(csv_files[0])
    raw = raw.toDF(*[S.canon(c) for c in raw.columns]).filter(F.trim(F.col("label")) != "Label")
    casted = raw.select(
        F.trim(F.col("label")).alias("label"),
        *[F.col(c).cast("double").alias(c) for c in deploy["features"]],
    )
    bad_any = F.lit(False)
    for c in deploy["features"]:
        v = F.col(c)
        bad_any = bad_any | v.isNull() | F.isnan(v) | (F.abs(v) == float("inf"))
    n_bad = casted.filter(bad_any).count()
    print(f"\n[check_skew] CSV gốc có {n_bad:,} dòng chứa NULL/NaN/Infinity (đã bị loại ở Parquet clean)")
    alert_rate(
        model,
        casted.filter(~bad_any),
        thr,
        f"CSV gốc ngày {a.day} (cùng tập dòng hợp lệ như Parquet)",
    )
    if n_bad:
        alert_rate(
            model,
            casted,
            thr,
            f"CSV gốc ngày {a.day} (gồm cả {n_bad:,} dòng NaN/Inf điền 0 như streaming)",
        )


if __name__ == "__main__":
    main()
