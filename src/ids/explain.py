"""Giải thích kết quả RQ2 (kịch bản 2) và nguyên nhân bỏ sót lớp Infiltration.

    python -m ids.explain conflicts                       # Thống kê vector trùng nhãn theo từng nhãn
    python -m ids.explain folds --days 2018-02-14,2018-03-02,2018-02-28 --models rf,gbt

conflicts:
  Trên dữ liệu sạch (chưa khử trùng lặp), gom các dòng theo vector đặc trưng (69 cột). Với mỗi
  nhãn: đo bao nhiêu vector và dòng của nhãn đó cũng xuất hiện dưới nhãn khác, đặc biệt là Benign.
  Nếu phần lớn vector Infiltration trùng hệt vector Benign thì không mô hình nào tách được,
  dù có thấy họ tấn công này khi huấn luyện.

folds:
  Lặp lại đúng cấu hình kịch bản 2 (dedup, chia 85/15 theo hash, preset fast, 50% train, seed 42)
  cho các ngày được chọn, rồi ghi lại với từng mô hình:
    * độ quan trọng đặc trưng (`featureImportances` của mô hình cây)
    * phân bố xác suất tấn công trên ngày test theo từng nhãn và tỷ lệ cảnh báo tại ngưỡng 1:50
  và đối chiếu trung vị các đặc trưng quan trọng nhất giữa tấn công ngày test, Benign ngày test,
  Benign khi train và từng họ tấn công khi train.
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

from . import evaluate as E
from .etl import family_col
from .schema import MODEL_NAMES
from .spark_utils import get_spark, log, read_json, write_json
from .train import add_weights, binary_pipeline, load, random_split, subsample

# --------------------------------------------------------------------------------------
# Phân tích mâu thuẫn nhãn (nhiễu nhãn)
# --------------------------------------------------------------------------------------


def conflicts(spark, a, feats: list[str]) -> dict:
    """Đo tỷ lệ vector đặc trưng và dòng của mỗi nhãn bị trùng hệt với nhãn khác / Benign."""
    from pyspark.sql import functions as F

    clean = load(spark, a.parquet, "clean")
    h = F.xxhash64(*[F.col(c) for c in feats]).alias("h")
    g = clean.select(h, "label").groupBy("h", "label").agg(F.count("*").alias("n")).cache()
    labs = g.groupBy("h").agg(
        F.collect_set("label").alias("labs"),
        F.max(F.when(F.col("label") == "Benign", F.col("n"))).alias("n_benign"),
    )
    joined = g.join(labs, "h")
    multi = F.size("labs") > 1
    with_benign = (F.col("label") != "Benign") & F.array_contains("labs", "Benign")
    benign_major = with_benign & (F.col("n_benign") >= F.col("n"))

    rows = (
        joined.groupBy("label")
        .agg(
            F.count("*").alias("vectors"),
            F.sum("n").alias("rows"),
            F.sum(multi.cast("int")).alias("vectors_multi_label"),
            F.sum(F.when(multi, F.col("n")).otherwise(0)).alias("rows_multi_label"),
            F.sum(with_benign.cast("int")).alias("vectors_also_benign"),
            F.sum(F.when(with_benign, F.col("n")).otherwise(0)).alias("rows_also_benign"),
            F.sum(F.when(benign_major, F.col("n")).otherwise(0)).alias("rows_benign_majority"),
        )
        .orderBy("label")
        .collect()
    )
    g.unpersist()

    out = {}
    for r in rows:
        d = r.asDict()
        lab = d.pop("label")
        d["vectors_also_benign_ratio"] = d["vectors_also_benign"] / d["vectors"]
        d["rows_also_benign_ratio"] = d["rows_also_benign"] / d["rows"]
        out[lab] = d
        log(
            f"  {lab:28s} vectors={d['vectors']:>9,} rows={d['rows']:>10,} "
            f"trùng Benign: {d['vectors_also_benign_ratio']:.3f} vector / "
            f"{d['rows_also_benign_ratio']:.3f} dòng"
        )
    return out


# --------------------------------------------------------------------------------------
# Giải thích từng fold leave-one-day-out
# --------------------------------------------------------------------------------------


def _importances(model, feats: list[str]) -> list[tuple[str, float]]:
    """Trích danh sách (tên đặc trưng, độ quan trọng) sắp giảm dần từ mô hình cây."""
    imp = model.stages[-1].featureImportances.toArray()
    return sorted(((f, float(v)) for f, v in zip(feats, imp)), key=lambda t: -t[1])


def _score_summary(pred, k: int) -> dict:
    """Thống kê phân bố xác suất tấn công (mean, p10/p50/p90) và tỷ lệ cảnh báo theo nhãn."""
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    p = vector_to_array(F.col("bin_prob"))[1]
    rows = (
        pred.select("label", p.alias("p"))
        .groupBy("label")
        .agg(
            F.count("*").alias("n"),
            F.avg("p").alias("mean_p"),
            F.percentile_approx("p", [0.1, 0.5, 0.9], 1000).alias("q"),
            F.avg((F.col("p") >= k / E.B).cast("double")).alias("alert_rate"),
        )
        .collect()
    )
    return {
        r["label"]: {
            "n": r["n"],
            "mean_p": r["mean_p"],
            "p10": r["q"][0],
            "p50": r["q"][1],
            "p90": r["q"][2],
            "alert_rate_at_1_50": r["alert_rate"],
        }
        for r in rows
    }


def _feature_medians(train, test, cols: list[str]) -> dict:
    """Tính các phân vị (p10, p50, p90) của đặc trưng quan trọng theo nhóm train/test.

    Sử dụng trực tiếp cột `family` (hoặc biểu thức Spark SQL `family_col`) thay vì Python UDF
    để chạy hoàn toàn trong JVM của Spark.
    """
    from pyspark.sql import functions as F

    fam_expr = F.col("family") if "family" in train.columns else family_col(F.col("label"))
    tr = train.select(*cols, F.concat(F.lit("train:"), fam_expr).alias("grp"))
    te = test.select(*cols, F.concat(F.lit("test:"), F.col("label")).alias("grp"))
    aggs = [F.percentile_approx(c, [0.1, 0.5, 0.9], 1000).alias(c) for c in cols]
    rows = tr.unionByName(te).groupBy("grp").agg(F.count("*").alias("n"), *aggs).collect()
    return {
        r["grp"]: {
            "n": r["n"],
            **{c: {"p10": r[c][0], "p50": r[c][1], "p90": r[c][2]} for c in cols},
        }
        for r in sorted(rows, key=lambda r: r["grp"])
    }


def fold(spark, a, day: str, feats: list[str]) -> dict:
    """Chạy giải thích cho một ngày giữ lại: độ quan trọng đặc trưng, phân bố điểm và trung vị."""
    df = load(spark, a.parquet, "dedup")
    rest, test = df.filter(df.day != day), df.filter(df.day == day).cache()
    train, val, _ = random_split(rest, a.seed, val=0.15, test=0.0)
    train = subsample(train, a.train_frac, a.seed)
    train, _ = add_weights(train)
    train = train.cache()

    train_labels = {r["label"] for r in train.select("label").distinct().collect()}
    test_labels = {r["label"] for r in test.select("label").distinct().collect()}
    res: dict = {"unseen_labels": sorted(test_labels - train_labels), "models": {}}

    top_feats: list[str] = []
    for m in a.models:
        t0 = time.perf_counter()
        model = binary_pipeline(m, feats, a.preset).fit(train)
        vh = E.score_histograms(model.transform(val))
        k = E.best_k(E.confusion_curve(*E.split_pos_neg(vh)), E.DEFAULT_RATIO)
        imp = _importances(model, feats)
        res["models"][m] = {
            "model_name": MODEL_NAMES[m],
            "threshold_1_50": k / E.B,
            "importances": imp,
            "test_scores": _score_summary(model.transform(test), k),
            "seconds": round(time.perf_counter() - t0, 1),
        }
        top_feats += [f for f, _ in imp[: a.top]]
        rates = {lab: s["alert_rate_at_1_50"] for lab, s in res["models"][m]["test_scores"].items()}
        log(f"  {day} {m:4s} thr={k / E.B:.3f} top={[f for f, _ in imp[:5]]} tỷ lệ cảnh báo={rates}")

    cols = list(dict.fromkeys(top_feats))
    res["feature_quantiles"] = _feature_medians(train, test, cols)
    train.unpersist()
    test.unpersist()
    return res


def main():
    """Điểm vào CLI cho phân tích giải thích kịch bản 2."""
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    ap.add_argument("what", choices=["conflicts", "folds", "all"])
    ap.add_argument("--parquet", default="work/parquet")
    ap.add_argument("--out", default="results/explain.json")
    ap.add_argument("--days", default="2018-02-14,2018-03-02,2018-02-28")
    ap.add_argument("--models", default="rf,gbt")
    ap.add_argument("--preset", default="fast")
    ap.add_argument("--train-frac", type=float, default=0.5)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--top", type=int, default=6, help="Số đặc trưng quan trọng nhất cần so sánh")
    a = ap.parse_args()
    a.models = [m for m in a.models.split(",") if m]

    feats = read_json(Path(a.parquet) / "meta.json")["features"]
    out = Path(a.out)
    res = read_json(out) if out.exists() else {}
    spark = get_spark(f"ids-explain-{a.what}")

    if a.what in ("conflicts", "all"):
        log("phân tích mâu thuẫn nhãn trên dữ liệu sạch (chưa khử trùng lặp)")
        res["label_conflicts"] = conflicts(spark, a, feats)
        write_json(res, out)
    if a.what in ("folds", "all"):
        res["folds_config"] = {
            "preset": a.preset,
            "train_frac": a.train_frac,
            "seed": a.seed,
            "note": "same configuration as scenario 2",
        }
        res.setdefault("folds", {})
        for day in a.days.split(","):
            log(f"giải thích ngày giữ lại {day}")
            res["folds"][day] = fold(spark, a, day, feats)
            write_json(res, out)


if __name__ == "__main__":
    main()
