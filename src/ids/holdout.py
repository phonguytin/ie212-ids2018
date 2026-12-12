"""Đánh giá độc lập cho speed layer trên ngày giữ lại & so sánh cách chọn ngưỡng theo tần suất.

    python -m ids.holdout --days 2018-03-02,2018-02-14,2018-02-28 --preset full

Mục đích:
  * Mô hình triển khai (kịch bản 1) đã thấy khoảng 70% dữ liệu của *mọi* ngày, nên phát lại bất kỳ
    ngày nào cũng là chấm trên dữ liệu đã học. Module này huấn luyện Random Forest chỉ trên 9 ngày
    còn lại để ngày giữ lại D hoàn toàn chưa thấy.
  * Huấn luyện và chọn ngưỡng trên dữ liệu khử trùng lặp tính mỗi vector đặc trưng 1 lần, trong khi
    lưu lượng thực tế lặp lại nhiều vector hàng nghìn lần. Do đó ta so sánh hai cách chọn ngưỡng
    trên cùng tập validation:
      - `unique`: mỗi vector đặc trưng khác nhau tính 1 lần (như kịch bản 1 và 2).
      - `freq`: mỗi vector được nhân trọng số theo số lần xuất hiện trong 9 ngày dữ liệu thô.
    Cả hai ngưỡng dùng chung một mô hình và được đánh giá trên toàn bộ dòng thô của ngày D.

Kết quả mô hình mỗi ngày D được lưu vào `<models-out>/<D>/` kèm `deploy.json` để chạy trên Docker:
    $env:IDS_MODELS="./work/models_holdout/2018-03-02"; docker compose up -d
"""
from __future__ import annotations

import argparse
import shutil
import time
from pathlib import Path

from . import evaluate as E
from . import schema as S
from .schema import MODEL_NAMES
from .spark_utils import get_spark, log, read_json, write_json
from .train import add_weights, binary_pipeline, random_split, subsample


def _metrics(curve: dict, k: int) -> dict:
    """Tính chỉ số phân loại kèm số cảnh báo trên mỗi 1.000 luồng."""
    m = E.metrics_at(curve, k)
    n = m["tp"] + m["fp"] + m["fn"] + m["tn"]
    m["alerts_per_1k_flows"] = 1000 * (m["tp"] + m["fp"]) / n if n else 0.0
    return m


def _curve(hist: dict) -> dict:
    """Chuyển histogram theo nhãn thành đường cong TP/FP/FN/TN."""
    return E.confusion_curve(*E.split_pos_neg(hist))


def _hist_pair(pred, weight_col: str):
    """Tính đồng thời (histogram theo vector duy nhất, histogram có trọng số `weight_col`) trong 1 lượt cache."""
    pred = pred.select("label", "bin_prob", weight_col).cache()
    out = E.score_histograms(pred), E.score_histograms(pred, weight_col=weight_col)
    pred.unpersist()
    return out


def run_day(spark, a, day: str, feats: list[str]) -> dict:
    """Huấn luyện RF không có ngày `day`, đánh giá trên dòng thô/duy nhất và lưu mô hình triển khai."""
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    key = S.CANDIDATE_FEATURES + ["label"]
    clean = spark.read.parquet(str(Path(a.parquet) / "clean"))
    rest = (
        clean.filter(F.col("day") != day)
        .groupBy(*key)
        .agg(
            F.count("*").alias("freq"),
            F.min("rid").alias("rid"),
            F.first("family").alias("family"),
            F.first("y").alias("y"),
        )
    )
    test_u = (
        clean.filter(F.col("day") == day)
        .groupBy(*key)
        .agg(F.count("*").alias("freq"))
        .cache()
    )

    train, val, _ = random_split(rest, a.seed, val=0.15, test=0.0)
    train = subsample(train, a.train_frac, a.seed)
    train, weights = add_weights(train)
    train = train.cache()

    sizes = {
        "train": train.count(),
        "val": val.count(),
        "val_rows_raw": val.agg(F.sum("freq")).collect()[0][0],
        "test_unique": test_u.count(),
        "test_rows_raw": test_u.agg(F.sum("freq")).collect()[0][0],
    }
    h = F.xxhash64(*[F.col(c) for c in key]).alias("h")
    seen = (
        test_u.select(h, "freq")
        .join(rest.select(h).distinct(), "h", "left_semi")
        .agg(F.count("*"), F.sum("freq"))
        .collect()[0]
    )
    log(
        f"  {day}: sizes={sizes}; vector test trùng trong 9 ngày train: "
        f"{seen[0]:,} duy nhất / {seen[1] or 0:,} dòng thô"
    )

    t0 = time.perf_counter()
    model = binary_pipeline("rf", feats, a.preset).fit(train)
    fit_s = time.perf_counter() - t0
    train.unpersist()
    log(f"  huấn luyện xong RF trong {fit_s:.0f}s")

    vh_u, vh_f = _hist_pair(model.transform(val), "freq")
    th_u, th_raw = _hist_pair(model.transform(test_u), "freq")
    vc = {"unique": _curve(vh_u), "freq": _curve(vh_f)}
    tc = {"unique": _curve(th_u), "raw": _curve(th_raw)}

    res = {
        "sizes": sizes,
        "class_weights": weights,
        "fit_s": round(fit_s, 1),
        "test_seen_in_train_days": {
            "distinct": seen[0],
            "raw_rows": seen[1] or 0,
            "raw_ratio": (seen[1] or 0) / max(sizes["test_rows_raw"], 1),
        },
        "test_labels_raw": {lab: int(hh.sum()) for lab, hh in th_raw.items()},
        "test_pr_auc": {t: E.pr_auc(c) for t, c in tc.items()},
        "selection": {},
    }
    for sel in ("unique", "freq"):
        res["selection"][sel] = {}
        for r in E.COST_RATIOS:
            k = E.best_k(vc[sel], r)
            res["selection"][sel][str(r)] = {
                "threshold": k / E.B,
                "val": _metrics(vc[sel], k),
                "test_raw": _metrics(tc["raw"], k),
                "test_unique": _metrics(tc["unique"], k),
                "per_attack_raw": E.per_attack(th_raw, {"thr": k}, r),
            }
    # Chi phí tối ưu lý tưởng trên ngày test thô để đối chiếu.
    res["test_raw_oracle"] = {str(r): int(E.costs(tc["raw"], r).min()) for r in E.COST_RATIOS}

    # Đối chiếu với mô hình kịch bản 1 đang triển khai (không độc lập vì đã thấy ~70% ngày này).
    dep_dir = Path(a.deployed)
    if (dep_dir / "deploy.json").exists():
        dep = read_json(dep_dir / "deploy.json")
        dm = PipelineModel.load(str(dep_dir / dep.get("binary_model", "binary")))
        dh_u, dh_raw = _hist_pair(dm.transform(test_u), "freq")
        k = round(dep["default_threshold"] * E.B)
        res["deployed_model"] = {
            "note": "scenario-1 model, trained on 70% of all days including this one",
            "threshold": dep["default_threshold"],
            "test_raw": _metrics(_curve(dh_raw), k),
            "test_unique": _metrics(_curve(dh_u), k),
        }
    test_u.unpersist()

    # Lưu mô hình ngày giữ lại kèm deploy.json để phát lại trực tiếp trên speed layer.
    out = Path(a.models_out) / day
    shutil.rmtree(out, ignore_errors=True)
    model.write().overwrite().save(str(out / "binary"))
    sel = res["selection"]
    write_json(
        {
            "binary_model": "binary",
            "binary_algorithm": "rf",
            "binary_algorithm_name": f"Random Forest (không thấy ngày {day})",
            # Mặc định dùng ngưỡng chọn theo vector (như kịch bản 1): trên ngày chưa thấy,
            # ngưỡng theo tần suất giảm FPR nhưng bỏ sót phần lớn tấn công mới.
            "selected_by": f"held-out day {day}; thresholds chosen on validation, one count per vector",
            "features": feats,
            "bins": E.B,
            "families": S.FAMILIES,
            "val_hist": {
                "pos": E.split_pos_neg(vh_u)[0].tolist(),
                "neg": E.split_pos_neg(vh_u)[1].tolist(),
            },
            "val_hist_freq": {
                "pos": E.split_pos_neg(vh_f)[0].tolist(),
                "neg": E.split_pos_neg(vh_f)[1].tolist(),
            },
            "thresholds": {r: sel["unique"][r]["threshold"] for r in sel["unique"]},
            "thresholds_freq": {r: sel["freq"][r]["threshold"] for r in sel["freq"]},
            "default_ratio": E.DEFAULT_RATIO,
            "default_threshold": sel["unique"][str(E.DEFAULT_RATIO)]["threshold"],
            "created": time.strftime("%Y-%m-%d %H:%M:%S"),
        },
        out / "deploy.json",
    )
    for s in ("unique", "freq"):
        m = sel[s][str(E.DEFAULT_RATIO)]
        log(
            f"  1:{E.DEFAULT_RATIO} {s:6s} thr={m['threshold']:.3f} "
            f"raw recall={m['test_raw']['recall']:.3f} "
            f"FPR={m['test_raw']['fpr']:.3f} cost={m['test_raw']['cost'][str(E.DEFAULT_RATIO)]:,}"
        )
    return res


def main():
    """Điểm vào CLI cho đánh giá ngày giữ lại."""
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    ap.add_argument("--days", default="2018-03-02")
    ap.add_argument("--parquet", default="work/parquet")
    ap.add_argument("--deployed", default="models")
    ap.add_argument("--models-out", default="work/models_holdout")
    ap.add_argument("--out", default="results/holdout.json")
    ap.add_argument("--preset", default="full")
    ap.add_argument("--train-frac", type=float, default=1.0)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--resume", action="store_true")
    a = ap.parse_args()

    feats = read_json(Path(a.parquet) / "meta.json")["features"]
    out = Path(a.out)
    res = read_json(out) if (a.resume and out.exists()) else {"days": {}}
    res["config"] = {
        "model": MODEL_NAMES["rf"],
        "preset": a.preset,
        "train_frac": a.train_frac,
        "seed": a.seed,
        "cost_ratios": E.COST_RATIOS,
    }
    spark = get_spark("ids-holdout")
    for day in a.days.split(","):
        if day in res["days"]:
            log(f"{day}: đã xong, bỏ qua")
            continue
        log(f"ngày giữ lại {day}")
        res["days"][day] = run_day(spark, a, day, feats)
        write_json(res, out)


if __name__ == "__main__":
    main()
