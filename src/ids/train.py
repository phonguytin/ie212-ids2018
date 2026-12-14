"""Huấn luyện và đánh giá các kịch bản học máy phân tán trên Spark MLlib.

    python -m ids.train scenario1   # Kịch bản 1: chia ngẫu nhiên phân tầng (có vs không trùng lặp)
    python -m ids.train scenario2   # Kịch bản 2: leave-one-day-out trên dữ liệu đã khử trùng lặp
    python -m ids.train multiclass  # Random Forest 7 lớp (Benign và 6 họ tấn công)
    python -m ids.train all

Tham số phổ biến:
    --parquet work/parquet --results results --models-out models
    --models lr,dt,rf,gbt --preset full|fast --train-frac 1.0 --seed 42

Kịch bản 1 đồng thời chọn mô hình nhị phân có chi phí *validation* thấp nhất (mặc định tỷ lệ 1:50)
và lưu kèm histogram điểm validation vào `<models-out>/binary` và `deploy.json` cho speed layer.
"""
from __future__ import annotations

import argparse
import shutil
import time
from pathlib import Path

from . import evaluate as E
from . import schema as S
from .features import feature_stages
from .schema import MODEL_NAMES
from .spark_utils import get_spark, log, read_json, write_json

PRESETS = {
    "full": {
        "lr": dict(maxIter=100, regParam=1e-4),
        "dt": dict(maxDepth=14, maxBins=64, minInstancesPerNode=5),
        "rf": dict(
            numTrees=60,
            maxDepth=14,
            maxBins=64,
            subsamplingRate=0.7,
            featureSubsetStrategy="sqrt",
        ),
        "gbt": dict(maxIter=60, maxDepth=6, maxBins=64, stepSize=0.1),
    },
    "fast": {
        "lr": dict(maxIter=40, regParam=1e-4),
        "dt": dict(maxDepth=10, maxBins=32),
        "rf": dict(
            numTrees=20,
            maxDepth=10,
            maxBins=32,
            subsamplingRate=0.5,
            featureSubsetStrategy="sqrt",
        ),
        "gbt": dict(maxIter=20, maxDepth=5, maxBins=32),
    },
}

# --------------------------------------------------------------------------------------
# Hàm xử lý tập dữ liệu
# --------------------------------------------------------------------------------------


def load(spark, parquet_dir: str, variant: str):
    """Đọc phân vùng Parquet (`clean` hoặc `dedup`) từ thư mục đầu ra của ETL."""
    return spark.read.parquet(str(Path(parquet_dir) / variant))


def select_features(
    all_features: list[str], drop_features: list[str] | None = None
) -> tuple[list[str], list[str]]:
    """Lọc danh sách đặc trưng sau khi loại bỏ các cột chỉ định bởi `--drop-features`.

    Trả về `(features_kept, features_dropped)`. Báo lỗi ngay nếu có tên cột không tồn tại
    hoặc loại bỏ hết toàn bộ đặc trưng.
    """
    if not drop_features:
        return list(all_features), []
    dropped: list[str] = []
    seen: set[str] = set()
    for raw in drop_features:
        col = raw.strip()
        if col and col not in seen:
            seen.add(col)
            dropped.append(col)
    valid = set(all_features)
    unknown = [c for c in dropped if c not in valid]
    if unknown:
        raise ValueError(f"Đặc trưng không tồn tại trong danh sách đầu vào: {unknown}")
    kept = [c for c in all_features if c not in seen]
    if not kept:
        raise ValueError("Không thể loại bỏ toàn bộ đặc trưng đầu vào")
    return kept, dropped


def random_split(df, seed: int, val: float = 0.15, test: float = 0.15):
    """Chia train/val/test phân tầng theo hash(rid, seed).

    Mỗi dòng nhận một giá trị giả ngẫu nhiên đều U(0, 1) từ xxhash64(rid, seed) với cùng
    điểm cắt cho mọi nhãn nên tự động phân tầng theo nhãn. Dùng hash thay vì rand() giúp
    ba tập lọc ra luôn nhất quán dù Spark quét lại dữ liệu nhiều lần.
    """
    from pyspark.sql import functions as F

    r = (F.abs(F.xxhash64(F.col("rid"), F.lit(seed))) % 1000003) / 1000003.0
    df = df.withColumn(
        "_split",
        F.when(r < test, "test").when(r < test + val, "val").otherwise("train"),
    )
    return [df.filter(F.col("_split") == s).drop("_split") for s in ("train", "val", "test")]


def subsample(train, frac: float, seed: int, min_keep: int = 20000):
    """Lấy mẫu giảm kích thước phân tầng chỉ trên tập train; giữ nguyên toàn bộ nhãn hiếm."""
    from pyspark.sql import functions as F

    if frac >= 1.0:
        return train
    counts = {r["label"]: r["count"] for r in train.groupBy("label").count().collect()}
    keep_all = [lab for lab, n in counts.items() if n * frac < min_keep]
    u = (F.abs(F.xxhash64(F.col("rid"), F.lit(seed + 7))) % 1000003) / 1000003.0
    return train.filter(F.col("label").isin(keep_all) | (u < frac))


def add_weights(train, label_col: str = "y", mode: str = "balanced", cap: float = 100.0):
    """Tính trọng số lớp `N / (K * N_c)` ('balanced') hoặc căn bậc hai ('sqrt'), có chặn trần."""
    from pyspark.sql import functions as F

    counts = {r[label_col]: r["count"] for r in train.groupBy(label_col).count().collect()}
    n, k = sum(counts.values()), len(counts)
    weights = {}
    for c, nc in counts.items():
        v = n / (k * nc)
        weights[c] = min(v**0.5 if mode == "sqrt" else v, cap)

    expr = None
    for c, v in weights.items():
        expr = (
            F.when(F.col(label_col) == c, v)
            if expr is None
            else expr.when(F.col(label_col) == c, v)
        )
    return train.withColumn("w", expr.otherwise(1.0)), {str(c): v for c, v in weights.items()}


# --------------------------------------------------------------------------------------
# Xây dựng Pipeline mô hình
# --------------------------------------------------------------------------------------


def binary_pipeline(name: str, features: list[str], preset: str = "full", weighted: bool = True):
    """Tạo Spark ML Pipeline cho bài toán phân loại nhị phân (Benign vs Attack)."""
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import (
        DecisionTreeClassifier,
        GBTClassifier,
        LogisticRegression,
        RandomForestClassifier,
    )

    stages, vec = feature_stages(features, "b_", scale=(name == "lr"))
    common: dict = dict(featuresCol=vec, labelCol="y", predictionCol="bin_pred")
    if weighted:
        common["weightCol"] = "w"
    params = dict(PRESETS[preset][name])
    cls = {
        "lr": LogisticRegression,
        "dt": DecisionTreeClassifier,
        "rf": RandomForestClassifier,
        "gbt": GBTClassifier,
    }[name]
    if name in ("rf", "gbt", "dt"):
        params["seed"] = 42
    clf = cls(**common, **params)
    # Constructor Python của GBTClassifier không nhận hai tham số này, nhưng cả 4 lớp đều có setter.
    clf.setProbabilityCol("bin_prob").setRawPredictionCol("bin_raw")
    return Pipeline(stages=stages + [clf])


def multiclass_pipeline(features: list[str], preset: str = "full"):
    """Tạo Spark ML Pipeline Random Forest phân loại 7 lớp (Benign và 6 họ tấn công)."""
    from pyspark.ml import Pipeline
    from pyspark.ml.classification import RandomForestClassifier

    stages, vec = feature_stages(features, "m_", scale=False)
    clf = RandomForestClassifier(
        featuresCol=vec,
        labelCol="fam_idx",
        weightCol="w",
        probabilityCol="mc_prob",
        rawPredictionCol="mc_raw",
        predictionCol="mc_pred",
        seed=42,
        **PRESETS[preset]["rf"],
    )
    return Pipeline(stages=stages + [clf])


def fit_eval(name, features, train, val, test, preset, save_to: str | None = None) -> dict:
    """Huấn luyện một mô hình nhị phân, tính histogram val/test và tổng hợp chỉ số nhạy chi phí."""
    t0 = time.perf_counter()
    model = binary_pipeline(name, features, preset).fit(train)
    fit_s = time.perf_counter() - t0

    t0 = time.perf_counter()
    vh = E.score_histograms(model.transform(val))
    th = E.score_histograms(model.transform(test))
    pred_s = time.perf_counter() - t0

    rep = E.summarize(vh, th)
    rep.update(
        {
            "model": name,
            "model_name": MODEL_NAMES[name],
            "fit_s": round(fit_s, 2),
            "predict_s": round(pred_s, 2),
        }
    )
    opt = rep["optimal"][str(E.DEFAULT_RATIO)]
    log(
        f"  {name:4s} fit={fit_s:7.1f}s PR-AUC={rep['test_pr_auc']:.4f} "
        f"F1@0.5={rep['at_0.5']['f1']:.4f} | 1:{E.DEFAULT_RATIO} thr={opt['threshold']:.3f} "
        f"cost={opt['cost'][str(E.DEFAULT_RATIO)]:,} (0.5 -> {opt['test_cost_at_0.5']:,})"
    )
    if save_to:
        model.write().overwrite().save(save_to)
        rep["saved_to"] = save_to
    return rep


def split_sizes(**dfs) -> dict:
    """Đếm số dòng của từng tập dữ liệu được truyền vào."""
    return {k: v.count() for k, v in dfs.items()}


# --------------------------------------------------------------------------------------
# Các kịch bản thực nghiệm
# --------------------------------------------------------------------------------------


def scenario1(spark, a) -> dict:
    """Kịch bản 1: chia ngẫu nhiên phân tầng trên dữ liệu `clean` (có trùng) vs `dedup`."""
    from pyspark.sql import functions as F

    meta = read_json(Path(a.parquet) / "meta.json")
    feats, dropped = select_features(meta["features"], getattr(a, "drop_features", None))
    res = {
        "scenario": "random_split",
        "seed": a.seed,
        "preset": a.preset,
        "train_frac": a.train_frac,
        "features": feats,
        "variants": {},
    }
    if dropped:
        res["dropped_features"] = dropped
        log(f"kịch bản 1: bỏ {len(dropped)} đặc trưng ({', '.join(dropped)}), còn {len(feats)} đặc trưng")
    work_models = Path(a.work) / "models" / "scenario1"

    for variant in ("clean", "dedup"):
        log(f"kịch bản 1 / {variant}")
        df = load(spark, a.parquet, variant)
        train, val, test = random_split(df, a.seed)
        train = subsample(train, a.train_frac, a.seed)
        train, weights = add_weights(train)
        train = train.cache()
        sizes = split_sizes(train=train, val=val, test=test)

        # Đếm số dòng test có bản sao (đặc trưng + nhãn) y hệt trong tập train (mức độ rò rỉ).
        h = F.xxhash64(*[F.col(c) for c in S.CANDIDATE_FEATURES + ["label"]]).alias("h")
        tr_h = train.select(h).distinct()
        overlap = test.select(h).join(tr_h, "h", "left_semi").count()

        v = {
            "sizes": sizes,
            "class_weights": weights,
            "test_rows_seen_in_train": overlap,
            "test_rows_seen_in_train_ratio": overlap / max(sizes["test"], 1),
            "models": {},
        }
        log(f"  kích thước={sizes} | dòng test trùng trong train: {overlap:,}")
        for m in a.models:
            save = str(work_models / f"{variant}_{m}") if variant == "dedup" else None
            v["models"][m] = fit_eval(m, feats, train, val, test, a.preset, save)
        train.unpersist()
        res["variants"][variant] = v
        # Lưu kết quả từng phần ngay sau mỗi biến thể để không mất tiến độ nếu ngắt phiên.
        write_json(res, Path(a.results) / "scenario1.json")

    deploy_best(res, feats, a)
    return res


def deploy_best(res: dict, feats: list[str], a):
    """Chọn mô hình có chi phí validation thấp nhất ở tỷ lệ mặc định (1:50) để triển khai."""
    ratio = str(E.DEFAULT_RATIO)
    models = res["variants"]["dedup"]["models"]
    best = min(models, key=lambda m: models[m]["optimal"][ratio]["val_cost"])

    out = Path(a.models_out)
    dst = out / "binary"
    shutil.rmtree(dst, ignore_errors=True)
    shutil.copytree(models[best]["saved_to"], dst)

    deploy = {
        "binary_model": "binary",
        "binary_algorithm": best,
        "binary_algorithm_name": MODEL_NAMES[best],
        "selected_by": f"min validation cost at c_FP:c_FN = 1:{ratio} (scenario 1, dedup)",
        "features": feats,
        "bins": E.B,
        "families": S.FAMILIES,
        "val_hist": models[best]["curves"]["val"],
        "thresholds": {r: models[best]["optimal"][r]["threshold"] for r in models[best]["optimal"]},
        "default_ratio": E.DEFAULT_RATIO,
        "default_threshold": models[best]["optimal"][ratio]["threshold"],
        "test_metrics": {
            "pr_auc": models[best]["test_pr_auc"],
            "at_opt": models[best]["optimal"][ratio],
        },
        "created": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    prev = out / "deploy.json"
    if prev.exists():
        old = read_json(prev)
        deploy["multiclass_model"] = old.get("multiclass_model")
    write_json(deploy, prev)
    log(f"triển khai {best} -> {dst} (ngưỡng {deploy['default_threshold']})")


def scenario2(spark, a) -> dict:
    """Kịch bản 2 (leave-one-day-out): huấn luyện trên 9 ngày (85/15 train/val), test 1 ngày giữ lại."""
    meta = read_json(Path(a.parquet) / "meta.json")
    feats, dropped = select_features(meta["features"], getattr(a, "drop_features", None))
    if dropped:
        log(f"kịch bản 2: bỏ {len(dropped)} đặc trưng ({', '.join(dropped)}), còn {len(feats)} đặc trưng")
    df = load(spark, a.parquet, "dedup").cache()
    days = a.days or meta["days"]
    out_path = Path(a.results) / "scenario2.json"
    if a.resume and out_path.exists():
        res = read_json(out_path)
        prev_dropped = res.get("dropped_features", [])
        if prev_dropped != dropped:
            raise ValueError(
                f"Không thể --resume vì khác danh sách --drop-features "
                f"(file cũ: {prev_dropped}, lần chạy này: {dropped})"
            )
    else:
        res = {
            "scenario": "leave_one_day_out",
            "seed": a.seed,
            "preset": a.preset,
            "train_frac": a.train_frac,
            "folds": {},
        }
        if dropped:
            res["features"] = feats
            res["dropped_features"] = dropped

    for day in days:
        if day in res["folds"] and all(m in res["folds"][day]["models"] for m in a.models):
            log(f"kịch bản 2 / {day}: đã xong, bỏ qua")
            continue
        log(f"kịch bản 2 / ngày giữ lại {day}")
        rest, test = df.filter(df.day != day), df.filter(df.day == day)
        train, val, _ = random_split(rest, a.seed, val=0.15, test=0.0)
        train = subsample(train, a.train_frac, a.seed)
        train, _ = add_weights(train)
        train = train.cache()

        fold = res["folds"].get(day, {"models": {}})
        fold["sizes"] = split_sizes(train=train, val=val, test=test)
        fold["test_labels"] = {
            r["label"]: r["count"] for r in test.groupBy("label").count().collect()
        }
        train_labels = {r["label"] for r in train.select("label").distinct().collect()}
        fold["unseen_attack_labels"] = sorted(set(fold["test_labels"]) - train_labels)
        fold["unseen_attack_families"] = sorted(
            {S.label_family(lab) for lab in fold["test_labels"]}
            - {S.label_family(lab) for lab in train_labels}
        )
        for m in a.models:
            fold["models"][m] = fit_eval(m, feats, train, val, test, a.preset)
        train.unpersist()
        res["folds"][day] = fold
        write_json(res, out_path)

    df.unpersist()
    return res


def multiclass(spark, a) -> dict:
    """Huấn luyện Random Forest 7 lớp (Benign và 6 họ tấn công) trên dữ liệu đã khử trùng lặp."""
    import numpy as np
    from pyspark.sql import functions as F

    meta = read_json(Path(a.parquet) / "meta.json")
    feats, dropped = select_features(meta["features"], getattr(a, "drop_features", None))
    if dropped:
        log(f"đa lớp: bỏ {len(dropped)} đặc trưng ({', '.join(dropped)}), còn {len(feats)} đặc trưng")
    fam_idx = F.create_map(
        *[x for f, i in S.FAMILY_INDEX.items() for x in (F.lit(f), F.lit(float(i)))]
    )
    df = load(spark, a.parquet, "dedup").withColumn("fam_idx", fam_idx[F.col("family")])
    train, _, test = random_split(df, a.seed)
    train = subsample(train, a.train_frac, a.seed)
    train, weights = add_weights(train, "fam_idx", mode="sqrt")
    train = train.cache()

    log(f"huấn luyện RF đa lớp trên {train.count():,} dòng")
    t0 = time.perf_counter()
    model = multiclass_pipeline(feats, a.preset).fit(train)
    fit_s = time.perf_counter() - t0

    num_classes = len(S.FAMILIES)
    cm = np.zeros((num_classes, num_classes), dtype=np.int64)
    for r in model.transform(test).groupBy("fam_idx", "mc_pred").count().collect():
        cm[int(r["fam_idx"]), int(r["mc_pred"])] += r["count"]

    per_class = {}
    for i, fam in enumerate(S.FAMILIES):
        tp = cm[i, i]
        p = tp / cm[:, i].sum() if cm[:, i].sum() else 0.0
        rc = tp / cm[i, :].sum() if cm[i, :].sum() else 0.0
        per_class[fam] = {
            "support": int(cm[i, :].sum()),
            "precision": p,
            "recall": rc,
            "f1": 2 * p * rc / (p + rc) if p + rc else 0.0,
        }

    sup = np.array([per_class[f]["support"] for f in S.FAMILIES])
    f1s = np.array([per_class[f]["f1"] for f in S.FAMILIES])
    present = sup > 0
    res = {
        "families": S.FAMILIES,
        "confusion_matrix": cm.tolist(),
        "per_class": per_class,
        "macro_f1": float(f1s[present].mean()),
        "weighted_f1": float((f1s * sup).sum() / sup.sum()),
        "accuracy": float(np.trace(cm) / cm.sum()),
        "fit_s": round(fit_s, 2),
        "class_weights": weights,
        "preset": a.preset,
        "train_frac": a.train_frac,
    }
    log(f"  macro F1={res['macro_f1']:.4f} weighted F1={res['weighted_f1']:.4f}")

    dst = Path(a.models_out) / "multiclass_rf"
    model.write().overwrite().save(str(dst))
    dp = Path(a.models_out) / "deploy.json"
    deploy = read_json(dp) if dp.exists() else {"features": feats, "families": S.FAMILIES}
    deploy["multiclass_model"] = "multiclass_rf"
    write_json(deploy, dp)
    write_json(res, Path(a.results) / "multiclass.json")
    train.unpersist()
    return res


def main():
    """Điểm vào CLI cho các kịch bản huấn luyện."""
    ap = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    ap.add_argument("what", choices=["scenario1", "scenario2", "multiclass", "all"])
    ap.add_argument("--parquet", default="work/parquet")
    ap.add_argument("--results", default="results")
    ap.add_argument("--models-out", default="models")
    ap.add_argument("--work", default="work")
    ap.add_argument("--models", default="lr,dt,rf,gbt")
    ap.add_argument("--preset", default="full", choices=list(PRESETS))
    ap.add_argument(
        "--train-frac",
        type=float,
        default=1.0,
        help="Tỷ lệ lấy mẫu phân tầng chỉ trên tập train (giữ nguyên nhãn hiếm)",
    )
    ap.add_argument("--days", default=None, help="Kịch bản 2: danh sách ngày test cách nhau bởi dấu phẩy")
    ap.add_argument(
        "--drop-features",
        default=None,
        help="Danh sách tên đặc trưng cần loại bỏ (cách nhau bởi dấu phẩy) cho thí nghiệm đối chứng",
    )
    ap.add_argument("--resume", action="store_true", help="Kịch bản 2: bỏ qua các fold đã hoàn tất")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--master", default=None)
    a = ap.parse_args()
    a.models = [m.strip() for m in a.models.split(",") if m.strip()]
    a.days = a.days.split(",") if a.days else None
    a.drop_features = (
        [c.strip() for c in a.drop_features.split(",") if c.strip()] if a.drop_features else []
    )

    spark = get_spark(f"ids-train-{a.what}", a.master)
    if a.what in ("scenario1", "all"):
        scenario1(spark, a)
    if a.what in ("multiclass", "all"):
        multiclass(spark, a)
    if a.what in ("scenario2", "all"):
        scenario2(spark, a)


if __name__ == "__main__":
    main()
