"""Speed layer: Kafka -> Spark Structured Streaming -> MongoDB.

    spark-submit --master spark://spark-master:7077 /opt/ids/src/ids/stream_scorer.py

Định dạng bản tin trên topic `flows` (JSON, do producer của web phát vào):
    {
        "uid": "...", "src": "replay" | "upload", "job": "<id upload>" | null,
        "row": 17, "day": "2018-02-14", "ts": <epoch ms lúc gửi>,
        "label": "SSH-Bruteforce" | null,
        "f": {"flow_duration": "1234", "flow_byts_s": "Infinity", ...}  # tên cột chuẩn hoá
    }

Mỗi micro-batch thực hiện 3 bước:
  1. Đọc cấu hình trực tiếp (ngưỡng, c_FP, c_FN) từ MongoDB -> đổi ngưỡng trên web có hiệu lực ngay.
  2. Chấm điểm bằng PipelineModel nhị phân (P(tấn công)); chỉ các luồng vượt ngưỡng mới chấm tiếp
     bằng RF đa lớp để gắn loại tấn công.
  3. Ghi kết quả và tổng hợp thống kê trong đúng 1 job Spark (`mapPartitions`):
       - Ghi cảnh báo (`ids.alerts`) và dòng file tải lên (`ids.upload_results`) theo kiểu idempotent.
       - Gom bộ đếm cửa sổ 10 giây ngay trên từng phân vùng rồi hợp nhất nhẹ trên driver để cập nhật
         `ids.metrics`, `ids.upload_jobs` và `ids.scorer_status`.
"""
from __future__ import annotations

import os
import re
import time
from pathlib import Path

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.environ.get("MONGO_DB", "ids")
WINDOW = os.environ.get("METRIC_WINDOW", "10 seconds")
# Hợp nhất nhánh cảnh báo / bình thường làm nhân đôi số phân vùng; gộp về 4 (bằng số core cụm).
OUT_PARTITIONS = int(os.environ.get("SCORER_OUT_PARTITIONS", "4"))

DEFAULT_CONFIG = {"_id": "runtime", "threshold": 0.5, "c_fp": 1.0, "c_fn": 50.0}

ALERT_FIELDS = (
    "uid", "src", "job", "row", "day", "ts", "label",
    "p_attack", "threshold", "scored_at", "attack_type", "attack_type_prob", "y_true",
)
UPLOAD_FIELDS = (
    "job", "row", "uid", "p_attack", "alert", "label", "attack_type", "attack_type_prob", "scored_at",
)


def _safe_mongo_key(raw: str) -> str:
    """Làm sạch tên nhãn trước khi ghép vào khoá lồng nhau trong MongoDB."""
    cleaned = re.sub(r"[\x00.$]+", "_", raw).strip()
    return (cleaned or "unknown")[:128]

# --------------------------------------------------------------------------------------
# Kết nối MongoDB & ghi dữ liệu trên executor
# --------------------------------------------------------------------------------------


def mongo_db():
    """Khởi tạo client MongoDB trỏ tới database của hệ thống."""
    from pymongo import MongoClient

    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)[MONGO_DB]


def ensure_indexes(db):
    """Tạo sẵn các chỉ mục cần thiết trong MongoDB để trang web truy vấn nhanh."""
    from pymongo import ASCENDING, DESCENDING

    db.alerts.create_index([("scored_at", DESCENDING)])
    db.alerts.create_index([("attack_type", ASCENDING), ("scored_at", DESCENDING)])
    db.alerts.create_index([("src", ASCENDING), ("scored_at", DESCENDING)])
    db.alerts.create_index([("src", ASCENDING), ("job", ASCENDING)])
    db.alerts.create_index("uid")
    db.metrics.create_index([("window_start", ASCENDING), ("src", ASCENDING)], unique=True)
    db.upload_results.create_index([("job", ASCENDING), ("row", ASCENDING)])
    db.upload_results.create_index(
        [("job", ASCENDING), ("alert", ASCENDING), ("p_attack", DESCENDING)]
    )


_DB = None


def _cached_db():
    """Giữ một MongoClient duy nhất cho mỗi Python worker và tái sử dụng qua nhiều micro-batch."""
    global _DB
    if _DB is None:
        _DB = mongo_db()
    return _DB


def _write_and_aggregate(rows):
    """Ghi cảnh báo/upload và tổng hợp bộ đếm phân vùng trong đúng 1 lượt duyệt (1 job Spark)."""
    from pymongo import UpdateOne

    alerts, uploads = [], []
    agg: dict = {}

    def flush(coll: str, docs: list[dict]):
        if docs:
            # Mốc chấm điểm xong lấy lúc ghi, không phải lúc batch bắt đầu, để độ trễ hiển thị đúng.
            scored_at = int(time.time() * 1000)
            ops = []
            for doc in docs:
                doc["scored_at"] = scored_at
                filt = (
                    {"uid": doc["uid"]}
                    if coll == "alerts"
                    else {"job": doc["job"], "row": doc["row"]}
                )
                ops.append(UpdateOne(filt, {"$setOnInsert": doc}, upsert=True))
            _cached_db()[coll].bulk_write(ops, ordered=False)
            docs.clear()

    for r in rows:
        is_alert = bool(r.alert)
        src = r.src
        if is_alert:
            alert_doc = {k: r[k] for k in ALERT_FIELDS}
            alert_doc["features"] = dict(r.f) if r.f else {}
            alerts.append(alert_doc)
            if len(alerts) >= 1000:
                flush("alerts", alerts)
        if src == "upload":
            uploads.append({k: r[k] for k in UPLOAD_FIELDS})
            if len(uploads) >= 2000:
                flush("upload_results", uploads)

        y_true = r.y_true
        true_label = r.label if y_true else None
        gkey = (r.w_start, r.w_end, src, r.job, is_alert, y_true, r.attack_type, true_label)
        ts_val = r.ts
        acc = agg.get(gkey)
        if acc is None:
            agg[gkey] = [
                1,
                1 if ts_val is not None else 0,
                int(ts_val) if ts_val is not None else 0,
            ]
        else:
            acc[0] += 1
            if ts_val is not None:
                acc[1] += 1
                acc[2] += int(ts_val)

    flush("alerts", alerts)
    flush("upload_results", uploads)

    for (
        w_start,
        w_end,
        src,
        job,
        is_alert,
        y_true,
        attack_type,
        true_label,
    ), (n, ts_n, ts_sum) in agg.items():
        yield {
            "w": {"start": w_start, "end": w_end},
            "src": src,
            "job": job,
            "alert": is_alert,
            "y_true": y_true,
            "attack_type": attack_type,
            "true_label": true_label,
            "n": n,
            "ts_n": ts_n,
            "ts_sum": ts_sum,
        }


# --------------------------------------------------------------------------------------
# Xử lý trên driver (nạp mô hình & tổng hợp micro-batch)
# --------------------------------------------------------------------------------------


def build(spark, models_dir: str):
    """Nạp `deploy.json`, PipelineModel nhị phân và PipelineModel đa lớp (nếu có)."""
    from pyspark.ml import PipelineModel
    from .spark_utils import read_json

    root = Path(models_dir)
    deploy = read_json(root / "deploy.json")
    bin_model = PipelineModel.load(str(root / deploy.get("binary_model", "binary")))
    mc_model = None
    mc_name = deploy.get("multiclass_model")
    if mc_name and (root / mc_name).exists():
        mc_model = PipelineModel.load(str(root / mc_name))
    return deploy, bin_model, mc_model


def _aggregate_groups(groups, start_ms: int, done_ms: int):
    """Tổng hợp kết quả `groupBy` nhỏ trên driver thành lệnh ghi `metrics` và `upload_jobs`."""
    ops: dict = {}
    jobs: dict[str, list[int]] = {}
    outcome_key = {
        (True, True): "tp",
        (True, False): "fp",
        (False, True): "fn",
        (False, False): "tn",
    }

    for r in groups:
        key = (r["w"]["start"], r["src"])
        entry = ops.setdefault(key, {"$inc": {}, "$set": {"window_end": r["w"]["end"]}})
        inc = entry["$inc"]
        n_g = int(r["n"])
        ts_n = int(r.get("ts_n", n_g)) if isinstance(r, dict) else int(r["ts_n"])
        ts_sum = int(r["ts_sum"] or 0)
        is_alert = bool(r["alert"])
        y_true = r["y_true"]

        def add(field: str, val: int):
            inc[field] = inc.get(field, 0) + val

        add("n", n_g)
        add("alerts", n_g if is_alert else 0)
        if y_true is not None:
            add("labeled", n_g)
            add(outcome_key[(is_alert, bool(y_true))], n_g)

        # Độ trễ đầu-cuối = done - sent; chờ trong Kafka = start - sent; xử lý batch = done - start.
        if ts_n > 0:
            add("latency_ms_sum", ts_n * done_ms - ts_sum)
            add("queue_ms_sum", ts_n * start_ms - ts_sum)
        add("batch_ms_sum", n_g * (done_ms - start_ms))

        if is_alert:
            add(f"by_type.{_safe_mongo_key(str(r['attack_type'] or 'Attack'))}", n_g)
        if r["true_label"]:
            add(f"by_label.{_safe_mongo_key(str(r['true_label']))}", n_g)
        if r["src"] == "upload" and r["job"]:
            st = jobs.setdefault(r["job"], [0, 0])
            st[0] += n_g
            st[1] += n_g if is_alert else 0

    # Đảm bảo các trường đếm luôn hiện diện kể cả khi bằng 0.
    for entry in ops.values():
        for field in ("alerts", "tp", "fp", "fn", "tn", "labeled"):
            entry["$inc"].setdefault(field, 0)
    return ops, jobs


def make_processor(deploy, bin_model, mc_model):
    """Tạo hàm callback `foreachBatch` chấm điểm và ghi MongoDB cho mỗi micro-batch."""
    from pymongo import UpdateOne
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F
    from pyspark.sql.types import MapType, StringType

    families = deploy.get("families")
    feat_cols = list(deploy.get("features") or [])
    fam_arr = F.array(*[F.lit(f) for f in families])
    num_families = len(families)
    empty_map = F.lit(None).cast(MapType(StringType(), StringType()))
    db = mongo_db()  # Client phía driver, dùng lại qua mọi micro-batch.

    # Mỗi action của Spark sinh một job kèm chi phí broadcast closure mô hình RF (~35 MiB).
    # Thiết kế gom toàn bộ micro-batch vào đúng 1 job duy nhất (mapPartitions): vừa ghi cảnh báo/upload
    # vừa gom bộ đếm theo cửa sổ ngay trên executor, đồng thời chỉ chấm đa lớp và giữ map `f` cho luồng cảnh báo.
    def process(batch_df, batch_id):
        t_start = time.time()
        cfg = db.config.find_one({"_id": "runtime"}) or DEFAULT_CONFIG
        thr = float(cfg.get("threshold", 0.5))
        now_ms = int(time.time() * 1000)

        lab = F.lower(F.trim(F.col("label")))
        truth = F.when(F.col("label").isNull() | (lab == ""), F.lit(None)).otherwise(
            lab != "benign"
        )
        p = vector_to_array(F.col("bin_prob"))[1]
        base_cols = [
            "uid", "src", "job", "row", "day", "ts",
            "label", "kafka_ts", "f", "p_attack", "alert",
        ]
        keep_scored = base_cols + (feat_cols if mc_model is not None else [])
        scored = (
            bin_model.transform(batch_df)
            .withColumn("p_attack", p)
            .withColumn("alert", F.col("p_attack") >= F.lit(thr))
            .select(*keep_scored)
            .persist()
        )
        try:
            flagged = scored.filter("alert")
            if mc_model is not None:
                # Loại tấn công = họ tấn công có xác suất cao nhất (bỏ cột Benign ở vị trí 1).
                # Nếu mọi lớp tấn công đều có xác suất 0, giữ nhãn "Attack" thay vì rơi vào phần tử đầu tiên.
                sl = F.slice(vector_to_array(F.col("mc_prob")), 2, num_families - 1)
                max_p = F.array_max(sl)
                atype = F.when(
                    max_p > F.lit(0.0),
                    F.element_at(fam_arr, F.array_position(sl, max_p).cast("int") + 1),
                ).otherwise(F.lit("Attack"))
                aprob = F.when(max_p > F.lit(0.0), max_p.cast("double")).otherwise(F.lit(None))
                flagged = mc_model.transform(flagged).select(
                    *base_cols, atype.alias("attack_type"), aprob.alias("attack_type_prob")
                )
            else:
                flagged = flagged.select(
                    *base_cols,
                    F.lit("Attack").alias("attack_type"),
                    F.lit(None).cast("double").alias("attack_type_prob"),
                )

            # Luồng không cảnh báo không cần map 78 đặc trưng `f` -> thay bằng NULL để giảm bộ nhớ và tuần tự hoá.
            rest_cols = [empty_map.alias("f") if c == "f" else F.col(c) for c in base_cols]
            rest = scored.filter(~F.col("alert")).select(
                *rest_cols,
                F.lit(None).cast("string").alias("attack_type"),
                F.lit(None).cast("double").alias("attack_type_prob"),
            )
            win = F.window("kafka_ts", WINDOW)
            out = (
                flagged.unionByName(rest)
                .coalesce(OUT_PARTITIONS)
                .withColumn("y_true", truth)
                .withColumn("threshold", F.lit(thr))
                .withColumn("scored_at", F.lit(now_ms))
                .withColumn("w_start", win["start"])
                .withColumn("w_end", win["end"])
            )

            # Đúng 1 job Spark: ghi cảnh báo/upload và trả về thống kê đã gom gọn cho từng phân vùng.
            groups = out.rdd.mapPartitions(_write_and_aggregate).collect()
            if not groups:
                return

            done_ms = int(time.time() * 1000)
            start_ms = int(t_start * 1000)
            ops, jobs = _aggregate_groups(groups, start_ms, done_ms)

            if ops:
                db.metrics.bulk_write(
                    [
                        UpdateOne({"window_start": k[0], "src": k[1]}, v, upsert=True)
                        for k, v in ops.items()
                    ],
                    ordered=False,
                )
            for job, (n_j, a_j) in jobs.items():
                db.upload_jobs.update_one(
                    {"_id": job},
                    {"$inc": {"scored": n_j, "alerts": a_j}, "$set": {"updated_at": done_ms}},
                )

            total_rows = sum(int(r["n"]) for r in groups)
            db.scorer_status.update_one(
                {"_id": "scorer"},
                {
                    "$set": {
                        "last_batch": batch_id,
                        "last_batch_rows": total_rows,
                        "last_batch_at": done_ms,
                        "last_batch_s": round(time.time() - t_start, 3),
                        "threshold": thr,
                        "model": deploy.get("binary_algorithm_name"),
                    },
                    "$inc": {"total_rows": total_rows},
                },
                upsert=True,
            )
            print(
                f"[scorer] batch {batch_id}: {total_rows} rows, thr={thr:.3f}, "
                f"{time.time() - t_start:.2f}s",
                flush=True,
            )
        finally:
            scored.unpersist()

    return process


def main():
    """Khởi chạy job Spark Structured Streaming đọc từ Kafka và chấm điểm liên tục."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType
    from .spark_utils import get_spark

    models_dir = os.environ.get("MODELS_DIR", "/opt/ids/models")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "flows")
    ckpt = os.environ.get("CHECKPOINT_DIR", "/opt/ids/work/checkpoints/scorer")

    spark = get_spark(
        "ids-stream-scorer",
        os.environ.get("SPARK_MASTER"),
        shuffle_partitions=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8")),
    )
    deploy, bin_model, mc_model = build(spark, models_dir)
    db = mongo_db()
    ensure_indexes(db)
    cfg = dict(DEFAULT_CONFIG)
    cfg["threshold"] = deploy.get("default_threshold", 0.5)
    cfg["c_fn"] = float(deploy.get("default_ratio", 50))
    db.config.update_one({"_id": "runtime"}, {"$setOnInsert": cfg}, upsert=True)

    msg_schema = StructType(
        [
            StructField("uid", StringType()),
            StructField("src", StringType()),
            StructField("job", StringType()),
            StructField("row", LongType()),
            StructField("day", StringType()),
            StructField("ts", LongType()),
            StructField("label", StringType()),
            StructField("f", MapType(StringType(), StringType())),
        ]
    )
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        # Chỉ áp dụng cho lần chạy đầu (chưa có checkpoint): `earliest` để không bỏ sót luồng được
        # gửi vào Kafka khi web đã mở nhưng job này còn đang nạp mô hình.
        .option("startingOffsets", os.environ.get("STARTING_OFFSETS", "earliest"))
        .option("maxOffsetsPerTrigger", os.environ.get("MAX_OFFSETS_PER_TRIGGER", "20000"))
        .option("failOnDataLoss", "false")
        .load()
    )
    msgs = (
        raw.select(
            F.from_json(F.col("value").cast("string"), msg_schema).alias("m"),
            F.col("timestamp").alias("kafka_ts"),
        )
        .select("m.*", "kafka_ts")
        .filter(F.col("f").isNotNull())
    )
    feats = msgs.select(
        "*", *[F.col("f")[c].cast("double").alias(c) for c in deploy["features"]]
    )

    query = (
        feats.writeStream.foreachBatch(make_processor(deploy, bin_model, mc_model))
        .option("checkpointLocation", ckpt)
        .trigger(processingTime=os.environ.get("TRIGGER", "2 seconds"))
        .start()
    )
    print(
        f"[scorer] running: model={deploy.get('binary_algorithm_name')} "
        f"multiclass={'yes' if mc_model else 'no'} topic={topic}",
        flush=True,
    )
    query.awaitTermination()


if __name__ == "__main__":
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    # Gọi qua tên gói `ids.stream_scorer` để executor unpickle được hàm `_write_and_aggregate`.
    from ids.stream_scorer import main as _main

    _main()
