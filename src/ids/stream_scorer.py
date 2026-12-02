"""Speed layer: Kafka -> Spark Structured Streaming -> MongoDB.

    spark-submit --master spark://spark-master:7077 /opt/ids/src/ids/stream_scorer.py

Message on topic `flows` (JSON, produced by the web app's replayer / upload endpoint):
    {"uid": "...", "src": "replay"|"upload", "job": "<upload job id>"|null, "row": 17,
     "day": "2018-02-14", "ts": <epoch ms when sent>, "label": "SSH-Bruteforce"|null,
     "f": {"flow_duration": "1234", "flow_byts_s": "Infinity", ...}}   # canonical names

Every micro-batch:
  1. reads the live config (threshold, c_FP, c_FN) from MongoDB -> threshold changes from the
     web page apply on the next batch, no restart
  2. scores with the saved binary PipelineModel (P(attack)) and the multiclass RF (attack type)
  3. writes alerts (p >= threshold)               -> ids.alerts          (from the executors)
     writes every scored row of uploaded files    -> ids.upload_results  (from the executors)
     upserts 10-second window counters per source -> ids.metrics  (n, alerts, TP/FP/FN/TN, ...)
"""
from __future__ import annotations

import os
import time
from pathlib import Path

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
MONGO_DB = os.environ.get("MONGO_DB", "ids")
WINDOW = os.environ.get("METRIC_WINDOW", "10 seconds")
# the union of alert / non-alert rows doubles the partition count; one task per core is enough
OUT_PARTITIONS = int(os.environ.get("SCORER_OUT_PARTITIONS", "4"))


def mongo_db():
    from pymongo import MongoClient
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)[MONGO_DB]


DEFAULT_CONFIG = {"_id": "runtime", "threshold": 0.5, "c_fp": 1.0, "c_fn": 50.0}


def ensure_indexes(db):
    from pymongo import ASCENDING, DESCENDING
    db.alerts.create_index([("scored_at", DESCENDING)])
    db.alerts.create_index([("attack_type", ASCENDING), ("scored_at", DESCENDING)])
    db.alerts.create_index([("src", ASCENDING), ("job", ASCENDING)])
    db.alerts.create_index("uid")
    db.metrics.create_index([("window_start", ASCENDING), ("src", ASCENDING)], unique=True)
    db.upload_results.create_index([("job", ASCENDING), ("row", ASCENDING)])


# --- executor-side writers ------------------------------------------------------------

_DB = None


def _cached_db():
    """One MongoClient per Python worker, reused across partitions and micro-batches
    (Spark reuses Python workers), instead of a new connection pool per partition."""
    global _DB
    if _DB is None:
        _DB = mongo_db()
    return _DB


ALERT_FIELDS = ("uid", "src", "job", "row", "day", "ts", "label", "p_attack", "threshold",
                "scored_at", "attack_type", "y_true")
UPLOAD_FIELDS = ("job", "row", "uid", "p_attack", "alert", "label", "attack_type", "scored_at")


def _write_rows(rows):
    """Single pass over a partition: alerts -> ids.alerts, uploaded rows -> ids.upload_results."""
    alerts, uploads = [], []

    def flush(coll, docs):
        if docs:
            _cached_db()[coll].insert_many(docs, ordered=False)
            docs.clear()

    for r in rows:
        d = r.asDict(recursive=True)
        if d["alert"]:
            a = {k: d[k] for k in ALERT_FIELDS}
            a["features"] = d["f"] or {}
            alerts.append(a)
            if len(alerts) >= 1000:
                flush("alerts", alerts)
        if d["src"] == "upload":
            uploads.append({k: d[k] for k in UPLOAD_FIELDS})
            if len(uploads) >= 2000:
                flush("upload_results", uploads)
    flush("alerts", alerts)
    flush("upload_results", uploads)


# --- driver ---------------------------------------------------------------------------

def build(spark, models_dir: str):
    from pyspark.ml import PipelineModel
    from .spark_utils import read_json

    deploy = read_json(Path(models_dir) / "deploy.json")
    bin_model = PipelineModel.load(str(Path(models_dir) / deploy.get("binary_model", "binary")))
    mc_model = None
    if deploy.get("multiclass_model") and (Path(models_dir) / deploy["multiclass_model"]).exists():
        mc_model = PipelineModel.load(str(Path(models_dir) / deploy["multiclass_model"]))
    return deploy, bin_model, mc_model


def make_processor(deploy, bin_model, mc_model):
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    families = deploy.get("families")
    fam_arr = F.array(*[F.lit(f) for f in families])
    K = len(families)

    db = mongo_db()            # driver-side client, reused by every micro-batch

    # Each Spark action is a separate job with its own scheduling and task-shipping cost
    # (the task closure carries the RF models), which dominated batch time when the batch ran
    # six of them. Now every micro-batch runs exactly two jobs:
    #   1. one pass over the scored rows that writes alerts and uploaded rows to MongoDB
    #   2. one small aggregation from which all window counters, per-type / per-label counts
    #      and upload-job progress are derived on the driver
    # and the multiclass RF only scores rows that raised an alert (attack type is only shown
    # for alerts), instead of every flow.
    def process(batch_df, batch_id):
        t_start = time.time()
        cfg = db.config.find_one({"_id": "runtime"}) or DEFAULT_CONFIG
        thr = float(cfg.get("threshold", 0.5))
        now_ms = int(time.time() * 1000)

        lab = F.lower(F.trim(F.col("label")))
        truth = F.when(F.col("label").isNull() | (lab == ""), F.lit(None)) \
                 .otherwise(lab != "benign")
        p = vector_to_array(F.col("bin_prob"))[1]
        scored = (bin_model.transform(batch_df)
                  .withColumn("p_attack", p)
                  .withColumn("alert", F.col("p_attack") >= F.lit(thr))
                  .persist())
        cols = ["uid", "src", "job", "row", "day", "ts", "label", "kafka_ts", "f", "p_attack",
                "alert"]
        flagged = scored.filter("alert")
        if mc_model is not None:
            # attack type = most probable *attack* family (ignore the Benign column)
            sl = F.slice(vector_to_array(F.col("mc_prob")), 2, K - 1)
            atype = F.element_at(fam_arr, F.array_position(sl, F.array_max(sl)).cast("int") + 1)
            flagged = mc_model.transform(flagged).select(*cols, atype.alias("attack_type"))
        else:
            flagged = flagged.select(*cols, F.lit("Attack").alias("attack_type"))
        rest = scored.filter(~F.col("alert")).select(*cols, F.lit(None).cast("string")
                                                     .alias("attack_type"))
        out = (flagged.unionByName(rest)
               .coalesce(OUT_PARTITIONS)
               .withColumn("y_true", truth)
               .withColumn("threshold", F.lit(thr))
               .withColumn("scored_at", F.lit(now_ms))
               .persist())

        # job 1: write alerts and uploaded rows in one pass
        out.foreachPartition(_write_rows)
        t_write = time.time()

        # job 2: one aggregation, everything else derived on the driver (result is tiny)
        w = F.window("kafka_ts", WINDOW)
        y = F.col("y_true")
        groups = (out.groupBy(w.alias("w"), "src", "job", "alert", "y_true",
                              F.col("attack_type"),
                              F.when(y, F.col("label")).alias("true_label"))
                  .agg(F.count("*").alias("n"), F.sum("ts").alias("ts_sum"))
                  .collect())
        # Latency is taken *after* the batch has been scored and its alerts written (Spark is
        # lazy: nothing ran before the first action above). end-to-end = done - sent;
        # queue = batch start - sent (time spent waiting in Kafka for the micro-batch).
        done_ms = int(time.time() * 1000)
        start_ms = int(t_start * 1000)
        from pymongo import UpdateOne
        ops, jobs = {}, {}
        for r in groups:
            key = (r["w"]["start"], r["src"])
            o = ops.setdefault(key, {"$inc": {}, "$set": {"window_end": r["w"]["end"]}})
            inc = o["$inc"]
            n_g, ts_sum, a, yt = int(r["n"]), int(r["ts_sum"] or 0), bool(r["alert"]), r["y_true"]

            def add(k, v):
                inc[k] = inc.get(k, 0) + v
            add("n", n_g)
            add("alerts", n_g if a else 0)
            if yt is not None:
                add("labeled", n_g)
                add({(True, True): "tp", (True, False): "fp",
                     (False, True): "fn", (False, False): "tn"}[(a, bool(yt))], n_g)
            add("latency_ms_sum", n_g * done_ms - ts_sum)
            add("queue_ms_sum", n_g * start_ms - ts_sum)
            add("batch_ms_sum", n_g * (done_ms - start_ms))
            if a:
                add(f"by_type.{r['attack_type']}", n_g)
            if r["true_label"]:
                add(f"by_label.{r['true_label'].replace('.', '_')}", n_g)
            if r["src"] == "upload" and r["job"]:
                j = jobs.setdefault(r["job"], [0, 0])
                j[0] += n_g
                j[1] += n_g if a else 0
        for o in ops.values():     # keep the counter fields present even when zero
            for k in ("alerts", "tp", "fp", "fn", "tn", "labeled"):
                o["$inc"].setdefault(k, 0)
        if ops:
            db.metrics.bulk_write([UpdateOne({"window_start": k[0], "src": k[1]}, v, upsert=True)
                                   for k, v in ops.items()], ordered=False)
        for job, (n_j, a_j) in jobs.items():
            db.upload_jobs.update_one({"_id": job},
                                      {"$inc": {"scored": n_j, "alerts": a_j},
                                       "$set": {"updated_at": now_ms}})
        n = sum(int(r["n"]) for r in groups)
        db.scorer_status.update_one({"_id": "scorer"}, {"$set": {
            "last_batch": batch_id, "last_batch_rows": n, "last_batch_at": now_ms,
            "last_batch_s": round(time.time() - t_start, 3), "threshold": thr,
            "model": deploy.get("binary_algorithm_name")},
            "$inc": {"total_rows": n}}, upsert=True)
        out.unpersist()
        scored.unpersist()
        if n:
            print(f"[scorer] batch {batch_id}: {n} rows, thr={thr:.3f}, "
                  f"{time.time() - t_start:.2f}s (write {t_write - t_start:.2f}s)", flush=True)

    return process


def main():
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, MapType, StringType, StructField, StructType
    from .spark_utils import get_spark

    models_dir = os.environ.get("MODELS_DIR", "/opt/ids/models")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    topic = os.environ.get("KAFKA_TOPIC", "flows")
    ckpt = os.environ.get("CHECKPOINT_DIR", "/opt/ids/work/checkpoints/scorer")

    spark = get_spark("ids-stream-scorer", os.environ.get("SPARK_MASTER"),
                      shuffle_partitions=int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8")))
    deploy, bin_model, mc_model = build(spark, models_dir)
    db = mongo_db()
    ensure_indexes(db)
    if not db.config.find_one({"_id": "runtime"}):
        cfg = dict(DEFAULT_CONFIG)
        cfg["threshold"] = deploy.get("default_threshold", 0.5)
        cfg["c_fn"] = float(deploy.get("default_ratio", 50))
        db.config.insert_one(cfg)

    schema = StructType([
        StructField("uid", StringType()), StructField("src", StringType()),
        StructField("job", StringType()), StructField("row", LongType()),
        StructField("day", StringType()), StructField("ts", LongType()),
        StructField("label", StringType()),
        StructField("f", MapType(StringType(), StringType()))])
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", os.environ.get("STARTING_OFFSETS", "latest"))
           .option("maxOffsetsPerTrigger", os.environ.get("MAX_OFFSETS_PER_TRIGGER", "20000"))
           .option("failOnDataLoss", "false")
           .load())
    msgs = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("m"),
                       F.col("timestamp").alias("kafka_ts"))
            .select("m.*", "kafka_ts")
            .filter(F.col("f").isNotNull()))
    feats = msgs.select("*", *[F.col("f")[c].cast("double").alias(c) for c in deploy["features"]])

    q = (feats.writeStream.foreachBatch(make_processor(deploy, bin_model, mc_model))
         .option("checkpointLocation", ckpt)
         .trigger(processingTime=os.environ.get("TRIGGER", "2 seconds"))
         .start())
    print(f"[scorer] running: model={deploy.get('binary_algorithm_name')} "
          f"multiclass={'yes' if mc_model else 'no'} topic={topic}", flush=True)
    q.awaitTermination()


if __name__ == "__main__":
    import sys
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from ids.stream_scorer import main as _main   # run as package so executors can unpickle
    _main()
