"""Summarise a streaming run from MongoDB (metrics windows written by ids.stream_scorer).

Run inside the api container (it has pymongo), counting only windows after a start time:
    Get-Content scripts/stream_report.py | docker compose exec -T api python - --since 2026-12-02T04:30:00
"""
import argparse
import json
import os
from datetime import datetime, timezone

from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--since", required=True, help="UTC time, e.g. 2026-12-02T04:30:00")
ap.add_argument("--src", default="replay")
a = ap.parse_args()
since = datetime.fromisoformat(a.since).replace(tzinfo=None)

db = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongo:27017"))["ids"]
docs = list(db.metrics.find({"src": a.src, "window_start": {"$gte": since}}).sort("window_start", 1))
keys = ("n", "alerts", "tp", "fp", "fn", "tn", "labeled", "latency_ms_sum", "queue_ms_sum", "batch_ms_sum")
t = {k: sum(d.get(k, 0) for d in docs) for k in keys}
by_label = {}
for d in docs:
    for k, v in (d.get("by_label") or {}).items():
        by_label[k] = by_label.get(k, 0) + v
n = t["n"] or 1
span = (docs[-1]["window_end"] - docs[0]["window_start"]).total_seconds() if docs else 0
cfg = db.config.find_one({"_id": "runtime"}) or {}
st = db.scorer_status.find_one({"_id": "scorer"}) or {}
print(json.dumps({
    "windows": len(docs), "flows": t["n"], "alerts": t["alerts"],
    "tp": t["tp"], "fp": t["fp"], "fn": t["fn"], "tn": t["tn"],
    "attack_flows_by_label": by_label,
    "recall": t["tp"] / (t["tp"] + t["fn"]) if t["tp"] + t["fn"] else None,
    "fpr": t["fp"] / (t["fp"] + t["tn"]) if t["fp"] + t["tn"] else None,
    "precision": t["tp"] / (t["tp"] + t["fp"]) if t["tp"] + t["fp"] else None,
    "avg_latency_s": t["latency_ms_sum"] / n / 1000,
    "avg_queue_s": t["queue_ms_sum"] / n / 1000,
    "avg_batch_s": t["batch_ms_sum"] / n / 1000,
    "flows_per_s_observed": t["n"] / span if span else None,
    "threshold": cfg.get("threshold"), "model": st.get("model"),
    "last_batch_s": st.get("last_batch_s"),
}, indent=2, ensure_ascii=False, default=str))
