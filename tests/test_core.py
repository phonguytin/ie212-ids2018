"""Kiểm thử đơn vị cho schema, evaluate, producer, stream_scorer và web backend."""
from __future__ import annotations

import datetime
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "web"))

from ids import evaluate as E  # noqa: E402
from ids import schema as S  # noqa: E402
from ids.stream_scorer import _aggregate_groups, _safe_mongo_key  # noqa: E402
from ids.train import select_features  # noqa: E402


def _import_producer():
    """Nạp `app.producer` mà không cần thư viện C `confluent_kafka`."""
    if "confluent_kafka" not in sys.modules:
        stub = types.ModuleType("confluent_kafka")
        stub.Producer = object
        sys.modules["confluent_kafka"] = stub
    from app import producer as P

    return P


class _FakeProducer:
    def __init__(self):
        self.messages: list[bytes] = []
        self.flushed = False

    def produce(self, _topic: str, msg: bytes):
        self.messages.append(msg)

    def poll(self, _timeout: float):
        return 0

    def flush(self, _timeout: float = 30):
        self.flushed = True
        return 0


class TestSchema(unittest.TestCase):
    def test_canon(self):
        self.assertEqual(S.canon("Flow Byts/s"), "flow_byts_s")
        self.assertEqual(S.canon("  Dst Port "), "dst_port")
        self.assertEqual(S.canon("Down/Up Ratio"), "down_up_ratio")

    def test_day_from_filename(self):
        self.assertEqual(
            S.day_from_filename("Thuesday-20-02-2018_TrafficForML_CICFlowMeter.csv"),
            "2018-02-20",
        )
        with self.assertRaises(ValueError):
            S.day_from_filename("sample_upload_bot.csv")

    def test_label_family_all_15_labels(self):
        expected = {
            "Benign": "Benign",
            "": "Benign",
            None: "Benign",
            "FTP-BruteForce": "BruteForce",
            "SSH-Bruteforce": "BruteForce",
            "DoS attacks-GoldenEye": "DoS",
            "DoS attacks-Slowloris": "DoS",
            "DoS attacks-SlowHTTPTest": "DoS",
            "DoS attacks-Hulk": "DoS",
            "DDoS attacks-LOIC-HTTP": "DDoS",
            "DDOS attack-LOIC-UDP": "DDoS",
            "DDOS attack-HOIC": "DDoS",
            "Brute Force -Web": "WebAttack",
            "Brute Force -XSS": "WebAttack",
            "SQL Injection": "WebAttack",
            "Infilteration": "Infiltration",
            "Bot": "Bot",
            "UnknownAttack": "Other",
        }
        for raw, fam in expected.items():
            self.assertEqual(S.label_family(raw), fam, f"Sai họ cho nhãn {raw!r}")


class TestEvaluate(unittest.TestCase):
    def test_confusion_best_k_and_auc(self):
        pos = np.zeros(E.B, dtype=np.int64)
        neg = np.zeros(E.B, dtype=np.int64)
        neg[100] = 20
        pos[800] = 10
        curve = E.confusion_curve(pos, neg)

        self.assertEqual(curve["P"], 10)
        self.assertEqual(curve["N"], 20)
        self.assertAlmostEqual(E.pr_auc(curve), 1.0, places=6)
        self.assertAlmostEqual(E.roc_auc(curve), 1.0, places=6)

        k = E.best_k(curve, ratio=50)
        self.assertEqual(k, 500)
        m = E.metrics_at(curve, k)
        self.assertEqual((m["tp"], m["fp"], m["fn"], m["tn"]), (10, 0, 0, 20))
        self.assertEqual(m["cost"]["50"], 0)

    def test_summarize_per_attack_uses_matching_cost_ratio(self):
        val_hist = {
            "Benign": np.zeros(E.B, dtype=np.int64),
            "Bot": np.zeros(E.B, dtype=np.int64),
        }
        val_hist["Benign"][200] = 100
        val_hist["Bot"][100] = 5
        val_hist["Bot"][900] = 5

        test_hist = {
            "Benign": np.zeros(E.B, dtype=np.int64),
            "Bot": np.zeros(E.B, dtype=np.int64),
        }
        test_hist["Benign"][200] = 50
        test_hist["Bot"][100] = 3
        test_hist["Bot"][900] = 7

        rep = E.summarize(val_hist, test_hist, ratios=[10, 50, 100])
        pa = rep["per_attack"]["Bot"]
        self.assertEqual(pa["fn_cost@opt10"], pa["fn@opt10"] * 10)
        self.assertEqual(pa["fn_cost@opt50"], pa["fn@opt50"] * 50)
        self.assertEqual(pa["fn_cost@opt100"], pa["fn@opt100"] * 100)

    def test_deploy_json_thresholds_match_best_k(self):
        deploy_path = ROOT / "models" / "deploy.json"
        if not deploy_path.exists():
            self.skipTest("Không có models/deploy.json")
        d = json.loads(deploy_path.read_text(encoding="utf-8"))
        vh = d["val_hist"]
        curve = E.confusion_curve(np.array(vh["pos"]), np.array(vh["neg"]))
        for r_str, expected_thr in d["thresholds"].items():
            k = E.best_k(curve, float(r_str))
            self.assertAlmostEqual(k / E.B, expected_thr, places=6)


class TestProducerAndScorer(unittest.TestCase):
    def _sample_csv_bytes(self) -> bytes:
        cols = (
            ["Dst Port", "Timestamp"]
            + [c for c in S.RAW_COLUMNS if c not in ("Dst Port", "Timestamp")]
            + ["Label"]
        )
        header_line = ",".join(cols)
        valid_row = ",".join(["80", "01/03/2018 10:00:00"] + ["1"] * (len(cols) - 3) + ["Benign"])
        return (
            "\ufeff"
            + "\n".join(
                [
                    header_line,
                    valid_row,
                    "",
                    header_line,
                    "bad,short,row",
                    valid_row,
                ]
            )
            + "\n"
        ).encode("utf-8")

    def test_parse_upload_filters_empty_bad_and_repeated_headers(self):
        P = _import_producer()
        header, rows, skipped, truncated = P.parse_upload(self._sample_csv_bytes(), max_rows=100)
        self.assertEqual(len(rows), 2)
        self.assertEqual(skipped, 3)
        self.assertFalse(truncated)
        self.assertIn("label", header)

    def test_parse_upload_truncates_at_max_rows(self):
        P = _import_producer()
        _, rows, skipped, truncated = P.parse_upload(self._sample_csv_bytes(), max_rows=1)
        self.assertEqual(len(rows), 1)
        self.assertTrue(truncated)
        self.assertGreaterEqual(skipped, 0)

    def test_parse_upload_rejects_missing_required_features(self):
        P = _import_producer()
        csv_bytes = b"protocol,flow_duration,Label\n6,100,Benign\n"
        with self.assertRaises(ValueError):
            P.parse_upload(csv_bytes, max_rows=10, required_features=["protocol", "tot_fwd_pkts"])

    def test_replayer_handles_non_date_filename_and_limit(self):
        P = _import_producer()
        fake = _FakeProducer()
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "custom_flows.csv"
            p.write_bytes(self._sample_csv_bytes())
            replayer = P.Replayer()
            with mock.patch.object(P, "make_producer", return_value=fake):
                replayer.start(str(p), rate=1000, start_pct=0.0, limit=2)
                replayer.thread.join(timeout=5)
            self.assertFalse(replayer.state["running"])
            self.assertIsNone(replayer.state["error"])
            self.assertEqual(replayer.state["sent"], 2)
            self.assertEqual(len(fake.messages), 2)
            self.assertTrue(fake.flushed)
            first = json.loads(fake.messages[0].decode())
            self.assertIsNone(first["day"])
            self.assertEqual(first["src"], "replay")

    def test_safe_mongo_key(self):
        self.assertEqual(_safe_mongo_key("SSH-Bruteforce"), "SSH-Bruteforce")
        self.assertNotIn(".", _safe_mongo_key("a.b"))
        self.assertNotIn("$", _safe_mongo_key("$where"))
        self.assertNotIn("\x00", _safe_mongo_key("bad\x00label"))
        self.assertEqual(_safe_mongo_key(""), "unknown")

    def test_aggregate_groups_counts_and_missing_ts(self):
        t0 = datetime.datetime(2026, 12, 12, 10, 0, 0)
        t1 = datetime.datetime(2026, 12, 12, 10, 0, 10)
        groups = [
            {
                "w": {"start": t0, "end": t1},
                "src": "upload",
                "job": "abc123",
                "alert": True,
                "y_true": True,
                "attack_type": "Bot",
                "true_label": "Bot",
                "n": 3,
                "ts_n": 3,
                "ts_sum": 3000,
            },
            {
                "w": {"start": t0, "end": t1},
                "src": "upload",
                "job": "abc123",
                "alert": False,
                "y_true": False,
                "attack_type": None,
                "true_label": None,
                "n": 2,
                "ts_n": 0,  # thiếu ts không được cộng 56 năm vào latency_ms_sum
                "ts_sum": 0,
            },
        ]
        ops, jobs = _aggregate_groups(groups, start_ms=1500, done_ms=2000)
        inc = ops[(t0, "upload")]["$inc"]
        self.assertEqual(inc["n"], 5)
        self.assertEqual(inc["alerts"], 3)
        self.assertEqual(inc["tp"], 3)
        self.assertEqual(inc["tn"], 2)
        self.assertEqual(inc["fp"], 0)
        self.assertEqual(inc["fn"], 0)
        self.assertEqual(inc["latency_ms_sum"], 3 * 2000 - 3000)
        self.assertEqual(inc["queue_ms_sum"], 3 * 1500 - 3000)
        self.assertEqual(inc["batch_ms_sum"], 5 * 500)
        self.assertEqual(inc["by_type.Bot"], 3)
        self.assertEqual(inc["by_label.Bot"], 3)
        self.assertEqual(jobs["abc123"], [5, 3])


class TestFeatureSelection(unittest.TestCase):
    def test_select_features_default_keeps_all(self):
        deploy = json.loads((ROOT / "models" / "deploy.json").read_text(encoding="utf-8"))
        feats = deploy["features"]
        kept, dropped = select_features(feats, None)
        self.assertEqual(kept, feats)
        self.assertEqual(dropped, [])
        self.assertEqual(len(kept), 69)

    def test_select_features_drops_tcp_shortcut_columns(self):
        deploy = json.loads((ROOT / "models" / "deploy.json").read_text(encoding="utf-8"))
        feats = deploy["features"]
        to_drop = [
            "init_fwd_win_byts",
            "tot_fwd_pkts",
            "fwd_header_len",
            "fwd_seg_size_min",
            "subflow_fwd_pkts",
            "init_fwd_win_byts",  # trùng lặp phải tự khử
        ]
        kept, dropped = select_features(feats, to_drop)
        self.assertEqual(len(dropped), 5)
        self.assertEqual(len(kept), 64)
        for col in dropped:
            self.assertNotIn(col, kept)

    def test_select_features_rejects_unknown_or_empty(self):
        with self.assertRaises(ValueError):
            select_features(["a", "b"], ["c"])
        with self.assertRaises(ValueError):
            select_features(["a", "b"], ["a", "b"])


if __name__ == "__main__":
    unittest.main()
