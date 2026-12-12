"""Kiểm thử đơn vị cho các hàm thuần Python: schema, evaluate, producer, stream_scorer."""
from __future__ import annotations

import json
import sys
import types
import unittest
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "web"))

from ids import evaluate as E  # noqa: E402
from ids import schema as S  # noqa: E402
from ids.stream_scorer import _safe_mongo_key  # noqa: E402


def _import_producer():
    """Nạp `app.producer` mà không cần cài thư viện C `confluent_kafka`."""
    if "confluent_kafka" not in sys.modules:
        stub = types.ModuleType("confluent_kafka")
        stub.Producer = object
        sys.modules["confluent_kafka"] = stub
    from app import producer as P

    return P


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
        }
        for raw, fam in expected.items():
            self.assertEqual(S.label_family(raw), fam, f"Sai họ cho nhãn {raw!r}")


class TestEvaluate(unittest.TestCase):
    def test_confusion_best_k_and_auc(self):
        pos = np.zeros(E.B, dtype=np.int64)
        neg = np.zeros(E.B, dtype=np.int64)
        # 20 âm ở bin 100 (p=0.10), 10 dương ở bin 800 (p=0.80) -> tách hoàn hảo
        neg[100] = 20
        pos[800] = 10
        curve = E.confusion_curve(pos, neg)

        self.assertEqual(curve["P"], 10)
        self.assertEqual(curve["N"], 20)
        self.assertAlmostEqual(E.pr_auc(curve), 1.0, places=6)
        self.assertAlmostEqual(E.roc_auc(curve), 1.0, places=6)

        # Mọi k trong [101, 800] đều cho chi phí = 0; tie-break chọn ngưỡng gần 0.5 nhất (500)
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


class TestProducerAndSanitizer(unittest.TestCase):
    def test_parse_upload_filters_empty_bad_and_repeated_headers(self):
        P = _import_producer()
        cols = ["Dst Port", "Timestamp"] + [c for c in S.RAW_COLUMNS if c not in ("Dst Port", "Timestamp")] + ["Label"]
        header_line = ",".join(cols)
        valid_row = ",".join(["80", "01/03/2018 10:00:00"] + ["1"] * (len(cols) - 3) + ["Benign"])
        csv_bytes = (
            "\ufeff"
            + "\n".join([
                header_line,
                valid_row,
                "",
                header_line,  # tiêu đề lặp giữa file
                "bad,short,row",
                valid_row,
            ])
            + "\n"
        ).encode("utf-8")

        header, rows, skipped, truncated = P.parse_upload(csv_bytes, max_rows=100)
        self.assertEqual(len(rows), 2)
        self.assertEqual(skipped, 3)
        self.assertFalse(truncated)
        self.assertIn("label", header)

    def test_parse_upload_rejects_missing_required_features(self):
        P = _import_producer()
        csv_bytes = b"protocol,flow_duration,Label\n6,100,Benign\n"
        with self.assertRaises(ValueError):
            P.parse_upload(csv_bytes, max_rows=10, required_features=["protocol", "tot_fwd_pkts"])

    def test_safe_mongo_key(self):
        self.assertEqual(_safe_mongo_key("SSH-Bruteforce"), "SSH-Bruteforce")
        self.assertNotIn(".", _safe_mongo_key("a.b"))
        self.assertNotIn("$", _safe_mongo_key("$where"))
        self.assertNotIn("\x00", _safe_mongo_key("bad\x00label"))
        self.assertEqual(_safe_mongo_key(""), "unknown")


if __name__ == "__main__":
    unittest.main()
