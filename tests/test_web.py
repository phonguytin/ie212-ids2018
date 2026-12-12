"""Kiểm thử đơn vị cho tầng web FastAPI (`web/app/main.py`), chạy không cần numpy/Spark."""
from __future__ import annotations

import datetime
import json
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "web"))


class _FakeCursor(list):
    def sort(self, key, direction=1):
        return _FakeCursor(sorted(self, key=lambda d: d.get(key), reverse=(direction < 0)))


class _FakeCollection:
    def __init__(self, docs=None):
        self.docs = list(docs or [])

    def find(self, query=None, _proj=None):
        query = query or {}
        out = [d for d in self.docs if all(d.get(k) == v for k, v in query.items())]
        return _FakeCursor(out)

    def find_one(self, query):
        for d in self.docs:
            if all(d.get(k) == v for k, v in query.items()):
                return dict(d)
        return None


class TestWebMain(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from app import main as M  # noqa: PLC0415
        except ImportError as exc:
            raise unittest.SkipTest(f"Thiếu thư viện web: {exc}") from None
        cls.M = M

    def test_optimal_threshold_matches_deploy_json(self):
        deploy_path = ROOT / "models" / "deploy.json"
        if not deploy_path.exists():
            self.skipTest("Không có models/deploy.json")
        d = json.loads(deploy_path.read_text(encoding="utf-8"))
        with mock.patch.object(self.M, "MODELS_DIR", ROOT / "models"):
            for r_str, expected in d["thresholds"].items():
                got = self.M.optimal_threshold(float(r_str))
                self.assertAlmostEqual(got, expected, places=6)

    def test_pydantic_validation_bounds(self):
        from pydantic import ValidationError

        ok = self.M.ConfigUpdate(c_fp=1.0, c_fn=50.0, threshold=0.13)
        self.assertEqual(ok.threshold, 0.13)
        with self.assertRaises(ValidationError):
            self.M.ConfigUpdate(c_fp=0.0)
        with self.assertRaises(ValidationError):
            self.M.ConfigUpdate(threshold=1.5)
        with self.assertRaises(ValidationError):
            self.M.ReplayStart(file="test.csv", start_pct=100.0)

    def test_overview_all_merges_duplicate_window_timestamps(self):
        t0 = datetime.datetime(2026, 12, 12, 10, 0, 0)
        t1 = datetime.datetime(2026, 12, 12, 10, 0, 10)
        fake_db = mock.MagicMock()
        fake_db.config = _FakeCollection(
            [{"_id": "runtime", "threshold": 0.13, "c_fp": 1.0, "c_fn": 50.0}]
        )
        fake_db.metrics = _FakeCollection(
            [
                {
                    "window_start": t0,
                    "src": "replay",
                    "n": 100,
                    "alerts": 20,
                    "tp": 15,
                    "fp": 5,
                    "fn": 1,
                    "tn": 79,
                    "labeled": 100,
                    "latency_ms_sum": 100000,
                    "queue_ms_sum": 40000,
                    "batch_ms_sum": 60000,
                    "by_type": {"Bot": 20},
                    "by_label": {"Bot": 16},
                },
                {
                    "window_start": t0,
                    "src": "upload",
                    "n": 50,
                    "alerts": 10,
                    "tp": 8,
                    "fp": 2,
                    "fn": 0,
                    "tn": 40,
                    "labeled": 50,
                    "latency_ms_sum": 50000,
                    "queue_ms_sum": 20000,
                    "batch_ms_sum": 30000,
                    "by_type": {"Bot": 10},
                    "by_label": {"Bot": 8},
                },
                {
                    "window_start": t1,
                    "src": "replay",
                    "n": 30,
                    "alerts": 5,
                    "tp": 4,
                    "fp": 1,
                    "fn": 0,
                    "tn": 25,
                    "labeled": 30,
                    "latency_ms_sum": 30000,
                    "queue_ms_sum": 10000,
                    "batch_ms_sum": 20000,
                    "by_type": {"DoS": 5},
                    "by_label": {"DoS": 4},
                },
            ]
        )
        with mock.patch.object(self.M, "DB", fake_db):
            res = self.M.overview(src="all", windows=90)
        self.assertEqual(res["totals"]["n"], 180)
        self.assertEqual(res["totals"]["alerts"], 35)
        self.assertEqual(len(res["windows"]), 2)
        self.assertEqual(res["windows"][0]["n"], 150)
        self.assertEqual(res["windows"][1]["n"], 30)
        self.assertEqual(res["by_type"]["Bot"], 30)
        self.assertEqual(res["by_type"]["DoS"], 5)


if __name__ == "__main__":
    unittest.main()
