"""Phân tích bổ sung từ các file JSON kết quả có sẵn, không cần Spark, chỉ dùng thư viện chuẩn Python.

    python scripts/stat_tests.py --results results --out results/stat_tests.json

1. Kịch bản 2 (RQ2): chênh lệch chi phí giữa 4 mô hình có ý nghĩa thống kê không.
   Mỗi ngày giữ lại là một khối, giá trị là chi phí trên 1.000 luồng trung bình 3 seed.
   - Kiểm định Friedman: p theo xấp xỉ chi bình phương và theo hoán vị ngẫu nhiên.
   - Kiểm định Wilcoxon signed-rank hai phía, p chính xác: mô hình rẻ nhất so với từng mô hình còn lại
     (hiệu chỉnh Holm cho 3 phép so) và so với mốc "luôn cảnh báo".
   Chi phí theo ngày lệch rất mạnh nên không dùng ANOVA (cần giả định phân phối chuẩn).
2. Kịch bản 1 (RQ1): tách mức giảm PR-AUC và ROC-AUC. Lấy điểm của mô hình trên bản clean rồi cân lại
   số lượng từng nhãn theo tập test dedup. Đây là ước lượng: giả định phân bố điểm trong mỗi nhãn không đổi.
"""
from __future__ import annotations

import argparse
import json
import math
import random
from itertools import product
from pathlib import Path
from statistics import mean

MODELS = ("lr", "dt", "rf", "gbt")
RATIOS = ("10", "50", "100")
SEED_FILES = ("scenario2.json", "seeds/s7/scenario2.json", "seeds/s2024/scenario2.json")
TRUNCATED = ("2018-02-16", "2018-02-21")  # hai file bị cắt giờ, xem data_checks.json


def ranks(values: list[float]) -> list[float]:
    """Hạng từ 1, giá trị bằng nhau nhận hạng trung bình."""
    order = sorted(range(len(values)), key=values.__getitem__)
    out, i = [0.0] * len(values), 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        for k in order[i : j + 1]:
            out[k] = (i + j) / 2 + 1
        i = j + 1
    return out


def friedman_stat(rank_rows: list[list[float]]) -> float:
    """Thống kê Friedman có hiệu chỉnh hạng bằng nhau."""
    n, k = len(rank_rows), len(rank_rows[0])
    mid = (k + 1) / 2
    between = sum((sum(r[j] for r in rank_rows) - n * mid) ** 2 for j in range(k))
    within = sum((x - mid) ** 2 for r in rank_rows for x in r)
    return (k - 1) * between / within if within else 0.0


def chi2_sf_df3(x: float) -> float:
    """P(X > x) của phân phối chi bình phương 3 bậc tự do (4 mô hình)."""
    return math.erfc(math.sqrt(x / 2)) + math.sqrt(2 * x / math.pi) * math.exp(-x / 2)


def friedman(table: list[list[float]], permutations: int = 100_000, seed: int = 42) -> dict:
    rows = [ranks(r) for r in table]
    q, rng = friedman_stat(rows), random.Random(seed)
    shuffled, hits = [r[:] for r in rows], 0
    for _ in range(permutations):
        for r in shuffled:
            rng.shuffle(r)
        hits += friedman_stat(shuffled) >= q - 1e-9
    return {
        "statistic": round(q, 3),
        "p_chi2": round(chi2_sf_df3(q), 4),
        "p_permutation": round((hits + 1) / (permutations + 1), 4),
        "mean_ranks": {m: round(mean(r[j] for r in rows), 2) for j, m in enumerate(MODELS)},
    }


def wilcoxon(a: list[float], b: list[float]) -> dict:
    """Wilcoxon signed-rank hai phía, p chính xác bằng cách duyệt mọi dấu (2^n, n <= 10)."""
    d = [x - y for x, y in zip(a, b) if x != y]
    r = ranks([abs(x) for x in d])
    half = sum(r) / 2
    gap = abs(sum(w for w, x in zip(r, d) if x > 0) - half)
    hits = sum(abs(sum(w for w, s in zip(r, signs) if s) - half) >= gap - 1e-9 for signs in product((0, 1), repeat=len(d)))
    return {"n": len(d), "days_first_cheaper": sum(x < 0 for x in d), "p": hits / 2 ** len(d)}


def holm(p: list[float]) -> list[float]:
    out, worst = [0.0] * len(p), 0.0
    for step, i in enumerate(sorted(range(len(p)), key=p.__getitem__)):
        worst = max(worst, min(1.0, (len(p) - step) * p[i]))
        out[i] = worst
    return out


def scenario2(results: Path) -> dict:
    seeds = [json.loads((results / f).read_text(encoding="utf-8"))["folds"] for f in SEED_FILES]
    days = sorted(seeds[0])

    def cost(day: str, model: str, ratio: str) -> float:
        vals = []
        for s in seeds:
            o = s[day]["models"][model]["optimal"][ratio]
            vals.append(1000 * (o["fp"] + int(ratio) * o["fn"]) / (o["tp"] + o["fp"] + o["fn"] + o["tn"]))
        return mean(vals)

    def always_alert(day: str) -> float:
        o = seeds[0][day]["models"]["rf"]["optimal"]["50"]
        return 1000 * (o["fp"] + o["tn"]) / (o["tp"] + o["fp"] + o["fn"] + o["tn"])

    out = {}
    for name, used in (("10_days", days), ("8_days_without_truncated", [d for d in days if d not in TRUNCATED])):
        base = [always_alert(d) for d in used]
        for ratio in RATIOS:
            col = {m: [cost(d, m, ratio) for d in used] for m in MODELS}
            best = min(MODELS, key=lambda m: mean(col[m]))
            others = [m for m in MODELS if m != best]
            tests = [wilcoxon(col[best], col[m]) for m in others]
            adjusted = holm([t["p"] for t in tests])
            out.setdefault(name, {})[f"1:{ratio}"] = {
                "mean_cost_per_1k": {**{m: round(mean(col[m]), 1) for m in MODELS}, "always_alert": round(mean(base), 1)},
                "friedman": friedman([[col[m][i] for m in MODELS] for i in range(len(used))]),
                "cheapest": best,
                "wilcoxon_vs_cheapest": {
                    m: {**t, "p": round(t["p"], 4), "p_holm": round(p, 4)} for m, t, p in zip(others, tests, adjusted)
                },
                "wilcoxon_cheapest_vs_always_alert": {k: round(v, 4) for k, v in wilcoxon(col[best], base).items()},
            }
    return out


def pr_auc(pos: list[float], neg: list[float]) -> float:
    total, tp, fp, area, prev = sum(pos), 0.0, 0.0, 0.0, 0.0
    for p, n in zip(reversed(pos), reversed(neg)):
        tp, fp = tp + p, fp + n
        if tp + fp:
            area += (tp / total - prev) * tp / (tp + fp)
        prev = tp / total
    return area


def roc_auc(pos: list[float], neg: list[float]) -> float:
    p_all, n_all, tp, area = sum(pos), sum(neg), 0.0, 0.0
    for p, n in zip(reversed(pos), reversed(neg)):
        area += n / n_all * (tp + p / 2) / p_all
        tp += p
    return area


def scenario1(results: Path) -> dict:
    v = json.loads((results / "scenario1.json").read_text(encoding="utf-8"))["variants"]
    out = {}
    for m in MODELS:
        c, d = v["clean"]["models"][m], v["dedup"]["models"][m]
        cneg, dneg = c["curves"]["test"]["neg"], d["curves"]["test"]["neg"]
        neg = [x * sum(dneg) / sum(cneg) for x in cneg]
        pos = [0.0] * len(cneg)
        for label, h in c["test_label_hist"].items():
            w = sum(d["test_label_hist"][label]["n"]) / sum(h["n"])
            for b, n in zip(h["b"], h["n"]):
                pos[b] += n * w
        out[m] = {
            "pr_auc": {k: round(x, 4) for k, x in (("clean", c["test_pr_auc"]), ("clean_reweighted", pr_auc(pos, neg)), ("dedup", d["test_pr_auc"]))},
            "roc_auc": {k: round(x, 4) for k, x in (("clean", c["test_roc_auc"]), ("clean_reweighted", roc_auc(pos, neg)), ("dedup", d["test_roc_auc"]))},
        }
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    ap.add_argument("--out", default="results/stat_tests.json")
    a = ap.parse_args()
    out = {"scenario2_cost": scenario2(Path(a.results)), "scenario1_reweighted": scenario1(Path(a.results))}
    text = json.dumps(out, ensure_ascii=False, indent=1)
    Path(a.out).write_text(text + "\n", encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
