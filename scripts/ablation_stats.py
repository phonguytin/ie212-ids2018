"""Tổng hợp và kiểm định thống kê thí nghiệm đối chứng bỏ 5 đặc trưng TCP (kịch bản 2).

    python scripts/ablation_stats.py --results results --out results/ablation_no_tcp/summary.json

So cặp trên cùng bộ Parquet Colab và đúng cùng tập chia train/val/test qua 3 seed (42, 7, 2024):
- Mốc 69 đặc trưng (`base`): `scenario2.json` (s42), `ablation_no_tcp/base_s7`, `ablation_no_tcp/base_s2024`
- Bỏ 5 đặc trưng TCP (`drop5`, 64 đặc trưng): `ablation_no_tcp/drop5_s42`, `drop5_s7`, `drop5_s2024`
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from statistics import mean, stdev

sys.path.insert(0, str(Path(__file__).resolve().parent))
from stat_tests import MODELS, RATIOS, TRUNCATED, friedman, holm, wilcoxon  # noqa: E402

SEEDS = (42, 7, 2024)
BASE_PATHS = {
    42: "scenario2.json",
    7: "ablation_no_tcp/base_s7/scenario2.json",
    2024: "ablation_no_tcp/base_s2024/scenario2.json",
}
DROP_PATHS = {
    42: "ablation_no_tcp/drop5_s42/scenario2.json",
    7: "ablation_no_tcp/drop5_s7/scenario2.json",
    2024: "ablation_no_tcp/drop5_s2024/scenario2.json",
}


def _cost_1k(opt: dict, ratio: str) -> float:
    n = opt["tp"] + opt["fp"] + opt["fn"] + opt["tn"]
    return 1000.0 * (opt["fp"] + int(ratio) * opt["fn"]) / n


def _always_alert_1k(fold: dict) -> float:
    o = fold["models"]["rf"]["optimal"]["50"]
    n = o["tp"] + o["fp"] + o["fn"] + o["tn"]
    return 1000.0 * (o["fp"] + o["tn"]) / n


def analyze(results: Path) -> dict:
    base = {s: json.loads((results / BASE_PATHS[s]).read_text(encoding="utf-8")) for s in SEEDS}
    drop = {s: json.loads((results / DROP_PATHS[s]).read_text(encoding="utf-8")) for s in SEEDS}
    days = sorted(base[42]["folds"])

    # Kiểm tra khớp 100% kích thước train/val/test ở từng seed và từng ngày
    sizes_match = True
    mismatches = []
    for s in SEEDS:
        for d in days:
            bs = base[s]["folds"][d]["sizes"]
            ds = drop[s]["folds"][d]["sizes"]
            if bs != ds:
                sizes_match = False
                mismatches.append({"seed": s, "day": d, "base": bs, "drop5": ds})

    dropped_features = drop[42].get("dropped_features", [])

    # Chi tiết từng ngày (trung bình & độ lệch chuẩn 3 seed) tại tỷ lệ 1:50
    per_day = {}
    for d in days:
        day_out = {"unseen_families": base[42]["folds"][d].get("unseen_attack_families", []), "models": {}}
        for m in MODELS:
            b_pr = [base[s]["folds"][d]["models"][m]["test_pr_auc"] for s in SEEDS]
            d_pr = [drop[s]["folds"][d]["models"][m]["test_pr_auc"] for s in SEEDS]
            b_rec = [base[s]["folds"][d]["models"][m]["optimal"]["50"]["recall"] for s in SEEDS]
            d_rec = [drop[s]["folds"][d]["models"][m]["optimal"]["50"]["recall"] for s in SEEDS]
            b_fpr = [base[s]["folds"][d]["models"][m]["optimal"]["50"]["fpr"] for s in SEEDS]
            d_fpr = [drop[s]["folds"][d]["models"][m]["optimal"]["50"]["fpr"] for s in SEEDS]
            b_c1k = [_cost_1k(base[s]["folds"][d]["models"][m]["optimal"]["50"], "50") for s in SEEDS]
            d_c1k = [_cost_1k(drop[s]["folds"][d]["models"][m]["optimal"]["50"], "50") for s in SEEDS]
            b_raw = [base[s]["folds"][d]["models"][m]["optimal"]["50"]["cost"]["50"] for s in SEEDS]
            d_raw = [drop[s]["folds"][d]["models"][m]["optimal"]["50"]["cost"]["50"] for s in SEEDS]
            day_out["models"][m] = {
                "base_pr_auc_mean": round(mean(b_pr), 4),
                "drop5_pr_auc_mean": round(mean(d_pr), 4),
                "base_recall_50_mean": round(mean(b_rec), 4),
                "base_recall_50_std": round(stdev(b_rec), 4),
                "drop5_recall_50_mean": round(mean(d_rec), 4),
                "drop5_recall_50_std": round(stdev(d_rec), 4),
                "base_fpr_50_mean": round(mean(b_fpr), 4),
                "drop5_fpr_50_mean": round(mean(d_fpr), 4),
                "base_cost1k_50_mean": round(mean(b_c1k), 1),
                "drop5_cost1k_50_mean": round(mean(d_c1k), 1),
                "base_cost_50_mean": round(mean(b_raw), 0),
                "drop5_cost_50_mean": round(mean(d_raw), 0),
                "per_seed": {
                    str(s): {
                        "base_pr_auc": round(b_pr[i], 4),
                        "drop5_pr_auc": round(d_pr[i], 4),
                        "base_recall_50": round(b_rec[i], 4),
                        "drop5_recall_50": round(d_rec[i], 4),
                        "base_cost1k_50": round(b_c1k[i], 1),
                        "drop5_cost1k_50": round(d_c1k[i], 1),
                    }
                    for i, s in enumerate(SEEDS)
                },
            }
        per_day[d] = day_out

    # Tiêu chí quyết định đặt trước cho GBT ngày 2018-02-14
    gbt_14 = per_day["2018-02-14"]["models"]["gbt"]["per_seed"]
    gbt_14_recalls = [gbt_14[str(s)]["drop5_recall_50"] for s in SEEDS]
    if all(r < 0.5 for r in gbt_14_recalls):
        verdict = "shortcut_dependent"
    elif all(r >= 0.9 for r in gbt_14_recalls):
        verdict = "independent"
    else:
        verdict = "partial"

    # Tổng hợp 10 ngày & 8 ngày (bỏ 2 ngày cắt giờ) + kiểm định Wilcoxon có cặp & Friedman
    overall = {}
    for scope, used_days in (
        ("10_days", days),
        ("8_days_without_truncated", [d for d in days if d not in TRUNCATED]),
    ):
        always = [_always_alert_1k(base[42]["folds"][d]) for d in used_days]
        overall[scope] = {}
        for ratio in RATIOS:
            b_col = {
                m: [mean(_cost_1k(base[s]["folds"][d]["models"][m]["optimal"][ratio], ratio) for s in SEEDS) for d in used_days]
                for m in MODELS
            }
            d_col = {
                m: [mean(_cost_1k(drop[s]["folds"][d]["models"][m]["optimal"][ratio], ratio) for s in SEEDS) for d in used_days]
                for m in MODELS
            }
            # Wilcoxon có cặp: drop5 vs base cho từng mô hình (days_first_cheaper = số ngày drop5 rẻ hơn base)
            w_tests = [wilcoxon(d_col[m], b_col[m]) for m in MODELS]
            w_holm = holm([t["p"] for t in w_tests])

            # Tổng chi phí thô trung bình 3 seed (cộng 10 ngày)
            b_tot = {
                m: round(mean(sum(base[s]["folds"][d]["models"][m]["optimal"][ratio]["cost"][ratio] for d in used_days) for s in SEEDS), 0)
                for m in MODELS
            }
            d_tot = {
                m: round(mean(sum(drop[s]["folds"][d]["models"][m]["optimal"][ratio]["cost"][ratio] for d in used_days) for s in SEEDS), 0)
                for m in MODELS
            }

            overall[scope][f"1:{ratio}"] = {
                "always_alert_mean_1k": round(mean(always), 1),
                "base_mean_cost_1k": {m: round(mean(b_col[m]), 1) for m in MODELS},
                "drop5_mean_cost_1k": {m: round(mean(d_col[m]), 1) for m in MODELS},
                "pct_change_mean_1k": {
                    m: round(100.0 * (mean(d_col[m]) - mean(b_col[m])) / mean(b_col[m]), 1) for m in MODELS
                },
                "base_total_cost_raw_mean": b_tot,
                "drop5_total_cost_raw_mean": d_tot,
                "pct_change_total_raw": {
                    m: round(100.0 * (d_tot[m] - b_tot[m]) / b_tot[m], 1) for m in MODELS
                },
                "wilcoxon_drop5_vs_base": {
                    m: {
                        "n": t["n"],
                        "days_drop5_cheaper": t["days_first_cheaper"],
                        "p": round(t["p"], 4),
                        "p_holm": round(ph, 4),
                    }
                    for m, t, ph in zip(MODELS, w_tests, w_holm)
                },
                "friedman_base": friedman([[b_col[m][i] for m in MODELS] for i in range(len(used_days))]),
                "friedman_drop5": friedman([[d_col[m][i] for m in MODELS] for i in range(len(used_days))]),
                "cheapest_base": min(MODELS, key=lambda m: mean(b_col[m])),
                "cheapest_drop5": min(MODELS, key=lambda m: mean(d_col[m])),
            }

    return {
        "seeds": list(SEEDS),
        "dropped_features": dropped_features,
        "sizes_match_all_30_folds": sizes_match,
        "size_mismatches": mismatches,
        "day_2018_02_14_gbt_verdict": verdict,
        "day_2018_02_14_gbt_recall_50_drop5": {str(s): gbt_14[str(s)]["drop5_recall_50"] for s in SEEDS},
        "overall": overall,
        "per_day_1_50": per_day,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="results")
    ap.add_argument("--out", default="results/ablation_no_tcp/summary.json")
    a = ap.parse_args()
    out = analyze(Path(a.results))
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    print(f"Sizes match all 30 folds: {out['sizes_match_all_30_folds']}")
    print(f"GBT 2018-02-14 verdict:   {out['day_2018_02_14_gbt_verdict']} | recalls={out['day_2018_02_14_gbt_recall_50_drop5']}")
    print("\n=== 10-DAY MEAN COST / 1K FLOWS (3 SEEDS) ===")
    for ratio in ("10", "50", "100"):
        key = f"1:{ratio}"
        r = out["overall"]["10_days"][key]
        print(f"\nRatio {key} (always_alert={r['always_alert_mean_1k']}, cheapest: {r['cheapest_base']} -> {r['cheapest_drop5']}):")
        for m in MODELS:
            w = r["wilcoxon_drop5_vs_base"][m]
            print(
                f"  {m:3s}: {r['base_mean_cost_1k'][m]:7.1f} -> {r['drop5_mean_cost_1k'][m]:7.1f} "
                f"({r['pct_change_mean_1k'][m]:+5.1f}%) | raw {r['pct_change_total_raw'][m]:+5.1f}% | "
                f"Wilcoxon drop5 cheaper {w['days_drop5_cheaper']}/{w['n']} days, p={w['p']:.4f} (Holm={w['p_holm']:.4f})"
            )
        print(f"  Friedman base:  Q={r['friedman_base']['statistic']} p_perm={r['friedman_base']['p_permutation']}")
        print(f"  Friedman drop5: Q={r['friedman_drop5']['statistic']} p_perm={r['friedman_drop5']['p_permutation']}")

    print("\n=== PER-DAY 1:50 COMPARISON (3-SEED MEAN: PR-AUC | RECALL | COST/1K) ===")
    for d, info in out["per_day_1_50"].items():
        print(f"\n{d} (unseen={info['unseen_families']}):")
        for m in MODELS:
            x = info["models"][m]
            print(
                f"  {m:3s}: PR {x['base_pr_auc_mean']:.3f}->{x['drop5_pr_auc_mean']:.3f} | "
                f"Rec {x['base_recall_50_mean']:.3f}->{x['drop5_recall_50_mean']:.3f} | "
                f"Cost/1k {x['base_cost1k_50_mean']:7.1f}->{x['drop5_cost1k_50_mean']:7.1f}"
            )


if __name__ == "__main__":
    main()
