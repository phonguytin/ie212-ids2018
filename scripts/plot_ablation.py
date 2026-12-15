"""Vẽ biểu đồ đối chứng bỏ 5 đặc trưng TCP (kịch bản 2) từ `results/ablation_no_tcp/summary.json`.

    python scripts/plot_ablation.py --summary results/ablation_no_tcp/summary.json \
        --out results/figures/s2_ablation_no_tcp.png

Bên trái: Recall@1:50 (trung bình 3 seed) của 4 ngày tiêu biểu trước và sau khi bỏ 5 cột; khi một seed lệch
hẳn so với hai seed còn lại, giá trị của seed đó được ghi dọc trong cột.
Bên phải: chi phí trung bình 10 ngày trên 1.000 luồng ở tỷ lệ 1:50, kèm p-value Wilcoxon đã hiệu chỉnh Holm.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

MODELS = ("lr", "dt", "rf", "gbt")
LABELS = ("LR", "DT", "RF", "GBT")
DAYS = (
    ("2018-02-14", "14/02 · BruteForce (chưa thấy)"),
    ("2018-02-20", "20/02 · DDoS LOIC-HTTP"),
    ("2018-02-21", "21/02 · DDoS HOIC"),
    ("2018-03-02", "02/03 · Bot (chưa thấy)"),
)
GREY, TEAL, RED, BLUE, NAVY = "#64748b", "#0f766e", "#dc2626", "#2563eb", "#1e3a8a"


def vn(x: float, nd: int = 0) -> str:
    """Định dạng số kiểu Việt Nam: dấu chấm ngăn nghìn, dấu phẩy thập phân."""
    s = f"{x:,.{nd}f}"
    return s.replace(",", "_").replace(".", ",").replace("_", ".")


def _style(ax):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#cbd5e1")
    ax.yaxis.grid(True, linestyle=":", color="#cbd5e1")
    ax.set_axisbelow(True)


def plot(summary: dict, out: Path) -> None:
    fig = plt.figure(figsize=(13.6, 5.8), dpi=200)
    gs = fig.add_gridspec(2, 3, width_ratios=(1, 1, 1.45), wspace=0.32, hspace=0.42)
    w = 0.36
    x = range(len(MODELS))

    for i, (day, title) in enumerate(DAYS):
        ax = fig.add_subplot(gs[i // 2, i % 2])
        info = summary["per_day_1_50"][day]["models"]
        base = [info[m]["base_recall_50_mean"] for m in MODELS]
        drop = [info[m]["drop5_recall_50_mean"] for m in MODELS]
        colors = [RED if d < b - 0.01 else TEAL for b, d in zip(base, drop)]
        ax.bar([k - w / 2 for k in x], base, w, color=GREY)
        ax.bar([k + w / 2 for k in x], drop, w, color=colors)
        # Cột trung bình che một seed lệch hẳn (spread > 0,4): ghi seed thấp nhất vào trong cột
        for k, m in enumerate(MODELS):
            seeds = info[m]["per_seed"]
            for off, key, h in ((-w / 2, "base_recall_50", base[k]), (w / 2, "drop5_recall_50", drop[k])):
                vals = {s: v[key] for s, v in seeds.items()}
                lo = min(vals, key=vals.get)
                if h > 0.45 and max(vals.values()) - vals[lo] > 0.4:
                    ax.text(k + off, h / 2, f"seed {lo}: {vn(vals[lo], 2)}", rotation=90, ha="center",
                            va="center", fontsize=6.5, color="white")
        for k, (b, d) in enumerate(zip(base, drop)):
            if abs(d - b) >= 0.05 and d > 0.05:
                ax.text(k + w / 2, d + 0.03, vn(d, 2), ha="center", va="bottom", fontsize=8, fontweight="bold")
        if day == "2018-02-14":
            b, d = base[3], drop[3]
            ax.annotate(
                f"{vn(b, 3)} → {vn(d, 3)}",
                xy=(3 + w / 2, 0.02), xytext=(2.25, 0.72),
                color="#b91c1c", fontsize=9, fontweight="bold", ha="center",
                arrowprops=dict(arrowstyle="->", color="#b91c1c", lw=1.4),
            )
        ax.set_title(title, fontsize=10, fontweight="bold")
        ax.set_xticks(list(x), LABELS)
        ax.set_ylim(0, 1.18)
        ax.set_yticks([0, 0.5, 1.0], ["0", "0,5", "1,0"])
        if i % 2 == 0:
            ax.set_ylabel("Recall@1:50")
        _style(ax)

    ov = summary["overall"]["10_days"]["1:50"]
    ax = fig.add_subplot(gs[:, 2])
    base = [ov["base_mean_cost_1k"][m] for m in MODELS]
    drop = [ov["drop5_mean_cost_1k"][m] for m in MODELS]
    ax.bar([k - w / 2 for k in x], base, w, color=GREY, label="69 đặc trưng (gốc)")
    ax.bar([k + w / 2 for k in x], drop, w, color=BLUE, label="64 đặc trưng (bỏ 5 cột TCP)")
    top = max(base + drop)
    for k, (b, d) in enumerate(zip(base, drop)):
        ax.text(k - w / 2, b + top * 0.02, vn(b), ha="center", fontsize=8, color="#334155")
        ax.text(k + w / 2, d + top * 0.02, vn(d), ha="center", fontsize=8, color=NAVY, fontweight="bold")
    aa = ov["always_alert_mean_1k"]
    ax.axhline(aa, color=RED, linestyle="--", lw=1.4, label=f"Luôn cảnh báo ({vn(aa, 1)})")

    pct, wil = ov["pct_change_mean_1k"], ov["wilcoxon_drop5_vs_base"]
    note = "  ·  ".join(f"{lab} {pct[m]:+.1f}%".replace(".", ",").replace("-", "−") for m, lab in zip(MODELS, LABELS))
    holm = ", ".join(f"{lab} {vn(wil[m]['p_holm'], 2)}" for m, lab in zip(MODELS, LABELS))
    ax.text(
        0.5, 0.90, f"{note}\nWilcoxon, hiệu chỉnh Holm: {holm}\n(không mô hình nào khác biệt có ý nghĩa ở 1:50)",
        transform=ax.transAxes, ha="center", va="center", fontsize=8, color=NAVY,
        bbox=dict(boxstyle="round,pad=0.4", fc="#eff6ff", ec="#93c5fd"),
    )
    ax.set_title("Chi phí trung bình 10 ngày (3 seed · tỷ lệ 1:50)", fontsize=11, fontweight="bold")
    ax.set_ylabel("Chi phí TB / 1.000 luồng (tỷ lệ 1:50)")
    ax.set_xticks(list(x), LABELS)
    ax.set_ylim(0, top * 1.6)
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: vn(v)))
    ax.legend(loc="upper left", bbox_to_anchor=(0.0, 0.83), frameon=False, fontsize=9)
    _style(ax)

    handles = [
        matplotlib.patches.Patch(color=GREY, label="69 đặc trưng (gốc)"),
        matplotlib.patches.Patch(color=TEAL, label="64 đặc trưng (bỏ 5 TCP · tăng/giữ)"),
        matplotlib.patches.Patch(color=RED, label="64 đặc trưng (bỏ 5 TCP · sụt giảm)"),
    ]
    fig.legend(handles=handles, loc="upper left", ncol=3, frameon=False, fontsize=9, bbox_to_anchor=(0.04, 1.0))
    fig.subplots_adjust(left=0.06, right=0.99, top=0.86, bottom=0.07)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out)
    plt.close(fig)
    print(f"wrote {out}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--summary", default="results/ablation_no_tcp/summary.json")
    ap.add_argument("--out", default="results/figures/s2_ablation_no_tcp.png")
    a = ap.parse_args()
    plot(json.loads(Path(a.summary).read_text(encoding="utf-8")), Path(a.out))


if __name__ == "__main__":
    main()
