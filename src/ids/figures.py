"""Sinh toàn bộ biểu đồ PNG và bảng tổng hợp Markdown (`summary.md`) từ `results/*.json`.

    python -m ids.figures --results results   # -> results/figures/*.png, results/summary.md
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np

from . import evaluate as E
from .schema import MODEL_NAMES as MN
from .spark_utils import read_json


def _load(results: Path, name: str):
    """Đọc file JSON kết quả nếu tồn tại, ngược lại trả về None."""
    p = results / f"{name}.json"
    return read_json(p) if p.exists() else None


def _curves(m: dict):
    """Tái tạo đường cong TP/FP/FN/TN cho validation và test từ histogram đã lưu."""
    vc = E.confusion_curve(np.array(m["curves"]["val"]["pos"]), np.array(m["curves"]["val"]["neg"]))
    tc = E.confusion_curve(
        np.array(m["curves"]["test"]["pos"]), np.array(m["curves"]["test"]["neg"])
    )
    return vc, tc


def _save_fig(plt, fig_dir: Path, name: str):
    """Căn lề, lưu biểu đồ ra thư mục `figures/` và giải phóng bộ nhớ matplotlib."""
    plt.tight_layout()
    plt.savefig(fig_dir / name)
    plt.close()
    print(f"[ids] wrote {fig_dir / name}")


# --------------------------------------------------------------------------------------
# Mục 1: Chất lượng dữ liệu & kiểm chứng CSV gốc
# --------------------------------------------------------------------------------------


def _section_quality(res: Path, fig_dir: Path, md: list[str], plt):
    """Tạo bảng tổng quan làm sạch/khử trùng lặp và biểu đồ tỷ lệ trùng lặp theo nhãn."""
    q = _load(res, "quality_report")
    if not q:
        return
    d = q["duplicates"]
    raw = sum(f["rows"] for f in q["per_file_counts"])
    md += [
        "## 1. Chất lượng dữ liệu\n",
        "| Chỉ số | Giá trị |",
        "|---|---:|",
        f"| Dòng đọc từ CSV | {raw:,} |",
        f"| Dòng tiêu đề lặp | {sum(f['header_rows'] for f in q['per_file_counts']):,} |",
        f"| Dòng chứa NaN/Infinity | {sum(f['invalid_rows'] for f in q['per_file_counts']):,} |",
        f"| Dòng sạch | {d['rows_clean']:,} |",
        f"| Bản ghi trùng lặp bị loại | {d['duplicate_rows_removed']:,} ({d['duplicate_ratio']:.2%}) |",
        f"| Dòng sau khử trùng lặp | {d['rows_dedup']:,} |",
        f"| Vector đặc trưng trùng nhưng khác nhãn (dòng / nhóm) | {d['conflicting_label_rows']:,} / {d['conflicting_label_groups']:,} |",
        f"| Số đặc trưng dùng cho mô hình | {len(q['features'])} |",
        f"| Cột hằng số bị loại | {', '.join(q['constant_columns'])} |",
        "",
        "| Nhãn | Trước | Sau | % loại |",
        "|---|---:|---:|---:|",
    ]
    items = sorted(d["by_label"].items(), key=lambda x: -x[1]["before"])
    md += [
        f"| {k} | {v['before']:,} | {v['after']:,} | {v['removed_ratio']:.1%} |"
        for k, v in items
    ]
    md.append("")

    plt.figure(figsize=(7, 4))
    plt.barh(
        [k for k, _ in items][::-1],
        [v["removed_ratio"] * 100 for _, v in items][::-1],
        color="#d1495b",
    )
    plt.xlabel("% bản ghi trùng lặp bị loại")
    plt.title("Tỷ lệ trùng lặp theo nhãn")
    _save_fig(plt, fig_dir, "quality_duplicates.png")


def _section_data_checks(res: Path, fig_dir: Path, md: list[str], plt):
    """Tạo bảng đối chiếu độ phủ theo giờ, phân bố thời lượng luồng và heatmap theo giờ."""
    dc = _load(res, "data_checks")
    if not dc:
        return

    def h24(ts: str | None):
        # CSV ghi giờ kiểu 12 giờ mất AM/PM; ngày làm việc 08:00–17:59 nên 01–07 là buổi chiều.
        if not ts or ts.startswith("1970"):
            return None
        hh, mm = int(ts[11:13]), ts[14:16]
        return f"{hh + 12 if hh < 8 else hh:02d}:{mm}"

    def hours(d: dict, min_rows: int = 100) -> list[int]:
        return sorted(
            {
                int(k[-2:]) + (12 if int(k[-2:]) < 8 else 0)
                for k, v in d.items()
                if v >= min_rows and not k.startswith("01-0")
            }
        )

    def window(v: dict) -> str:
        # min/max timestamp chỉ chính xác khi nhãn nằm trọn trong buổi sáng hoặc buổi chiều.
        hs = hours(v["rows_per_hour"], 1)
        if hs and (hs[-1] < 13 or hs[0] >= 13):
            return f"{h24(v['ts_min'])}–{h24(v['ts_max'])}"
        return "giờ " + ", ".join(map(str, hs))

    md += [
        "### 1b. Kiểm chứng file CSV gốc\n",
        "Timestamp trong CSV ghi theo kiểu 12 giờ nhưng mất AM/PM (giá trị chỉ từ 01:00 đến 12:59), "
        "nên giờ 01–07 được hiểu là buổi chiều (13–19 giờ). Các dòng không sắp theo thời gian, "
        "nên không thể kết luận file bị cắt chỉ từ timestamp cuối; thay vào đó so độ phủ theo giờ và "
        "khoảng thời gian của từng tấn công với lịch chính thức của CIC.\n",
        "| Ngày | Số dòng | = giới hạn Excel | Giờ có dữ liệu (≥100 dòng) | Tấn công: trong dữ liệu / theo lịch |",
        "|---|---:|:---:|---|---|",
    ]
    for f in dc["files"]:
        att = [
            f"{lab} {window(v)} ({v['rows']:,})"
            for lab, v in f["labels"].items()
            if lab != "Benign"
        ]
        sched = "; ".join(f"{n} {s}–{e}" for n, s, e in f["schedule"])
        hs = hours(f["rows_per_hour"])
        md.append(
            f"| {f['day']} | {f['data_rows']:,} | {'có' if f['rows_equal_excel_limit'] else ''} | "
            f"{', '.join(map(str, hs))} | {'; '.join(att)} / {sched} |"
        )

    md += [
        "",
        "| Nhãn | Số dòng | <1 ms | 1 ms–0,1 s | 0,1–10 s | 10–119 s | 119–120 s |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    agg: dict[str, dict[str, int]] = {}
    for f in dc["files"]:
        for lab, buckets in f["flow_duration_buckets"].items():
            dst = agg.setdefault(lab, {})
            for k, v in buckets.items():
                dst[k] = dst.get(k, 0) + v

    groups = [
        ["<0", "<1ms"],
        ["1-10ms", "10-100ms"],
        ["0.1-1s", "1-10s"],
        ["10-60s", "60-119s"],
        ["119-120s", ">120s"],
    ]
    for lab, b in sorted(agg.items(), key=lambda x: -sum(x[1].values())):
        n = sum(b.values())
        cols = " | ".join(f"{sum(b.get(k, 0) for k in g) / n:.1%}" for g in groups)
        md.append(f"| {lab} | {n:,} | {cols} |")
    md.append("")

    days = [f["day"][5:] for f in dc["files"]]
    grid = np.zeros((len(days), 12))
    for i, f in enumerate(dc["files"]):
        for k, v in f["rows_per_hour"].items():
            if k.startswith("01-0"):
                continue
            hh = int(k[-2:]) + (12 if int(k[-2:]) < 8 else 0)
            if 8 <= hh <= 19:
                grid[i, hh - 8] += v
    grid = grid / grid.sum(axis=1, keepdims=True)

    plt.figure(figsize=(7, 3.6))
    plt.imshow(grid, aspect="auto", cmap="Blues")
    plt.yticks(range(len(days)), days)
    plt.xticks(range(12), [str(h) for h in range(8, 20)])
    plt.xlabel("Giờ trong ngày")
    plt.colorbar(label="Tỷ lệ dòng của ngày")
    plt.title("Phân bố dòng theo giờ (16/02 và 21/02 chỉ còn 1–2 giờ)")
    _save_fig(plt, fig_dir, "quality_rows_per_hour.png")


# --------------------------------------------------------------------------------------
# Mục 2: Kịch bản 1 (chia ngẫu nhiên phân tầng)
# --------------------------------------------------------------------------------------


def _section_scenario1(res: Path, fig_dir: Path, md: list[str], plt):
    """Tạo bảng so sánh 4 mô hình theo 3 tỷ lệ chi phí và 3 biểu đồ của kịch bản 1."""
    s1 = _load(res, "scenario1")
    if not s1:
        return

    md += ["## 2. Kịch bản 1 — chia ngẫu nhiên phân tầng\n"]
    for vn, v in s1["variants"].items():
        name = "Có trùng lặp" if vn == "clean" else "Đã khử trùng lặp"
        md += [
            f"**{name}** — train/val/test "
            f"= {v['sizes']['train']:,} / {v['sizes']['val']:,} / {v['sizes']['test']:,}; "
            f"{v['test_rows_seen_in_train_ratio']:.2%} dòng test có bản sao trong train.\n"
        ]
    for r in E.COST_RATIOS:
        md += [
            f"\n**Tỷ lệ chi phí 1:{r}**\n",
            "| Dữ liệu | Mô hình | PR-AUC | F1@0.5 | Chi phí@0.5 | thr* | Recall@thr* | Precision@thr* | FP | FN | Chi phí@thr* | Giảm |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for vn, v in s1["variants"].items():
            for mk, m in v["models"].items():
                o = m["optimal"][str(r)]
                md.append(
                    f"| {vn} | {MN[mk]} | {m['test_pr_auc']:.4f} | {m['at_0.5']['f1']:.4f} | "
                    f"{o['test_cost_at_0.5']:,} | {o['threshold']:.3f} | {o['recall']:.4f} | "
                    f"{o['precision']:.4f} | {o['fp']:,} | {o['fn']:,} | {o['cost'][str(r)]:,} | "
                    f"{o['cost_reduction_vs_0.5']:.1%} |"
                )
    md.append("")

    # Biểu đồ 1: PR-AUC giữa dữ liệu có trùng lặp và đã khử trùng lặp
    mks = list(s1["variants"]["clean"]["models"])
    x = np.arange(len(mks))
    plt.figure(figsize=(6.5, 3.6))
    for i, (vn, v) in enumerate(s1["variants"].items()):
        plt.bar(
            x + (i - 0.5) * 0.38,
            [v["models"][m]["test_pr_auc"] for m in mks],
            0.38,
            label="Có trùng lặp" if vn == "clean" else "Đã khử trùng lặp",
            color=["#d1495b", "#2e86ab"][i],
        )
    plt.xticks(x, [MN[m] for m in mks])
    lo = min(v["models"][m]["test_pr_auc"] for v in s1["variants"].values() for m in mks)
    plt.ylim(max(0, lo - 0.05), 1)
    plt.ylabel("PR-AUC (test)")
    plt.legend()
    plt.title("Kịch bản 1: ảnh hưởng của bản ghi trùng lặp")
    _save_fig(plt, fig_dir, "s1_prauc_dup_vs_dedup.png")

    # Biểu đồ 2: Chi phí ngưỡng 0,5 so với ngưỡng tối ưu validation ở 3 tỷ lệ chi phí
    dd = s1["variants"]["dedup"]["models"]
    _, axes = plt.subplots(1, len(E.COST_RATIOS), figsize=(10, 3.4))
    for ax, r in zip(axes, E.COST_RATIOS):
        c05 = [dd[m]["optimal"][str(r)]["test_cost_at_0.5"] for m in dd]
        copt = [dd[m]["optimal"][str(r)]["cost"][str(r)] for m in dd]
        xx = np.arange(len(dd))
        ax.bar(xx - 0.2, c05, 0.4, label="ngưỡng 0,5", color="#999")
        ax.bar(xx + 0.2, copt, 0.4, label="ngưỡng tối ưu (val)", color="#2e86ab")
        ax.set_xticks(xx, [m.upper() for m in dd])
        ax.set_title(f"c_FP:c_FN = 1:{r}")
        ax.ticklabel_format(axis="y", style="sci", scilimits=(0, 0))
    axes[0].set_ylabel("chi phí trên test")
    axes[0].legend()
    _save_fig(plt, fig_dir, "s1_cost_threshold_vs_05.png")

    # Biểu đồ 3: Đường cong chi phí theo ngưỡng trên dữ liệu đã khử trùng lặp
    plt.figure(figsize=(6.5, 3.6))
    for mk, m in dd.items():
        _, tc = _curves(m)
        c = E.costs(tc, E.DEFAULT_RATIO)
        plt.plot(np.arange(len(c)) / E.B, c, label=MN[mk])
    plt.yscale("log")
    plt.xlabel("ngưỡng")
    plt.ylabel(f"chi phí test (1:{E.DEFAULT_RATIO})")
    plt.legend()
    plt.title("Chi phí theo ngưỡng (dữ liệu khử trùng lặp)")
    _save_fig(plt, fig_dir, "s1_cost_curve.png")


# --------------------------------------------------------------------------------------
# Mục 3: Kịch bản 2 (leave-one-day-out), độ ổn định theo seed và giải thích
# --------------------------------------------------------------------------------------


def _section_seed_stability(
    res: Path, fig_dir: Path, md: list[str], plt, s2: dict, days: list[str], mks: list[str]
):
    """Tổng hợp độ ổn định kịch bản 2 qua nhiều seed (`results/seeds/s*/scenario2.json`)."""
    r = str(E.DEFAULT_RATIO)
    runs = {str(s2.get("seed", 42)): s2}
    for p in sorted((res / "seeds").glob("s*/scenario2.json")):
        o_ = _load(p.parent, "scenario2")
        if o_ and len(o_.get("folds", {})) == len(days):
            runs[str(o_.get("seed", p.parent.name[1:]))] = o_
    if len(runs) <= 1:
        return

    seeds = sorted(runs, key=int)
    truncated = ["2018-02-16", "2018-02-21"]

    def val(s, d, m, k):
        o = runs[s]["folds"][d]["models"][m]["optimal"][r]
        return o["cost_per_1k_flows"][r] if k == "c1k" else o[k]

    md += [
        f"### 3b. Độ ổn định theo seed ({len(seeds)} seed: {', '.join(seeds)})\n",
        "Seed thay đổi cách chia 9 ngày huấn luyện thành train/validation và nửa tập train được "
        "lấy mẫu; ngày test và tham số mô hình giữ nguyên. Ô ghi trung bình ± độ lệch chuẩn; "
        "**in đậm** khi recall giữa các seed chênh nhau hơn 0,3.\n",
        "| Ngày test | " + " | ".join(f"{MN[m]} recall / FPR" for m in mks) + " |",
        "|---|" + "---:|" * len(mks),
    ]
    for d in days:
        cells = []
        for m in mks:
            rv = [val(s, d, m, "recall") for s in seeds]
            fv = [val(s, d, m, "fpr") for s in seeds]
            c = f"{np.mean(rv):.2f} ± {np.std(rv):.2f} / {np.mean(fv):.2f} ± {np.std(fv):.2f}"
            cells.append(f"**{c}**" if max(rv) - min(rv) > 0.3 else c)
        md.append(f"| {d} | " + " | ".join(cells) + " |")

    md += [
        "",
        "| Chi phí trung bình /1k luồng | "
        + " | ".join(f"seed {s}" for s in seeds)
        + " | Trung bình ± độ lệch |",
        "|---|" + "---:|" * (len(seeds) + 1),
    ]
    def always_alert_1k(day_list: list[str]) -> float:
        vals = []
        for d in day_list:
            o0 = runs[seeds[0]]["folds"][d]["models"][mks[0]]["optimal"][r]
            n0 = o0["tp"] + o0["fp"] + o0["fn"] + o0["tn"]
            vals.append(1000 * (o0["fp"] + o0["tn"]) / n0 if n0 else 0.0)
        return float(np.mean(vals))

    for label, excl in (("10 ngày", []), ("bỏ 16/02 và 21/02 (file thiếu dữ liệu)", truncated)):
        sub_days = [d for d in days if d not in excl]
        for m in mks:
            per = [np.mean([val(s, d, m, "c1k") for d in sub_days]) for s in seeds]
            md.append(
                f"| {MN[m]}, {label} | "
                + " | ".join(f"{x:,.0f}" for x in per)
                + f" | {np.mean(per):,.0f} ± {np.std(per):,.0f} |"
            )
        always = always_alert_1k(sub_days)
        md.append(
            f"| *Mốc tầm thường: luôn cảnh báo*, {label} | "
            + " | ".join(f"{always:,.0f}" for _ in seeds)
            + f" | {always:,.0f} ± 0 |"
        )

    always_all = always_alert_1k(days)
    md += [
        "",
        f"So sánh chi phí trung bình/1k luồng (10 ngày) qua cả 3 tỷ lệ chi phí (mốc *luôn cảnh báo* = {always_all:,.0f}):\n",
        "| Tỷ lệ | Mô hình | " + " | ".join(f"seed {s}" for s in seeds) + " | Trung bình ± độ lệch |",
        "|---|---|" + "---:|" * (len(seeds) + 1),
    ]
    for ratio in E.COST_RATIOS:
        rk = str(ratio)
        for m in mks:
            per = [
                np.mean([runs[s]["folds"][d]["models"][m]["optimal"][rk]["cost_per_1k_flows"][rk] for d in days])
                for s in seeds
            ]
            md.append(
                f"| 1:{ratio} | {MN[m]} | "
                + " | ".join(f"{x:,.0f}" for x in per)
                + f" | {np.mean(per):,.0f} ± {np.std(per):,.0f} |"
            )
    md.append("")

    fig, axes = plt.subplots(1, len(mks), figsize=(11, 3.8), sharey=True)
    for ax, m in zip(axes, mks):
        for k, s in enumerate(seeds):
            ax.scatter(
                [val(s, d, m, "recall") for d in days],
                range(len(days)),
                s=18,
                label=f"seed {s}",
                alpha=0.8,
                marker="os^"[k % 3],
            )
        ax.set_title(MN[m], fontsize=9)
        ax.set_xlim(-0.05, 1.05)
        ax.set_xlabel("recall")
        ax.grid(axis="y", alpha=0.3)
    axes[0].set_yticks(range(len(days)), days)
    axes[0].invert_yaxis()
    fig.suptitle("Kịch bản 2: recall trên ngày chưa thấy theo từng seed (1:50)")
    plt.tight_layout(rect=(0, 0.06, 1, 1))
    fig.legend(*axes[0].get_legend_handles_labels(), loc="lower center", ncol=len(seeds), fontsize=8)
    plt.savefig(fig_dir / "s2_seed_stability.png")
    plt.close()


def _section_scenario2(res: Path, fig_dir: Path, md: list[str], plt):
    """Tạo bảng kết quả leave-one-day-out, heatmap recall/FPR và mục ổn định theo seed."""
    s2 = _load(res, "scenario2")
    if not s2 or not s2.get("folds"):
        return

    days = sorted(s2["folds"])
    mks = list(s2["folds"][days[0]]["models"])
    r = str(E.DEFAULT_RATIO)
    md += [
        "## 3. Kịch bản 2 — leave-one-day-out (tỷ lệ 1:50)\n",
        "Ngưỡng của mỗi fold chọn trên validation (9 ngày còn lại). Recall cao chỉ có ý nghĩa khi "
        "FPR thấp: FPR gần 1 nghĩa là mô hình báo động gần như mọi luồng bình thường. Chi phí "
        "/1k luồng = 1000·(FP + 50·FN)/số luồng của ngày, để so sánh các ngày có kích thước khác "
        "nhau (ngày 20/02 lớn gấp ~7 lần các ngày khác nên chi phối tổng chi phí).\n",
        "| Ngày test | Tấn công chưa thấy khi train | "
        + " | ".join(f"{MN[m]} recall / FPR / chi phí/1k" for m in mks)
        + " |",
        "|---|---|" + "---:|" * len(mks),
    ]
    rec = np.full((len(days), len(mks)), np.nan)
    fpr = np.full((len(days), len(mks)), np.nan)
    tot = {m: 0 for m in mks}
    per1k: dict[str, list[float]] = {m: [] for m in mks}

    for i, d in enumerate(days):
        f = s2["folds"][d]
        cells = []
        for j, m in enumerate(mks):
            if m not in f["models"]:
                cells.append("–")
                continue
            o = f["models"][m]["optimal"][r]
            rec[i, j], fpr[i, j] = o["recall"], o["fpr"]
            tot[m] += o["cost"][r]
            per1k[m].append(o["cost_per_1k_flows"][r])
            cells.append(f"{o['recall']:.3f} / {o['fpr']:.3f} / {o['cost_per_1k_flows'][r]:,.0f}")
        if f["unseen_attack_families"]:
            unseen = "**họ " + ", ".join(f["unseen_attack_families"]) + "**"
        elif f.get("unseen_attack_labels"):
            unseen = "nhãn " + ", ".join(f["unseen_attack_labels"])
        else:
            unseen = "–"
        md.append(f"| {d} | {unseen} | " + " | ".join(cells) + " |")

    always_1k = []
    never_1k = []
    for d in days:
        o0 = s2["folds"][d]["models"][mks[0]]["optimal"][r]
        n0 = o0["tp"] + o0["fp"] + o0["fn"] + o0["tn"]
        always_1k.append(1000 * (o0["fp"] + o0["tn"]) / n0 if n0 else 0.0)
        never_1k.append(1000 * int(r) * (o0["tp"] + o0["fn"]) / n0 if n0 else 0.0)
    md.append(
        "| **Trung bình chi phí/1k (10 ngày)** | | "
        + " | ".join(f"**{np.mean(per1k[m]):,.0f}**" for m in mks)
        + " |"
    )
    md.append("| **Tổng chi phí** | | " + " | ".join(f"**{tot[m]:,}**" for m in mks) + " |")
    md.append(
        f"\nMốc so sánh tầm thường (trung bình 10 ngày, tỷ lệ 1:{r}): "
        f"**luôn cảnh báo** = {np.mean(always_1k):,.0f}/1k luồng (recall 1.000, FPR 1.000); "
        f"**không bao giờ cảnh báo** = {np.mean(never_1k):,.0f}/1k luồng (recall 0.000, FPR 0.000).\n"
    )

    fig, axes = plt.subplots(1, 2, figsize=(10, 4.2), sharey=True)
    for ax, mat, cmap, title in (
        (axes[0], rec, "RdYlGn", "recall (cao là tốt)"),
        (axes[1], fpr, "RdYlGn_r", "FPR (thấp là tốt)"),
    ):
        im = ax.imshow(mat, cmap=cmap, vmin=0, vmax=1, aspect="auto")
        ax.set_xticks(range(len(mks)), [m.upper() for m in mks])
        ax.set_yticks(range(len(days)), days)
        for i in range(len(days)):
            for j in range(len(mks)):
                if not np.isnan(mat[i, j]):
                    ax.text(j, i, f"{mat[i, j]:.2f}", ha="center", va="center", fontsize=7)
        ax.set_title(title)
        fig.colorbar(im, ax=ax)
    fig.suptitle("Kịch bản 2: recall và FPR trên ngày chưa thấy (ngưỡng tối ưu 1:50)")
    _save_fig(plt, fig_dir, "s2_lodo_recall.png")

    _section_seed_stability(res, fig_dir, md, plt, s2, days, mks)


def _section_explain(res: Path, md: list[str]):
    """Tạo bảng giải thích kịch bản 2: xung đột nhãn với Benign và độ quan trọng đặc trưng."""
    ex = _load(res, "explain")
    if not ex:
        return
    md += ["### 3c. Giải thích kết quả kịch bản 2\n"]
    lc = ex.get("label_conflicts")
    if lc:
        md += [
            "**Vector trùng hệt vector Benign** (trên dữ liệu sạch, chưa khử trùng lặp): "
            "với mỗi nhãn tấn công, tỷ lệ vector / dòng có cùng 69 đặc trưng với ít nhất một dòng "
            "Benign; cột cuối là số dòng mà vector đó xuất hiện dưới nhãn Benign nhiều hơn.\n",
            "| Nhãn | Vector | Dòng | Vector trùng Benign | Dòng trùng Benign | Dòng mà Benign chiếm đa số |",
            "|---|---:|---:|---:|---:|---:|",
        ]
        for lab, v in sorted(lc.items(), key=lambda x: -x[1]["rows_also_benign_ratio"]):
            if lab == "Benign":
                continue
            md.append(
                f"| {lab} | {v['vectors']:,} | {v['rows']:,} | {v['vectors_also_benign_ratio']:.1%} | "
                f"{v['rows_also_benign_ratio']:.1%} | {v['rows_benign_majority']:,} |"
            )
        md.append("")

    for day, f in ex.get("folds", {}).items():
        md += [
            f"**Ngày test {day}** (nhãn chưa thấy khi train: {', '.join(f['unseen_labels']) or 'không'})\n",
            "| Mô hình | Ngưỡng 1:50 | 5 đặc trưng quan trọng nhất | Tỷ lệ cảnh báo theo nhãn (xác suất trung vị) |",
            "|---|---:|---|---|",
        ]
        for m, v in f["models"].items():
            top = ", ".join(f"{n} ({w:.2f})" for n, w in v["importances"][:5])
            rates = "; ".join(
                f"{lab} {s['alert_rate_at_1_50']:.3f} ({s['p50']:.2f})"
                for lab, s in sorted(v["test_scores"].items())
            )
            md.append(f"| {MN[m]} | {v['threshold_1_50']:.3f} | {top} | {rates} |")
        fq = f["feature_quantiles"]
        cols = [c for c in next(iter(fq.values())) if c != "n"]
        md += [
            "",
            "Trung vị đặc trưng (giá trị gốc) theo nhóm:\n",
            "| Nhóm | " + " | ".join(cols) + " |",
            "|---|" + "---:|" * len(cols),
        ]
        for g, v in fq.items():
            md.append(f"| {g} | " + " | ".join(f"{v[c]['p50']:.6g}" for c in cols) + " |")
        md.append("")


# --------------------------------------------------------------------------------------
# Mục 4: Random Forest đa lớp
# --------------------------------------------------------------------------------------


def _section_multiclass(res: Path, fig_dir: Path, md: list[str], plt):
    """Vẽ ma trận nhầm lẫn chuẩn hoá theo hàng và xuất bảng kết quả RF 7 lớp."""
    mc = _load(res, "multiclass")
    if not mc:
        return
    families = mc["families"]
    cm = np.array(mc["confusion_matrix"], dtype=float)
    norm = cm / np.maximum(cm.sum(1, keepdims=True), 1)

    plt.figure(figsize=(5.5, 4.6))
    plt.imshow(norm, cmap="Blues", vmin=0, vmax=1)
    plt.xticks(range(len(families)), families, rotation=45, ha="right")
    plt.yticks(range(len(families)), families)
    for i in range(len(families)):
        for j in range(len(families)):
            if cm[i, j]:
                plt.text(
                    j,
                    i,
                    f"{norm[i, j]:.2f}",
                    ha="center",
                    va="center",
                    fontsize=7,
                    color="white" if norm[i, j] > 0.5 else "black",
                )
    plt.xlabel("dự đoán")
    plt.ylabel("thật")
    plt.title("RF đa lớp: ma trận nhầm lẫn (chuẩn hoá theo hàng)")
    _save_fig(plt, fig_dir, "multiclass_confusion.png")

    md += [
        "## 4. Random Forest đa lớp\n",
        "| Lớp | Support | Precision | Recall | F1 |",
        "|---|---:|---:|---:|---:|",
    ]
    md += [
        f"| {f} | {mc['per_class'][f]['support']:,} | {mc['per_class'][f]['precision']:.4f} | "
        f"{mc['per_class'][f]['recall']:.4f} | {mc['per_class'][f]['f1']:.4f} |"
        for f in families
    ]
    md.append(f"\nMacro-F1 = {mc['macro_f1']:.4f}, weighted-F1 = {mc['weighted_f1']:.4f}\n")


# --------------------------------------------------------------------------------------
# Mục 5: Khả năng mở rộng (Spark vs pandas / scikit-learn)
# --------------------------------------------------------------------------------------


def _section_scalability(res: Path, fig_dir: Path, md: list[str], plt):
    """Xuất bảng + biểu đồ benchmark mở rộng và bảng bổ sung khi giới hạn 8 GB RAM."""
    sc = _load(res, "scalability")
    if sc:
        md += [
            "## 5. Khả năng mở rộng\n",
            "| Engine | Tác vụ | Dữ liệu | Core | Trạng thái | Tổng (s) | Fit (s) | RAM đỉnh (MB) |",
            "|---|---|---:|---:|---|---:|---:|---:|",
        ]
        for r_ in sc["runs"]:
            fit = f"{r_['fit_s']:.1f}" if r_.get("fit_s") is not None else "–"
            md.append(
                f"| {r_['engine']} | {r_['task']} | {r_['frac']:.0%} | {r_['cores']} | {r_['status']} | "
                f"{r_.get('wall_s', r_['elapsed_s']):.1f} | {fit} | {r_.get('peak_rss_mb', '–')} |"
            )

        # Tăng tốc = thời gian với 1 core / thời gian với k core, trên 100% dữ liệu.
        full = {
            (x["engine"], x["task"], x["cores"]): x["wall_s"]
            for x in sc["runs"]
            if x["frac"] == 1.0 and x["status"] == "ok" and x.get("wall_s")
        }
        cores = sorted({k[2] for k in full})
        md += [
            "\n### 5a. Mức tăng tốc khi thêm core (100% dữ liệu, tính theo tổng thời gian)\n",
            "| Tác vụ | " + " | ".join(f"{c} core" for c in cores) + " |",
            "|---|" + "---:|" * len(cores),
        ]
        for label, eng, task in (
            ("Spark: CSV → Parquet", "spark", "etl"),
            ("Spark: huấn luyện RF", "spark", "train"),
            ("scikit-learn: huấn luyện RF", "sklearn", "train"),
        ):
            base = full.get((eng, task, 1))
            if base:
                cells = [
                    f"{full[eng, task, c]:,.0f} s (×{base / full[eng, task, c]:.2f})"
                    if (eng, task, c) in full
                    else "–"
                    for c in cores
                ]
                md.append(f"| {label} | " + " | ".join(cells) + " |")

        _, axes = plt.subplots(1, 2, figsize=(10, 3.6))
        for ax, task in zip(axes, ("etl", "train")):
            runs = [x for x in sc["runs"] if x["task"] == task]
            for key in sorted({(x["engine"], x["cores"]) for x in runs}):
                pts = sorted(
                    (x["frac"], x.get("wall_s", x.get("elapsed_s")))
                    for x in runs
                    if (x["engine"], x["cores"]) == key and x["status"] == "ok"
                )
                if pts:
                    ax.plot(
                        [p[0] * 100 for p in pts],
                        [p[1] for p in pts],
                        marker="o",
                        ls="-" if key[0] == "spark" else "--",
                        label=f"{key[0]} {key[1]} core",
                    )
                failed = [
                    x for x in runs if (x["engine"], x["cores"]) == key and x["status"] != "ok"
                ]
                for x in failed:
                    ax.annotate(x["status"].upper(), (x["frac"] * 100, 0), color="red", fontsize=7)
            ax.set_xlabel("% dữ liệu thật")
            ax.set_ylabel("tổng thời gian (giây)")
            ax.set_title("Xử lý CSV → Parquet" if task == "etl" else "Huấn luyện Random Forest (tổng thời gian)")
            ax.legend(fontsize=7)
        _save_fig(plt, fig_dir, "scalability.png")

    sm = _load(res, "scalability_mem8g")
    if sm:
        md += [
            "\n### 5b. Khi giới hạn bộ nhớ\n",
            f"Cùng benchmark, chạy trong một container giới hạn bộ nhớ ({sm['config'].get('mem_limit_note', '')}), "
            "4 core. Mỗi lần đo là một tiến trình riêng; `oom` là tiến trình bị hệ điều hành kill vì hết bộ nhớ.\n",
            "| Tác vụ | Dữ liệu | Spark: trạng thái / giây / RAM đỉnh (MB) | pandas, scikit-learn: trạng thái / giây / RAM đỉnh (MB) |",
            "|---|---:|---|---|",
        ]
        for task in ("etl", "train"):
            for frac in sorted({x["frac"] for x in sm["runs"]}):
                cells = []
                for eng in (("spark",), ("pandas", "sklearn")):
                    x = next(
                        (
                            x
                            for x in sm["runs"]
                            if x["task"] == task and x["frac"] == frac and x["engine"] in eng
                        ),
                        None,
                    )
                    if x is None:
                        cells.append("–")
                        continue
                    t = x.get("wall_s", x["elapsed_s"])
                    st_ = x["status"].upper() if x["status"] != "ok" else "ok"
                    auc_txt = f" (PR-AUC {x['pr_auc']:.3f})" if x.get("pr_auc") else ""
                    cells.append(f"{st_} / {t:,.0f} / {x.get('peak_rss_mb', 0):,.0f}{auc_txt}")
                task_label = "CSV → Parquet" if task == "etl" else "Huấn luyện RF"
                md.append(f"| {task_label} | {frac:.0%} | " + " | ".join(cells) + " |")
        md.append("")


# --------------------------------------------------------------------------------------
# Mục 6: Ngày giữ lại & đo trực tiếp speed layer
# --------------------------------------------------------------------------------------


def _section_holdout(res: Path, md: list[str]):
    """Xuất bảng đánh giá ngày giữ lại (so sánh chọn ngưỡng) và đo trực tiếp trên speed layer."""
    ho = _load(res, "holdout")
    if not ho or not ho.get("days"):
        return

    md += [
        "## 6. Ngày giữ lại: đánh giá độc lập cho speed layer\n",
        "Random Forest (cấu hình `full`) huấn luyện trên 9 ngày còn lại, nên ngày giữ lại hoàn "
        "toàn chưa thấy. Cùng một mô hình, ngưỡng được chọn trên validation theo hai cách: "
        "**theo vector** (mỗi vector đặc trưng khác nhau tính một lần, như kịch bản 1 và 2) và "
        "**theo tần suất** (mỗi vector tính bằng số lần nó xuất hiện trong dữ liệu thô). Kết quả "
        "đo trên **toàn bộ dòng thô** của ngày giữ lại, đúng như khi phát lại vào Kafka; cột "
        "FPR (vector) đo trên các vector khác nhau của ngày đó. Dòng cuối là mô hình đang triển "
        "khai, **không độc lập** vì đã thấy khoảng 70% dữ liệu của ngày này khi huấn luyện.\n",
    ]
    for day, d in sorted(ho["days"].items()):
        sz = d["sizes"]
        labels_txt = ", ".join(f"{k} {v:,}" for k, v in sorted(d["test_labels_raw"].items()))
        md += [
            f"**{day}** — {sz['test_rows_raw']:,} dòng thô / {sz['test_unique']:,} vector khác nhau; "
            f"{d['test_seen_in_train_days']['raw_ratio']:.1%} dòng thô có vector trùng với 9 ngày "
            f"huấn luyện; nhãn: {labels_txt}\n",
            "| Ngưỡng chọn theo | Tỷ lệ | thr | Recall | FPR (thô) | FPR (vector) | FPR trên validation "
            "| Cảnh báo/1k luồng | Chi phí (thô) |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for sel, name in (("unique", "vector"), ("freq", "tần suất")):
            for r, m in d["selection"][sel].items():
                tr = m["test_raw"]
                md.append(
                    f"| {name} | 1:{r} | {m['threshold']:.3f} | {tr['recall']:.3f} | {tr['fpr']:.3f} | "
                    f"{m['test_unique']['fpr']:.3f} | {m['val']['fpr']:.3f} | "
                    f"{tr['alerts_per_1k_flows']:,.0f} | {tr['cost'][r]:,} |"
                )
        dm = d.get("deployed_model")
        if dm:
            tr = dm["test_raw"]
            md.append(
                f"| *mô hình triển khai (đã thấy ngày này)* | 1:50 | {dm['threshold']:.3f} | "
                f"{tr['recall']:.3f} | {tr['fpr']:.3f} | {dm['test_unique']['fpr']:.3f} | – | "
                f"{tr['alerts_per_1k_flows']:,.0f} | {tr['cost']['50']:,} |"
            )
        ben_raw = d["test_labels_raw"].get("Benign", 0)
        att_raw = sz["test_rows_raw"] - ben_raw
        md.append(
            f"| *mốc tầm thường: luôn cảnh báo* | mọi tỷ lệ | 0.000 | 1.000 | 1.000 | 1.000 | – | "
            f"1,000 | {ben_raw:,} |"
        )
        md.append(
            f"| *mốc tầm thường: không cảnh báo* | 1:50 | 1.000 | 0.000 | 0.000 | 0.000 | – | "
            f"0 | {50 * att_raw:,} |"
        )
        md.append("")

    st = _load(res, "stream_eval")
    if st and st.get("runs"):
        md += [
            "**Đo trực tiếp trên speed layer** (Kafka → Spark Structured Streaming → MongoDB, "
            "độ trễ = từ lúc gửi vào Kafka đến khi batch đã chấm điểm và ghi xong cảnh báo; "
            "khi có thêm mô hình đa lớp, mỗi batch chấm hai mô hình nên thời gian xử lý tăng):\n",
            "| Lần chạy | Mô hình | Luồng | Tốc độ gửi | thr | Recall | FPR | Độ trễ TB (s) "
            "| Chờ trong Kafka (s) | Xử lý batch (s) |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for run in st["runs"]:
            md.append(
                f"| {run['name']} | {run.get('models', '')} | {run['flows']:,} | {run['rate']}/s | "
                f"{run['threshold']:.3f} | {run['recall']:.3f} | {run['fpr']:.3f} | "
                f"{run['avg_latency_s']:.1f} | {run['avg_queue_s']:.1f} | {run['avg_batch_s']:.1f} |"
            )
        md.append("")


# --------------------------------------------------------------------------------------
# Điểm vào chính
# --------------------------------------------------------------------------------------


def main():
    """Điểm vào CLI: tổng hợp toàn bộ bảng Markdown và biểu đồ PNG vào `<results>/`."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--results", default="results", help="Thư mục chứa các file JSON kết quả")
    a = ap.parse_args()

    res = Path(a.results)
    fig_dir = res / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update(
        {
            "figure.dpi": 130,
            "font.size": 9,
            "axes.spines.top": False,
            "axes.spines.right": False,
        }
    )

    md: list[str] = [
        "# Tóm tắt kết quả thực nghiệm\n",
        "Cách viết số trong file này: dấu chấm ngăn phần thập phân, dấu phẩy ngăn hàng nghìn "
        "(1,364.4 là một nghìn ba trăm sáu mươi bốn phẩy bốn). "
        "Ý nghĩa các từ viết tắt xem tại [README.md](README.md).\n",
    ]
    _section_quality(res, fig_dir, md, plt)
    _section_data_checks(res, fig_dir, md, plt)
    _section_scenario1(res, fig_dir, md, plt)
    _section_scenario2(res, fig_dir, md, plt)
    _section_explain(res, md)
    _section_multiclass(res, fig_dir, md, plt)
    _section_scalability(res, fig_dir, md, plt)
    _section_holdout(res, md)

    (res / "summary.md").write_text("\n".join(md), encoding="utf-8")
    print(f"[ids] wrote {res / 'summary.md'}")


if __name__ == "__main__":
    main()
