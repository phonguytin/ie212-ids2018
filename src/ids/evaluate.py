"""Đánh giá nhạy chi phí dựa trên histogram xác suất chia bin.

Mỗi tập dự đoán được rút gọn ngay trên Spark thành histogram của P(tấn công) gồm
B = 1000 bin theo từng nhãn gốc. Từ mảng nhỏ gọn này, hệ thống tính đồng thời cho
*mọi* ngưỡng t = k/B: TP/FP/FN/TN, precision, recall, F1, PR-AUC, ROC-AUC, chi phí
`FP * c_fp + FN * c_fn` và recall từng loại tấn công. Chính các mảng histogram này
được xuất sang giao diện web để thanh trượt tỷ lệ chi phí tính lại ngưỡng tức thì.

Quy tắc quyết định: cảnh báo <=> p >= k/B <=> bin(p) >= k (với bin = min(floor(p*B), B-1)).
"""
from __future__ import annotations

import numpy as np

B = 1000
COST_RATIOS = [10, 50, 100]  # Tỷ lệ chi phí c_FP : c_FN = 1 : r
DEFAULT_RATIO = 50


def score_histograms(
    pred_df,
    prob_col: str = "bin_prob",
    label_col: str = "label",
    weight_col: str | None = None,
) -> dict[str, np.ndarray]:
    """Thu gọn DataFrame dự đoán của Spark thành `{nhãn: mảng đếm độ dài B}`.

    Khi truyền `weight_col` (VD: `freq` — số lần một vector đã khử trùng lặp xuất hiện
    trong dữ liệu thô), mỗi dòng được tính trọng số tương ứng để phản ánh tần suất thực tế.
    """
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    p = vector_to_array(F.col(prob_col))[1]
    b = F.greatest(F.lit(0), F.least(F.floor(p * B).cast("int"), F.lit(B - 1)))
    w = F.col(weight_col).cast("long") if weight_col else F.lit(1).cast("long")
    rows = (
        pred_df.select(F.col(label_col).alias("label"), b.alias("b"), w.alias("w"))
        .filter(F.col("b").isNotNull())
        .groupBy("label", "b")
        .agg(F.sum("w").alias("count"))
        .collect()
    )
    hist: dict[str, np.ndarray] = {}
    for r in rows:
        hist.setdefault(r["label"], np.zeros(B, dtype=np.int64))[r["b"]] += r["count"]
    return hist


def split_pos_neg(hist: dict[str, np.ndarray], benign: str = "Benign"):
    """Tách histogram theo nhãn thành hai mảng tổng: tấn công (`pos`) và bình thường (`neg`)."""
    neg = hist.get(benign, np.zeros(B, dtype=np.int64))
    pos = np.zeros(B, dtype=np.int64)
    for lab, h in hist.items():
        if lab != benign:
            pos = pos + h
    return pos, neg


def _suffix_sum(arr: np.ndarray) -> np.ndarray:
    """Tính tổng hậu tố độ dài B + 1 (phần tử thứ k là tổng từ bin k đến B - 1)."""
    return np.concatenate([np.cumsum(arr[::-1])[::-1], [0]])


def confusion_curve(pos: np.ndarray, neg: np.ndarray) -> dict:
    """Tính các mảng TP/FP/FN/TN độ dài B + 1, đánh chỉ số theo k (ngưỡng k/B)."""
    tp, fp = _suffix_sum(pos), _suffix_sum(neg)
    total_pos, total_neg = int(pos.sum()), int(neg.sum())
    return {
        "tp": tp,
        "fp": fp,
        "fn": total_pos - tp,
        "tn": total_neg - fp,
        "P": total_pos,
        "N": total_neg,
    }


def costs(curve: dict, ratio: float, c_fp: float = 1.0) -> np.ndarray:
    """Tính vector chi phí `c_fp * FP + ratio * c_fp * FN` trên toàn bộ B + 1 ngưỡng."""
    return c_fp * curve["fp"] + ratio * c_fp * curve["fn"]


def best_k(curve: dict, ratio: float) -> int:
    """Tìm chỉ số ngưỡng k cực tiểu hoá chi phí (nếu hoà, chọn ngưỡng gần 0,5 nhất)."""
    c = costs(curve, ratio)
    candidates = np.flatnonzero(c == c.min())
    return int(candidates[np.argmin(np.abs(candidates - B // 2))])


def metrics_at(curve: dict, k: int, ratios=COST_RATIOS) -> dict:
    """Tính đầy đủ các chỉ số phân loại và chi phí tại ngưỡng `k / B`."""
    tp, fp, fn, tn = (int(curve[x][k]) for x in ("tp", "fp", "fn", "tn"))
    prec = tp / (tp + fp) if tp + fp else 0.0
    rec = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * prec * rec / (prec + rec) if prec + rec else 0.0
    fpr = fp / (fp + tn) if fp + tn else 0.0
    n = tp + fp + fn + tn
    return {
        "threshold": k / B,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": prec,
        "recall": rec,
        "f1": f1,
        "fpr": fpr,
        "accuracy": (tp + tn) / n if n else 0.0,
        "cost": {str(r): fp + r * fn for r in ratios},
        "cost_per_1k_flows": {
            str(r): 1000 * (fp + r * fn) / n if n else 0.0 for r in ratios
        },
    }


def pr_auc(curve: dict) -> float:
    """Tính diện tích dưới đường cong Precision-Recall (Average Precision bậc thang)."""
    tp, fp, total_pos = curve["tp"].astype(float), curve["fp"].astype(float), curve["P"]
    if total_pos == 0:
        return float("nan")
    with np.errstate(invalid="ignore", divide="ignore"):
        prec = np.where(tp + fp > 0, tp / (tp + fp), 1.0)
    rec = tp / total_pos
    # Duyệt ngưỡng từ cao xuống thấp để recall tăng dần.
    r, p = rec[::-1], prec[::-1]
    return float(np.sum(np.diff(np.concatenate([[0.0], r])) * p))


def roc_auc(curve: dict) -> float:
    """Tính diện tích dưới đường cong ROC bằng quy tắc hình thang."""
    if curve["P"] == 0 or curve["N"] == 0:
        return float("nan")
    tpr = (curve["tp"] / curve["P"])[::-1]
    fpr = (curve["fp"] / curve["N"])[::-1]
    return float(np.trapezoid(tpr, fpr) if hasattr(np, "trapezoid") else np.trapz(tpr, fpr))


def per_attack(
    test_hist: dict,
    ks: dict[str, int],
    ratio_cost: float | dict[str, float] = DEFAULT_RATIO,
) -> dict:
    """Tính recall và chi phí bỏ sót (FN) cho từng nhãn tấn công tại các ngưỡng cho trước."""
    out = {}
    for lab, h in sorted(test_hist.items()):
        if lab == "Benign":
            continue
        n = int(h.sum())
        row: dict = {"n": n}
        for name, k in ks.items():
            detected = int(h[k:].sum())
            cost_mult = ratio_cost[name] if isinstance(ratio_cost, dict) else ratio_cost
            row[f"recall@{name}"] = detected / n if n else 0.0
            row[f"fn@{name}"] = n - detected
            row[f"fn_cost@{name}"] = (n - detected) * cost_mult
        out[lab] = row
    return out


def summarize(val_hist: dict, test_hist: dict, ratios=COST_RATIOS) -> dict:
    """Tổng hợp báo cáo đầy đủ: chỉ số tại ngưỡng 0,5 và ngưỡng tối ưu chọn trên validation."""
    vpos, vneg = split_pos_neg(val_hist)
    tpos, tneg = split_pos_neg(test_hist)
    vc, tc = confusion_curve(vpos, vneg), confusion_curve(tpos, tneg)
    k05 = B // 2
    rep: dict = {
        "test_pr_auc": pr_auc(tc),
        "test_roc_auc": roc_auc(tc),
        "val_pr_auc": pr_auc(vc),
        "at_0.5": metrics_at(tc, k05, ratios),
        "optimal": {},
    }
    ks = {"0.5": k05}
    for r in ratios:
        k = best_k(vc, r)
        m = metrics_at(tc, k, ratios)
        m["val_cost"] = int(costs(vc, r)[k])
        m["test_cost_at_0.5"] = int(costs(tc, r)[k05])
        # Ngưỡng tối ưu lý tưởng trên chính tập test (chỉ dùng để tham chiếu).
        m["test_cost_oracle"] = int(costs(tc, r).min())
        m["cost_reduction_vs_0.5"] = (
            1 - m["cost"][str(r)] / m["test_cost_at_0.5"] if m["test_cost_at_0.5"] else 0.0
        )
        rep["optimal"][str(r)] = m
        ks[f"opt{r}"] = k
    ratio_costs = {"0.5": DEFAULT_RATIO, **{f"opt{r}": r for r in ratios}}
    rep["per_attack"] = per_attack(test_hist, ks, ratio_costs)
    rep["curves"] = {
        "val": {"pos": vpos.tolist(), "neg": vneg.tolist()},
        "test": {"pos": tpos.tolist(), "neg": tneg.tolist()},
    }
    rep["test_label_hist"] = {
        lab: _sparse(h) for lab, h in test_hist.items() if lab != "Benign"
    }
    return rep


def _sparse(h: np.ndarray) -> dict:
    """Nén histogram thành dạng thưa gồm danh sách chỉ số bin khác 0 và số đếm tương ứng."""
    nz = np.flatnonzero(h)
    return {"b": nz.tolist(), "n": h[nz].tolist()}
