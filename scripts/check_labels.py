"""Đối chiếu nhãn và luồng trong CSV gốc với Liu et al. (2022) về CSE-CIC-IDS2018
(https://intrusion-detection.distrinet-research.be/CNS2022/CSECICIDS2018.html)
và Engelen et al. (2021) về lỗi dựng luồng của CICFlowMeter.
Chỉ dùng thư viện chuẩn Python, đọc trực tiếp CSV gốc.

    python scripts/check_labels.py --data data --out results/label_checks.json

Kiểm tra bốn điểm:
1. FTP-BruteForce (14/02) và DoS-SlowHTTPTest (16/02): nhắm cổng nào, có gửi dữ liệu không.
2. Infiltration (28/02, 01/03): nhãn có nằm trọn trong khung giờ công bố không, và trong cùng
   khung giờ còn bao nhiêu luồng Benign.
3. SSH-Bruteforce (14/02) và Bot (02/03): luồng dưới 1 ms có phải mẩu đuôi vài gói, không dữ liệu
   ("TCP appendix") không.
4. Cả 10 file: cửa sổ TCP khởi tạo chiều đi (Init Fwd Win Byts) 26.883 và 8.192 xuất hiện ở nhãn nào.
"""
from __future__ import annotations

import argparse
import csv
import json
from collections import Counter
from pathlib import Path

PORT_FILES = {
    "FTP-BruteForce": "Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv",
    "DoS attacks-SlowHTTPTest": "Friday-16-02-2018_TrafficForML_CICFlowMeter.csv",
}
# Khung giờ chính thức: https://www.unb.ca/cic/datasets/ids-2018.html (Table 2)
WINDOW_FILES = {
    "2018-02-28": ("Wednesday-28-02-2018_TrafficForML_CICFlowMeter.csv", [("10:50", "12:05"), ("13:42", "14:40")]),
    "2018-03-01": ("Thursday-01-03-2018_TrafficForML_CICFlowMeter.csv", [("09:57", "10:55"), ("14:00", "15:37")]),
}

TAIL_FILES = {
    "SSH-Bruteforce": "Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv",
    "Bot": "Friday-02-03-2018_TrafficForML_CICFlowMeter.csv",
}
WINDOW_SIZES = ("26883", "8192")


def rows(path: Path):
    with open(path, newline="", encoding="utf-8", errors="replace") as f:
        for r in csv.DictReader(f):
            if r["Label"] != "Label":  # bỏ dòng tiêu đề bị lặp
                yield r


def minute(ts: str) -> int:
    """Phút trong ngày. CSV ghi giờ dạng 12 giờ, mất AM/PM: 01–07 giờ là 13–19 giờ."""
    h, m, _ = ts.split()[1].split(":")
    return (int(h) + (12 if int(h) < 8 else 0)) * 60 + int(m)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data")
    ap.add_argument("--out", default="results/label_checks.json")
    a = ap.parse_args()
    data, out = Path(a.data), {"failed_attacks": {}, "infiltration_windows": {}}

    for label, name in PORT_FILES.items():
        ports, total, empty = Counter(), 0, 0
        for r in rows(data / name):
            if r["Label"] == label:
                total += 1
                ports[r["Dst Port"]] += 1
                empty += float(r["TotLen Fwd Pkts"]) == 0
        out["failed_attacks"][label] = {"rows": total, "dst_ports": dict(ports), "rows_without_fwd_payload": empty}

    for day, (name, wins) in WINDOW_FILES.items():
        lim = [tuple(int(t[:2]) * 60 + int(t[3:]) for t in w) for w in wins]
        c = Counter()
        for r in rows(data / name):
            m = minute(r["Timestamp"])
            inside = any(lo <= m < hi for lo, hi in lim)
            c["benign" if r["Label"] == "Benign" else "infiltration", "in" if inside else "out"] += 1
        out["infiltration_windows"][day] = {
            "windows": wins,
            **{f"{k}_{w}_window": c[k, w] for k in ("infiltration", "benign") for w in ("in", "out")},
        }

    out["short_flows"] = {}
    for label, name in TAIL_FILES.items():
        c = Counter()
        for r in rows(data / name):
            if r["Label"] != label:
                continue
            if float(r["Flow Duration"]) >= 1000:  # micro giây
                c["flows_ge_1ms"] += 1
                continue
            c["flows_lt_1ms"] += 1
            packets = int(r["Tot Fwd Pkts"]) + int(r["Tot Bwd Pkts"])
            payload = float(r["TotLen Fwd Pkts"]) + float(r["TotLen Bwd Pkts"])
            c["lt_1ms_2_or_3_packets_no_payload"] += packets in (2, 3) and payload == 0
        out["short_flows"][label] = dict(c)

    win = {w: Counter() for w in WINDOW_SIZES}
    total = Counter()
    for path in sorted(data.glob("*.csv")):
        with open(path, newline="", encoding="utf-8", errors="replace") as f:
            rd = csv.reader(f)  # nhanh hơn DictReader với file 4 GB
            head = next(rd)
            i, j = head.index("Label"), head.index("Init Fwd Win Byts")
            for r in rd:
                if r[i] == "Label":
                    continue
                total[r[i]] += 1
                w = r[j].split(".")[0]
                if w in win:
                    win[w][r[i]] += 1
    out["init_fwd_win_byts"] = {
        w: {"rows": sum(c.values()), "attack_rows": sum(c.values()) - c["Benign"], "by_label": dict(c.most_common())}
        for w, c in win.items()
    }
    out["rows_by_label"] = dict(total.most_common())
    Path(a.out).write_text(json.dumps(out, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
