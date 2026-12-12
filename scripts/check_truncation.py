"""Kiểm chứng dấu hiệu file CSV bị cắt (1.048.575 dòng = giới hạn Excel - 1 dòng tiêu đề)
và phân bố thời lượng luồng. Chỉ dùng thư viện chuẩn Python, đọc trực tiếp CSV gốc.

    python scripts/check_truncation.py --data data --out results/data_checks.json

Với mỗi file: đếm số dòng dữ liệu, kiểm tra dòng thiếu cột, khoảng thời gian (timestamp nhỏ
nhất / lớn nhất), kiểm tra thứ tự thời gian, độ phủ số dòng theo giờ, khoảng thời gian của
từng nhãn tấn công (đối chiếu lịch chính thức của CIC), và phân bố `Flow Duration` (đơn vị
micro giây; giới hạn luồng của CICFlowMeter là 120 giây).
"""
from __future__ import annotations

import argparse
import csv
import json
import os
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

EXCEL_ROWS = 1_048_575
TS_FMT = "%d/%m/%Y %H:%M:%S"

# Lịch tấn công chính thức (https://www.unb.ca/cic/datasets/ids-2018.html, Table 2),
# ghi theo giờ địa phương của mạng giả lập (trang gốc không nêu múi giờ).
SCHEDULE = {
    "2018-02-14": [("FTP-BruteForce", "10:32", "12:09"), ("SSH-Bruteforce", "14:01", "15:31")],
    "2018-02-15": [("DoS-GoldenEye", "09:26", "10:09"), ("DoS-Slowloris", "10:59", "11:40")],
    "2018-02-16": [("DoS-SlowHTTPTest", "10:12", "11:08"), ("DoS-Hulk", "13:45", "14:19")],
    "2018-02-20": [("DDoS-LOIC-HTTP", "10:12", "11:17"), ("DDoS-LOIC-UDP", "13:13", "13:32")],
    "2018-02-21": [("DDoS-LOIC-UDP", "10:09", "10:43"), ("DDoS-HOIC", "14:05", "15:05")],
    "2018-02-22": [
        ("BruteForce-Web", "10:17", "11:24"),
        ("BruteForce-XSS", "13:50", "14:29"),
        ("SQL-Injection", "16:15", "16:29"),
    ],
    "2018-02-23": [
        ("BruteForce-Web", "10:03", "11:03"),
        ("BruteForce-XSS", "13:00", "14:10"),
        ("SQL-Injection", "15:05", "15:18"),
    ],
    "2018-02-28": [("Infiltration", "10:50", "12:05"), ("Infiltration", "13:42", "14:40")],
    "2018-03-01": [("Infiltration", "09:57", "10:55"), ("Infiltration", "14:00", "15:37")],
    "2018-03-02": [("Bot", "10:11", "11:34"), ("Bot", "14:24", "15:55")],
}

# Biên độ (micro giây) cho histogram thời lượng luồng `Flow Duration`.
DUR_EDGES = [0, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 60_000_000, 119_000_000, 120_000_001]
DUR_NAMES = ["<0", "<1ms", "1-10ms", "10-100ms", "0.1-1s", "1-10s", "10-60s", "60-119s", "119-120s", ">120s"]


def dur_bucket(us: float) -> str:
    """Phân loại thời lượng luồng (micro giây) vào khoảng histogram tương ứng."""
    if us < 0:
        return "<0"
    for i in range(1, len(DUR_EDGES)):
        if us < DUR_EDGES[i]:
            return DUR_NAMES[i]
    return ">120s"


def day_of(name: str) -> str:
    """Trích ngày ISO (YYYY-MM-DD) từ tên file CSV gốc."""
    d, m, y = name.split("-")[1:4]
    return f"{y[:4]}-{m}-{d}"


def _fmt_ts(t: datetime | None) -> str | None:
    """Định dạng timestamp sang chuỗi chuẩn ISO hoặc None."""
    return t.strftime("%Y-%m-%d %H:%M:%S") if t else None


def scan(path: Path) -> dict:
    """Quét toàn bộ một file CSV gốc và tổng hợp các chỉ số kiểm chứng."""
    n = n_bad_ts = n_header = n_back = n_short = 0
    tmin = tmax = prev = None
    first_ts, last_rows = [], []
    by_hour, labels = Counter(), Counter()
    lab_min, lab_max = {}, {}
    dur = defaultdict(Counter)  # nhãn -> khoảng thời lượng -> số dòng
    lab_hour = defaultdict(Counter)  # nhãn -> giờ -> số dòng

    with open(path, newline="", encoding="utf-8", errors="replace") as f:
        rd = csv.reader(f)
        header = next(rd)
        ncol = len(header)
        i_ts = header.index("Timestamp")
        i_dur = header.index("Flow Duration")
        i_lab = header.index("Label")
        for row in rd:
            if len(row) != ncol:
                n_short += 1
                continue
            if row[i_lab] == "Label":
                n_header += 1
                continue
            n += 1
            lab = row[i_lab]
            labels[lab] += 1
            try:
                ts = datetime.strptime(row[i_ts], TS_FMT)
            except ValueError:
                n_bad_ts += 1
                continue
            if prev is not None and ts < prev:
                n_back += 1
            prev = ts
            if len(first_ts) < 3:
                first_ts.append(row[i_ts])
            last_rows = (last_rows + [(row[i_ts], lab)])[-3:]
            tmin = ts if tmin is None or ts < tmin else tmin
            tmax = ts if tmax is None or ts > tmax else tmax
            h = ts.strftime("%m-%d %H")
            by_hour[h] += 1
            lab_hour[lab][h] += 1
            if lab not in lab_min or ts < lab_min[lab]:
                lab_min[lab] = ts
            if lab not in lab_max or ts > lab_max[lab]:
                lab_max[lab] = ts
            try:
                dur[lab][dur_bucket(float(row[i_dur]))] += 1
            except ValueError:
                dur[lab]["invalid"] += 1

    with open(path, "rb") as f:
        f.seek(-1, os.SEEK_END)
        ends_nl = f.read(1) == b"\n"

    day = day_of(path.name)
    total_rows = n + n_header + n_short
    return {
        "file": path.name,
        "day": day,
        "data_rows": total_rows,
        "rows_equal_excel_limit": total_rows == EXCEL_ROWS,
        "repeated_header_rows": n_header,
        "rows_wrong_column_count": n_short,
        "rows_bad_timestamp": n_bad_ts,
        "ends_with_newline": ends_nl,
        "ts_min": _fmt_ts(tmin),
        "ts_max": _fmt_ts(tmax),
        "rows_out_of_time_order": n_back,
        "first_ts": first_ts,
        "last_rows": last_rows,
        "rows_per_hour": dict(sorted(by_hour.items())),
        "labels": {
            lab: {
                "rows": c,
                "ts_min": _fmt_ts(lab_min.get(lab)),
                "ts_max": _fmt_ts(lab_max.get(lab)),
                "rows_per_hour": dict(sorted(lab_hour[lab].items())),
            }
            for lab, c in labels.most_common()
        },
        "flow_duration_buckets": {
            lab: {b: dur[lab][b] for b in DUR_NAMES + ["invalid"] if dur[lab][b]}
            for lab in labels
        },
        "schedule": SCHEDULE.get(day, []),
    }


def main():
    """Điểm vào CLI quét toàn bộ thư mục CSV gốc và xuất báo cáo JSON."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--data", default="data", help="Thư mục chứa 10 file CSV gốc")
    ap.add_argument("--out", default="results/data_checks.json", help="Đường dẫn file JSON đầu ra")
    a = ap.parse_args()

    files = sorted(Path(a.data).glob("*.csv"), key=lambda p: day_of(p.name))
    res = []
    for p in files:
        r = scan(p)
        res.append(r)
        print(
            f"{r['day']} rows={r['data_rows']:,} excel={r['rows_equal_excel_limit']} "
            f"ts={r['ts_min']}..{r['ts_max']} backwards={r['rows_out_of_time_order']:,} "
            f"last={r['last_rows'][-1]}",
            flush=True,
        )
    Path(a.out).write_text(json.dumps({"files": res}, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"wrote {a.out}")


if __name__ == "__main__":
    main()
