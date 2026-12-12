"""Quy ước tên cột, ánh xạ nhãn và danh sách đặc trưng dùng chung cho batch và streaming.

Mọi nhánh xử lý (ETL, huấn luyện, chấm điểm streaming, tải file trên web) đều đi qua
các hằng số và hàm tại đây để bảo đảm mỗi luồng mạng luôn sinh ra cùng một vector đặc trưng.
"""
from __future__ import annotations

import re

# --------------------------------------------------------------------------------------
# Chuẩn hoá tên cột
# --------------------------------------------------------------------------------------


def canon(name: str) -> str:
    """Chuẩn hoá tên cột CSV về dạng snake_case (VD: 'Flow Byts/s' -> 'flow_byts_s')."""
    return re.sub(r"[^0-9a-z]+", "_", name.strip().lower()).strip("_")


# 79 cột đầu vào (không gồm Label) trong bộ CSV "Processed Traffic Data for ML Algorithms"
# (9/10 ngày). Riêng file Thuesday-20-02-2018 có thêm 4 cột: Flow ID, Src IP, Src Port, Dst IP.
RAW_COLUMNS = [
    "Dst Port", "Protocol", "Timestamp", "Flow Duration", "Tot Fwd Pkts", "Tot Bwd Pkts",
    "TotLen Fwd Pkts", "TotLen Bwd Pkts", "Fwd Pkt Len Max", "Fwd Pkt Len Min",
    "Fwd Pkt Len Mean", "Fwd Pkt Len Std", "Bwd Pkt Len Max", "Bwd Pkt Len Min",
    "Bwd Pkt Len Mean", "Bwd Pkt Len Std", "Flow Byts/s", "Flow Pkts/s", "Flow IAT Mean",
    "Flow IAT Std", "Flow IAT Max", "Flow IAT Min", "Fwd IAT Tot", "Fwd IAT Mean",
    "Fwd IAT Std", "Fwd IAT Max", "Fwd IAT Min", "Bwd IAT Tot", "Bwd IAT Mean", "Bwd IAT Std",
    "Bwd IAT Max", "Bwd IAT Min", "Fwd PSH Flags", "Bwd PSH Flags", "Fwd URG Flags",
    "Bwd URG Flags", "Fwd Header Len", "Bwd Header Len", "Fwd Pkts/s", "Bwd Pkts/s",
    "Pkt Len Min", "Pkt Len Max", "Pkt Len Mean", "Pkt Len Std", "Pkt Len Var",
    "FIN Flag Cnt", "SYN Flag Cnt", "RST Flag Cnt", "PSH Flag Cnt", "ACK Flag Cnt",
    "URG Flag Cnt", "CWE Flag Count", "ECE Flag Cnt", "Down/Up Ratio", "Pkt Size Avg",
    "Fwd Seg Size Avg", "Bwd Seg Size Avg", "Fwd Byts/b Avg", "Fwd Pkts/b Avg",
    "Fwd Blk Rate Avg", "Bwd Byts/b Avg", "Bwd Pkts/b Avg", "Bwd Blk Rate Avg",
    "Subflow Fwd Pkts", "Subflow Fwd Byts", "Subflow Bwd Pkts", "Subflow Bwd Byts",
    "Init Fwd Win Byts", "Init Bwd Win Byts", "Fwd Act Data Pkts", "Fwd Seg Size Min",
    "Active Mean", "Active Std", "Active Max", "Active Min", "Idle Mean", "Idle Std",
    "Idle Max", "Idle Min",
]
EXTRA_ID_COLUMNS = ["Flow ID", "Src IP", "Src Port", "Dst IP"]
LABEL_RAW = "Label"

# Các cột định danh bị loại để tránh rò rỉ dữ liệu (tránh mô hình học thuộc IP, cổng
# hay khung giờ tấn công cố định của mạng thí nghiệm).
ID_COLUMNS = [canon(c) for c in EXTRA_ID_COLUMNS + ["Dst Port", "Timestamp"]]

# 78 cột số (bao gồm dst_port, không tính timestamp)
NUMERIC_COLUMNS = [canon(c) for c in RAW_COLUMNS if c != "Timestamp"]

# Tập đặc trưng ứng viên: mọi cột số trừ cột định danh. Các cột hằng số sẽ được loại
# tiếp ở bước ETL dựa trên báo cáo chất lượng dữ liệu (xem etl.py -> meta.json).
CANDIDATE_FEATURES = [c for c in NUMERIC_COLUMNS if c not in ID_COLUMNS]

# --------------------------------------------------------------------------------------
# Ánh xạ nhãn & tên mô hình
# --------------------------------------------------------------------------------------

FAMILIES = ["Benign", "DoS", "DDoS", "BruteForce", "WebAttack", "Bot", "Infiltration"]
FAMILY_INDEX = {f: i for i, f in enumerate(FAMILIES)}

MODEL_NAMES = {
    "lr": "Logistic Regression",
    "dt": "Decision Tree",
    "rf": "Random Forest",
    "gbt": "Gradient-Boosted Trees",
}


def label_family(label: str | None) -> str:
    """Ánh xạ 15 nhãn gốc (kể cả lỗi chính tả gốc trong bộ dữ liệu) về 7 lớp (Benign và 6 họ tấn công)."""
    s = (label or "").strip().lower()
    if s in ("", "benign"):
        return "Benign"
    if "ddos" in s:
        return "DDoS"
    if s.startswith("dos"):
        return "DoS"
    if "xss" in s or "sql" in s or "web" in s:
        return "WebAttack"
    if "brute" in s or "ftp" in s or "ssh" in s:
        return "BruteForce"
    if s.startswith("bot"):
        return "Bot"
    if s.startswith("infil"):
        return "Infiltration"
    return "Other"


def day_from_filename(path: str) -> str:
    """Trích chuỗi ngày ISO từ tên file CSV (VD: 'Thuesday-20-02-2018_...csv' -> '2018-02-20')."""
    m = re.search(r"(\d{2})-(\d{2})-(\d{4})", path)
    if not m:
        raise ValueError(f"Không tìm thấy ngày trong tên file: {path}")
    d, mo, y = m.groups()
    return f"{y}-{mo}-{d}"


# Các đặc trưng ưu tiên hiển thị trước trên trang chi tiết cảnh báo.
KEY_FEATURES = [
    "protocol", "flow_duration", "tot_fwd_pkts", "tot_bwd_pkts", "totlen_fwd_pkts",
    "totlen_bwd_pkts", "flow_byts_s", "flow_pkts_s", "flow_iat_mean", "fwd_pkt_len_max",
    "syn_flag_cnt", "ack_flag_cnt", "init_fwd_win_byts", "init_bwd_win_byts",
]
