"""Kafka producer dùng cho ứng dụng web: phát lại luồng CSV hoặc đẩy file tải lên vào topic `flows`.

Các dòng được gửi đi với tên cột đã chuẩn hoá (`ids.schema.canon`) và giá trị chuỗi gốc;
job Spark streaming và mô hình đã lưu sẽ đảm nhiệm việc ép kiểu và làm sạch hệt như ở batch.

Chạy độc lập qua dòng lệnh:
    python -m app.producer --file /data/Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv --rate 500
"""
from __future__ import annotations

import csv
import io
import json
import os
import threading
import time
import uuid

from confluent_kafka import Producer

from ids import schema as S

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "flows")
NUMERIC = set(S.NUMERIC_COLUMNS)


def make_producer() -> Producer:
    """Khởi tạo Kafka Producer có gom lô và nén LZ4 để đạt thông lượng cao."""
    return Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "linger.ms": 20,
            "batch.num.messages": 5000,
            "queue.buffering.max.messages": 500000,
            "compression.type": "lz4",
        }
    )


def row_message(
    header: list[str],
    values: list[str],
    src: str,
    uid: str,
    row: int,
    day: str | None,
    job: str | None = None,
) -> bytes | None:
    """Đóng gói một dòng CSV thành bản tin JSON bytes để gửi lên Kafka (bỏ qua dòng lỗi/header lặp)."""
    if len(values) != len(header):
        return None
    d = dict(zip(header, values))
    label = d.get("label")
    if label is not None and label.strip() == "Label":  # Dòng tiêu đề lặp giữa file CSV
        return None
    f = {k: v for k, v in d.items() if k in NUMERIC}
    payload = {
        "uid": uid,
        "src": src,
        "job": job,
        "row": row,
        "day": day,
        "ts": int(time.time() * 1000),
        "label": label,
        "f": f,
    }
    return json.dumps(payload, separators=(",", ":")).encode()


def _send(producer: Producer, msg: bytes):
    """Đẩy một bản tin vào bộ đệm Kafka, tự chờ khi hàng đợi tạm đầy."""
    while True:
        try:
            producer.produce(TOPIC, msg)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.2)


class Replayer:
    """Luồng nền phát lại file CSV vào Kafka theo tốc độ cấu hình (luồng/giây)."""

    def __init__(self):
        self.thread: threading.Thread | None = None
        self.stop_evt = threading.Event()
        self.state: dict = {"running": False}

    def start(self, path: str, rate: int, start_pct: float = 0.0, limit: int | None = None):
        """Dừng phiên phát lại cũ (nếu có) và bắt đầu luồng phát lại mới."""
        self.stop()
        self.stop_evt.clear()
        self.state = {
            "running": True,
            "file": os.path.basename(path),
            "rate": rate,
            "start_pct": start_pct,
            "limit": limit,
            "sent": 0,
            "started_at": int(time.time() * 1000),
            "error": None,
        }
        self.thread = threading.Thread(
            target=self._run, args=(path, rate, start_pct, limit), daemon=True
        )
        self.thread.start()

    def stop(self):
        """Gửi tín hiệu dừng và đợi luồng phát lại thoát an toàn."""
        if self.thread and self.thread.is_alive():
            self.stop_evt.set()
            self.thread.join(timeout=10)
        self.state["running"] = False

    def _run(self, path: str, rate: int, start_pct: float, limit: int | None):
        try:
            day = S.day_from_filename(path)
            producer = make_producer()
            size = os.path.getsize(path)
            with open(path, newline="", encoding="utf-8", errors="replace") as fh:
                header = [S.canon(c) for c in next(csv.reader([fh.readline()]))]
                if start_pct > 0:
                    fh.seek(int(size * start_pct / 100.0))
                    fh.readline()  # Căn lại đúng ranh giới đầu dòng mới
                lineno = 0
                tick, per_tick = 0.1, max(1, int(rate * 0.1))
                t_next = time.perf_counter()
                reader = csv.reader(fh)
                while not self.stop_evt.is_set():
                    for _ in range(per_tick):
                        try:
                            values = next(reader)
                        except StopIteration:
                            self.stop_evt.set()
                            break
                        lineno += 1
                        msg = row_message(
                            header,
                            values,
                            "replay",
                            f"{day}-{int(start_pct * 100)}-{lineno}",
                            lineno,
                            day,
                        )
                        if msg:
                            _send(producer, msg)
                            self.state["sent"] += 1
                        if limit and self.state["sent"] >= limit:
                            self.stop_evt.set()
                            break
                    t_next += tick
                    time.sleep(max(0.0, t_next - time.perf_counter()))
            producer.flush(30)
        except Exception as e:  # Lưu lỗi để hiển thị trực tiếp lên dashboard
            self.state["error"] = repr(e)
        finally:
            self.state["running"] = False
            self.state["finished_at"] = int(time.time() * 1000)


def parse_upload(content: bytes, max_rows: int) -> tuple[list[str], list[list[str]]]:
    """Đọc và kiểm tra định dạng CSV chuẩn CICFlowMeter, giới hạn tối đa `max_rows` dòng."""
    text = content.decode("utf-8", errors="replace")
    reader = csv.reader(io.StringIO(text))
    header = [S.canon(c) for c in next(reader)]
    rows = []
    for i, values in enumerate(reader):
        if i >= max_rows:
            break
        rows.append(values)
    missing = [c for c in S.CANDIDATE_FEATURES if c not in header]
    if len(missing) > 10:
        raise ValueError(f"file thiếu {len(missing)} cột đặc trưng, ví dụ: {missing[:8]}")
    return header, rows


def start_upload_publish(
    header: list[str], rows: list[list[str]], job: str, on_done=None
):
    """Đẩy toàn bộ dòng đã kiểm tra của file tải lên vào Kafka trên một luồng nền."""

    def run():
        producer = make_producer()
        for i, values in enumerate(rows):
            msg = row_message(header, values, "upload", f"{job}-{i}", i, None, job)
            if msg:
                _send(producer, msg)
        producer.flush(60)
        if on_done:
            on_done()

    threading.Thread(target=run, daemon=True).start()


def publish_upload(
    content: bytes, job: str, max_rows: int, on_done=None
) -> tuple[int, list[str]]:
    """Kiểm tra file CSV tải lên và đẩy dữ liệu vào Kafka trong luồng nền."""
    header, rows = parse_upload(content, max_rows)
    start_upload_publish(header, rows, job, on_done=on_done)
    return len(rows), header


def new_job_id() -> str:
    """Sinh mã ngắn 12 ký tự hex cho mỗi tác vụ phân tích file."""
    return uuid.uuid4().hex[:12]


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="Phát lại file CSV CICFlowMeter lên Kafka.")
    ap.add_argument("--file", required=True, help="Đường dẫn tới file CSV cần phát lại")
    ap.add_argument("--rate", type=int, default=500, help="Tốc độ gửi (luồng/giây)")
    ap.add_argument("--start-pct", type=float, default=0.0, help="Vị trí bắt đầu theo % dung lượng file")
    ap.add_argument("--limit", type=int, default=None, help="Giới hạn tổng số luồng gửi")
    a = ap.parse_args()

    replayer = Replayer()
    replayer.start(a.file, a.rate, a.start_pct, a.limit)
    while replayer.state["running"]:
        time.sleep(2)
        print(replayer.state, flush=True)
    if replayer.state.get("error"):
        raise SystemExit(f"Phát lại thất bại: {replayer.state['error']}")
