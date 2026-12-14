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


def is_data_row(header: list[str], values: list[str], label_idx: int | None = None) -> bool:
    """Dòng dữ liệu hợp lệ: đủ số cột và không phải dòng tiêu đề lặp giữa file CSV."""
    if len(values) != len(header):
        return False
    if label_idx is None:
        label_idx = header.index("label") if "label" in header else -1
    return label_idx < 0 or values[label_idx].strip() != "Label"


def row_message(
    header: list[str],
    values: list[str],
    src: str,
    uid: str,
    row: int,
    day: str | None,
    job: str | None = None,
    label_idx: int | None = None,
) -> bytes | None:
    """Đóng gói một dòng CSV thành bản tin JSON bytes để gửi lên Kafka (bỏ qua dòng lỗi/header lặp)."""
    if not is_data_row(header, values, label_idx):
        return None
    d = dict(zip(header, values))
    label = d.get("label")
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
        self._lock = threading.Lock()
        self.state: dict = {"running": False}

    def start(self, path: str, rate: int, start_pct: float = 0.0, limit: int | None = None):
        """Dừng phiên phát lại cũ (nếu có) và bắt đầu luồng phát lại mới."""
        with self._lock:
            self._stop_locked()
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

    def _stop_locked(self):
        if self.thread and self.thread.is_alive():
            self.stop_evt.set()
            self.thread.join(timeout=10)
        self.state["running"] = False

    def stop(self):
        """Gửi tín hiệu dừng và đợi luồng phát lại thoát an toàn."""
        with self._lock:
            self._stop_locked()

    def _run(self, path: str, rate: int, start_pct: float, limit: int | None):
        try:
            try:
                day = S.day_from_filename(path)
            except ValueError:
                day = None
            producer = make_producer()
            size = os.path.getsize(path)
            with open(path, "rb") as raw_fh:
                header_line = raw_fh.readline().decode("utf-8-sig", errors="replace")
                header = [S.canon(c) for c in next(csv.reader([header_line]))]
                label_idx = header.index("label") if "label" in header else -1
                if start_pct > 0:
                    raw_fh.seek(int(size * start_pct / 100.0))
                    raw_fh.readline()  # Căn lại đúng ranh giới đầu dòng mới theo byte
                text_fh = io.TextIOWrapper(raw_fh, encoding="utf-8", errors="replace", newline="")
                lineno = 0
                if rate < 10:
                    tick, per_tick = 1.0 / max(rate, 1), 1
                else:
                    tick, per_tick = 0.1, max(1, round(rate * 0.1))
                t_next = time.perf_counter()
                reader = csv.reader(text_fh)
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
                            f"{day or 'file'}-{int(start_pct * 100)}-{lineno}",
                            lineno,
                            day,
                            label_idx=label_idx,
                        )
                        if msg:
                            _send(producer, msg)
                            self.state["sent"] += 1
                        if limit and self.state["sent"] >= limit:
                            self.stop_evt.set()
                            break
                    now = time.perf_counter()
                    t_next = max(t_next + tick, now)
                    time.sleep(max(0.0, t_next - now))
                text_fh.detach()
            producer.flush(30)
        except Exception as e:  # Lưu lỗi để hiển thị trực tiếp lên dashboard
            self.state["error"] = repr(e)
        finally:
            self.state["running"] = False
            self.state["finished_at"] = int(time.time() * 1000)


def parse_upload(
    content: bytes,
    max_rows: int,
    required_features: list[str] | None = None,
) -> tuple[list[str], list[tuple[int, list[str]]], int, bool]:
    """Đọc và kiểm tra định dạng CSV chuẩn CICFlowMeter, giữ tối đa `max_rows` dòng hợp lệ.

    Trả về (tiêu đề, [(vị trí trong file, giá trị)], số dòng bị bỏ qua, có bị cắt bớt không).
    Dòng trống, dòng sai số cột và dòng tiêu đề lặp bị bỏ qua ngay tại đây, để số dòng báo cho
    người dùng luôn bằng số dòng thật sự được gửi vào Kafka.
    """
    text = content.decode("utf-8-sig", errors="replace")
    reader = csv.reader(io.StringIO(text))
    try:
        header = [S.canon(c) for c in next(reader)]
        if required_features:
            missing = [c for c in required_features if c not in header]
            if missing:
                raise ValueError(
                    f"file thiếu {len(missing)} đặc trưng mô hình yêu cầu, ví dụ: {missing[:8]}"
                )
        else:
            missing = [c for c in S.CANDIDATE_FEATURES if c not in header]
            if len(missing) > 10:
                raise ValueError(f"file thiếu {len(missing)} cột đặc trưng, ví dụ: {missing[:8]}")
        label_idx = header.index("label") if "label" in header else -1
        rows, skipped, truncated = [], 0, False
        for i, values in enumerate(reader):
            if not is_data_row(header, values, label_idx):
                skipped += 1
            elif len(rows) >= max_rows:
                truncated = True
                break
            else:
                rows.append((i, values))
    except StopIteration:
        raise ValueError("file rỗng") from None
    except csv.Error as e:
        raise ValueError(f"không đọc được nội dung CSV ({e})") from None
    if not rows:
        raise ValueError("file không có dòng dữ liệu hợp lệ nào")
    return header, rows, skipped, truncated


def start_upload_publish(
    header: list[str],
    rows: list[tuple[int, list[str]]],
    job: str,
    on_done=None,
    on_error=None,
):
    """Đẩy toàn bộ dòng đã kiểm tra của file tải lên vào Kafka trên một luồng nền."""

    def run():
        try:
            producer = make_producer()
            label_idx = header.index("label") if "label" in header else -1
            for i, values in rows:
                msg = row_message(
                    header, values, "upload", f"{job}-{i}", i, None, job, label_idx=label_idx
                )
                if msg:
                    _send(producer, msg)
            producer.flush(60)
            if on_done:
                on_done()
        except Exception as e:
            if on_error:
                on_error(repr(e))

    threading.Thread(target=run, daemon=True).start()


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
