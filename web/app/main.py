"""Serving layer: Backend FastAPI và giao diện web cho người vận hành SOC."""
from __future__ import annotations

import glob
import json
import os
import time
from datetime import timezone
from pathlib import Path

from bson import ObjectId
from fastapi import FastAPI, File, HTTPException, Query, UploadFile
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import PyMongoError

from . import producer as P

# --------------------------------------------------------------------------------------
# Cấu hình môi trường & khởi tạo ứng dụng
# --------------------------------------------------------------------------------------

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017")
DB = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)[os.environ.get("MONGO_DB", "ids")]
MODELS_DIR = Path(os.environ.get("MODELS_DIR", "/opt/ids/models"))
RESULTS_DIR = Path(os.environ.get("RESULTS_DIR", "/opt/ids/results"))
DATA_DIR = Path(os.environ.get("DATA_DIR", "/data"))
UPLOAD_MAX_ROWS = int(os.environ.get("UPLOAD_MAX_ROWS", "200000"))
UPLOAD_MAX_BYTES = int(os.environ.get("UPLOAD_MAX_BYTES", str(128 * 1024 * 1024)))
STATIC = Path(__file__).parent / "static"
DEFAULT_BINS = 1000
_JSON_CACHE: dict[Path, tuple[float, object]] = {}

app = FastAPI(
    title="IDS2018 — Phát hiện xâm nhập mạng nhạy chi phí",
    description="API phục vụ giám sát thời gian thực (Kafka + Spark Streaming), phân tích file CSV, cấu hình ngưỡng nhạy chi phí và xem kết quả thực nghiệm.",
    version="1.0.0",
)
app.add_middleware(GZipMiddleware, minimum_size=1024)
replayer = P.Replayer()


@app.middleware("http")
async def no_stale_pages(request, call_next):
    """Buộc trình duyệt kiểm tra lại ETag cho tài nguyên tĩnh để cập nhật giao diện tức thì."""
    resp = await call_next(request)
    if not request.url.path.startswith("/api/"):
        resp.headers["Cache-Control"] = "no-cache"
    return resp


@app.exception_handler(RequestValidationError)
async def validation_error_handler(_request, exc: RequestValidationError):
    """Chuẩn hoá thông báo lỗi dữ liệu đầu vào về dạng chuỗi gọn để giao diện web hiển thị rõ."""
    parts = []
    for e in exc.errors():
        loc = ".".join(map(str, e["loc"][1:])) or ".".join(map(str, e["loc"]))
        parts.append(f"{loc}: {e['msg']}" if loc else e["msg"])
    return JSONResponse(status_code=422, content={"detail": "; ".join(parts)})


# --------------------------------------------------------------------------------------
# Schema yêu cầu (Pydantic) cho Swagger /docs và kiểm tra đầu vào
# --------------------------------------------------------------------------------------


class ConfigUpdate(BaseModel):
    """Tham số cập nhật cấu hình chi phí và ngưỡng phát hiện thời gian thực."""

    c_fp: float | None = Field(None, ge=0.001, le=1e9, description="Chi phí một cảnh báo giả (False Positive)")
    c_fn: float | None = Field(None, ge=0.001, le=1e9, description="Chi phí bỏ sót một cuộc tấn công (False Negative)")
    threshold: float | None = Field(None, ge=0.0, le=1.0, description="Ngưỡng xác suất cảnh báo thủ công [0, 1]")
    use_optimal: bool = Field(False, description="Tự động tính ngưỡng tối ưu chi phí từ histogram validation")


class ReplayStart(BaseModel):
    """Tham số khởi chạy phiên phát lại lưu lượng mạng từ file CSV vào Kafka."""

    file: str = Field(..., min_length=1, description="Tên file CSV trong thư mục data/")
    rate: int = Field(500, ge=1, description="Tốc độ phát lại (luồng/giây, tự giới hạn tối đa 20.000)")
    start_pct: float = Field(0.0, ge=0.0, lt=100.0, description="Vị trí bắt đầu đọc theo % dung lượng file")
    limit: int | None = Field(None, gt=0, description="Số luồng tối đa cần phát lại (để trống = chạy hết file)")


# --------------------------------------------------------------------------------------
# Hàm tiện ích nội bộ
# --------------------------------------------------------------------------------------


def _json(path: Path):
    """Đọc file JSON UTF-8 nếu tồn tại (có cache theo mtime), ngược lại trả về None."""
    if not path.exists():
        return None
    mtime = path.stat().st_mtime
    cached = _JSON_CACHE.get(path)
    if cached and cached[0] == mtime:
        return cached[1]
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    _JSON_CACHE[path] = (mtime, data)
    return data


def _clean(doc: dict | None):
    """Chuyển trường `_id` của MongoDB sang chuỗi `id` để trả JSON sạch."""
    if doc and "_id" in doc:
        doc["id"] = str(doc.pop("_id"))
    return doc


def _iso(t):
    """Gắn múi giờ UTC cho datetime thuần của MongoDB để trình duyệt quy đổi đúng giờ địa phương."""
    if hasattr(t, "isoformat"):
        return (t if t.tzinfo else t.replace(tzinfo=timezone.utc)).isoformat()
    return t


def deploy_info() -> dict:
    """Đọc metadata mô hình đang triển khai từ `models/deploy.json`."""
    return _json(MODELS_DIR / "deploy.json") or {}


def get_config() -> dict:
    """Lấy cấu hình runtime hiện tại từ MongoDB (tự khởi tạo theo `deploy.json` nếu chưa có)."""
    cfg = DB.config.find_one({"_id": "runtime"})
    if not cfg:
        d = deploy_info()
        default_cfg = {
            "_id": "runtime",
            "threshold": d.get("default_threshold", 0.5),
            "c_fp": 1.0,
            "c_fn": float(d.get("default_ratio", 50)),
        }
        DB.config.update_one({"_id": "runtime"}, {"$setOnInsert": default_cfg}, upsert=True)
        cfg = DB.config.find_one({"_id": "runtime"}) or default_cfg
    cfg.pop("_id", None)
    return cfg


def optimal_threshold(ratio: float) -> float | None:
    """Tính ngưỡng cực tiểu hoá chi phí trên histogram validation của mô hình đang triển khai."""
    d = deploy_info()
    vh = d.get("val_hist")
    if not vh:
        # Không có histogram: tra cứu ngưỡng đã tính sẵn cho các tỷ lệ 1:10 / 1:50 / 1:100.
        thresholds = d.get("thresholds") or {}
        t = thresholds.get(str(int(ratio))) if float(ratio).is_integer() else None
        return float(t) if t is not None else None

    pos, neg = vh["pos"], vh["neg"]
    bins = len(pos) or int(d.get("bins", DEFAULT_BINS))
    total_pos, best, best_k = sum(pos), None, bins // 2
    tp = fp = 0
    # Duyệt ngưỡng từ cao xuống thấp: tại k, cảnh báo các bin >= k.
    for k in range(bins, -1, -1):
        if k < bins:
            tp += pos[k]
            fp += neg[k]
        cost = fp + ratio * (total_pos - tp)
        is_better = best is None or cost < best
        is_closer_tie = cost == best and abs(k - bins // 2) < abs(best_k - bins // 2)
        if is_better or is_closer_tie:
            best, best_k = cost, k
    return best_k / bins


# --------------------------------------------------------------------------------------
# Trạng thái hệ thống & cấu hình ngưỡng
# --------------------------------------------------------------------------------------


@app.exception_handler(PyMongoError)
async def mongo_error_handler(_request, exc: PyMongoError):
    """Trả lỗi 503 gọn gàng khi MongoDB tạm thời chưa sẵn sàng."""
    return JSONResponse(status_code=503, content={"detail": f"MongoDB tạm thời không khả dụng: {exc}"})


@app.get("/api/health", tags=["Hệ thống"], summary="Kiểm tra tình trạng API và MongoDB")
def health():
    """Kiểm tra nhanh kết nối MongoDB phục vụ giám sát và healthcheck."""
    DB.command("ping")
    return {"ok": True, "mongo": True}


@app.get("/api/status", tags=["Hệ thống"], summary="Trạng thái scorer, replayer và mô hình")
def status():
    """Trả về trạng thái hiện tại của job Spark streaming, replayer, cấu hình và mô hình."""
    sc = DB.scorer_status.find_one({"_id": "scorer"}) or {}
    sc.pop("_id", None)
    d = deploy_info()
    model_fields = (
        "binary_algorithm", "binary_algorithm_name", "selected_by",
        "default_threshold", "thresholds", "multiclass_model", "created", "test_metrics",
    )
    return {
        "scorer": sc,
        "replay": replayer.state,
        "config": get_config(),
        "model": {k: d.get(k) for k in model_fields},
        "server_time": int(time.time() * 1000),
    }


@app.get("/api/config", tags=["Hệ thống"], summary="Đọc cấu hình ngưỡng hiện tại")
def read_config():
    """Trả về cấu hình chi phí/ngưỡng hiện tại kèm ngưỡng tối ưu gợi ý."""
    cfg = get_config()
    cfg["optimal_threshold"] = optimal_threshold(cfg["c_fn"] / cfg["c_fp"])
    return cfg


@app.post("/api/config", tags=["Hệ thống"], summary="Cập nhật chi phí và ngưỡng cảnh báo")
def write_config(body: ConfigUpdate):
    """Lưu cấu hình mới vào MongoDB; job streaming đọc và áp dụng ở micro-batch kế tiếp."""
    cfg = get_config()
    if body.c_fp is not None:
        cfg["c_fp"] = body.c_fp
    if body.c_fn is not None:
        cfg["c_fn"] = body.c_fn

    if body.use_optimal:
        thr = optimal_threshold(cfg["c_fn"] / cfg["c_fp"])
        if thr is None:
            raise HTTPException(400, "deploy.json không có histogram validation cho tỷ lệ này")
        cfg["threshold"] = thr
    elif body.threshold is not None:
        cfg["threshold"] = body.threshold

    cfg["updated_at"] = int(time.time() * 1000)
    DB.config.update_one({"_id": "runtime"}, {"$set": cfg}, upsert=True)
    DB.config_history.insert_one(dict(cfg))
    return read_config()


@app.get("/api/deploy", tags=["Hệ thống"], summary="Thông tin chi tiết mô hình triển khai")
def deploy():
    """Trả về toàn bộ nội dung `deploy.json` (gồm histogram validation để vẽ biểu đồ ngưỡng)."""
    return deploy_info()


# --------------------------------------------------------------------------------------
# Giám sát trực tiếp & danh sách cảnh báo
# --------------------------------------------------------------------------------------


@app.get("/api/overview", tags=["Giám sát trực tiếp"], summary="Số liệu tổng quan và chuỗi cửa sổ")
def overview(
    src: str = Query("replay", description="Nguồn dữ liệu: replay, upload hoặc all"),
    windows: int = Query(90, ge=1, le=1000, description="Số cửa sổ 10 giây gần nhất cần trả về"),
):
    """Tổng hợp KPI, chi phí cộng dồn, độ trễ và chuỗi cửa sổ trong một lượt truy vấn MongoDB duy nhất."""
    cfg = get_config()
    q = {} if src == "all" else {"src": src}
    all_docs = list(DB.metrics.find(q, {"_id": 0}).sort("window_start", ASCENDING))

    keys = (
        "n", "alerts", "tp", "fp", "fn", "tn",
        "labeled", "latency_ms_sum", "queue_ms_sum", "batch_ms_sum",
    )
    tot = {k: 0 for k in keys}
    by_type: dict[str, int] = {}
    by_label: dict[str, int] = {}
    c_fp, c_fn = cfg["c_fp"], cfg["c_fn"]

    cum = 0.0
    win = []
    # Khi xem `src == "all"`, gộp các bản ghi cùng `window_start` (replay + upload) để không lặp mốc thời gian.
    if src == "all" and all_docs:
        merged: list[dict] = []
        for d in all_docs:
            if merged and merged[-1]["window_start"] == d["window_start"]:
                m = merged[-1]
                for k in keys:
                    m[k] = m.get(k, 0) + d.get(k, 0)
                for field in ("by_type", "by_label"):
                    dst = m.setdefault(field, {})
                    for t, n in (d.get(field) or {}).items():
                        dst[t] = dst.get(t, 0) + n
            else:
                copy_d = dict(d)
                copy_d["by_type"] = dict(d.get("by_type") or {})
                copy_d["by_label"] = dict(d.get("by_label") or {})
                merged.append(copy_d)
        all_docs = merged

    start_idx = max(0, len(all_docs) - windows)
    for idx, d in enumerate(all_docs):
        for k in keys:
            tot[k] += d.get(k, 0)
        for t, n in (d.get("by_type") or {}).items():
            by_type[t] = by_type.get(t, 0) + n
        for t, n in (d.get("by_label") or {}).items():
            by_label[t] = by_label.get(t, 0) + n
        cum += c_fp * d.get("fp", 0) + c_fn * d.get("fn", 0)
        if idx >= start_idx:
            win.append(
                {
                    "t": _iso(d["window_start"]),
                    "n": d.get("n", 0),
                    "alerts": d.get("alerts", 0),
                    "fp": d.get("fp", 0),
                    "fn": d.get("fn", 0),
                    "tp": d.get("tp", 0),
                    "cum_cost": cum,
                }
            )

    tp, fp, fn = tot["tp"], tot["fp"], tot["fn"]
    return {
        "config": cfg,
        "totals": tot,
        "precision": tp / (tp + fp) if tp + fp else None,
        "recall": tp / (tp + fn) if tp + fn else None,
        "cost": c_fp * fp + c_fn * fn,
        "avg_latency_ms": tot["latency_ms_sum"] / tot["n"] if tot["n"] else None,
        "avg_queue_ms": tot["queue_ms_sum"] / tot["n"] if tot["n"] else None,
        "avg_batch_ms": tot["batch_ms_sum"] / tot["n"] if tot["n"] else None,
        "by_type": by_type,
        "by_label": by_label,
        "windows": win,
        "replay": replayer.state,
    }


@app.get("/api/alerts", tags=["Giám sát trực tiếp"], summary="Tra cứu danh sách cảnh báo")
def alerts(
    limit: int = Query(50, ge=1, le=500),
    skip: int = Query(0, ge=0),
    type: str | None = None,
    src: str | None = None,
    min_p: float = Query(0.0, ge=0.0, le=1.0),
    outcome: str | None = None,
):
    """Lọc cảnh báo theo họ tấn công, nguồn, xác suất tối thiểu và kết quả TP/FP."""
    q: dict = {}
    if type:
        q["attack_type"] = type
    if src:
        q["src"] = src
    if min_p > 0:
        q["p_attack"] = {"$gte": min_p}
    if outcome == "fp":
        q["y_true"] = False
    elif outcome == "tp":
        q["y_true"] = True

    total = DB.alerts.count_documents(q) if q else DB.alerts.estimated_document_count()
    cur = DB.alerts.find(q, {"features": 0}).sort("scored_at", DESCENDING).skip(skip).limit(limit)
    return {"total": total, "items": [_clean(d) for d in cur]}


@app.get("/api/alerts/{alert_id}", tags=["Giám sát trực tiếp"], summary="Chi tiết một cảnh báo")
def alert_detail(alert_id: str):
    """Lấy đầy đủ thông tin và toàn bộ đặc trưng mạng của một cảnh báo theo mã."""
    try:
        doc = DB.alerts.find_one({"_id": ObjectId(alert_id)})
    except Exception:
        doc = None
    if not doc:
        raise HTTPException(404, "Không tìm thấy cảnh báo")
    return _clean(doc)


# --------------------------------------------------------------------------------------
# Điều khiển phát lại CSV & reset demo
# --------------------------------------------------------------------------------------


@app.get("/api/files", tags=["Phát lại dữ liệu"], summary="Danh sách file CSV sẵn có")
def files():
    """Liệt kê các file CSV CSE-CIC-IDS2018 trong thư mục dữ liệu."""
    return [
        {"name": os.path.basename(p), "size": os.path.getsize(p)}
        for p in sorted(glob.glob(str(DATA_DIR / "*.csv")))
    ]


@app.post("/api/replay/start", tags=["Phát lại dữ liệu"], summary="Bắt đầu phát lại vào Kafka")
def replay_start(body: ReplayStart):
    """Khởi chạy luồng phát lại CSV vào Kafka với tốc độ giới hạn an toàn [1, 20.000] luồng/giây."""
    name = os.path.basename(body.file)
    path = DATA_DIR / name
    if not path.exists():
        raise HTTPException(404, f"Không tìm thấy file {name} trong thư mục dữ liệu")
    rate = max(1, min(body.rate, 20000))
    replayer.start(str(path), rate, body.start_pct, body.limit)
    return replayer.state


@app.post("/api/replay/stop", tags=["Phát lại dữ liệu"], summary="Dừng phiên phát lại")
def replay_stop():
    """Dừng luồng phát lại đang chạy."""
    replayer.stop()
    return replayer.state


@app.get("/api/replay", tags=["Phát lại dữ liệu"], summary="Trạng thái phát lại hiện tại")
def replay_state():
    """Trả về trạng thái của phiên phát lại gần nhất."""
    return replayer.state


@app.post("/api/reset", tags=["Phát lại dữ liệu"], summary="Xoá dữ liệu demo trong MongoDB")
def reset():
    """Dừng phát lại và xoá sạch cảnh báo, chỉ số và lịch sử phân tích file trong MongoDB."""
    replayer.stop()
    for coll in ("alerts", "metrics", "upload_jobs", "upload_results"):
        DB[coll].delete_many({})
    DB.scorer_status.update_one(
        {"_id": "scorer"}, {"$set": {"total_rows": 0, "last_batch_rows": 0}}
    )
    return {"ok": True}


# --------------------------------------------------------------------------------------
# Phân tích file CSV tải lên (đi qua đúng luồng Kafka -> Spark)
# --------------------------------------------------------------------------------------


@app.post("/api/upload", tags=["Phân tích file"], summary="Tải lên file CSV để phân tích")
async def upload(file: UploadFile = File(...)):
    """Kiểm tra file CSV CICFlowMeter, tạo bản ghi job trước rồi đẩy dữ liệu vào Kafka."""
    chunks: list[bytes] = []
    total_bytes = 0
    while chunk := await file.read(1024 * 1024):
        total_bytes += len(chunk)
        if total_bytes > UPLOAD_MAX_BYTES:
            raise HTTPException(
                413,
                f"File vượt quá giới hạn {UPLOAD_MAX_BYTES // (1024 * 1024)} MB",
            )
        chunks.append(chunk)
    content = b"".join(chunks)

    req_features = deploy_info().get("features")
    try:
        header, rows, skipped, truncated = P.parse_upload(
            content, UPLOAD_MAX_ROWS, required_features=req_features
        )
    except ValueError as e:
        raise HTTPException(400, f"File CSV không hợp lệ: {e}")

    job = P.new_job_id()
    total_rows = len(rows)
    cfg_snapshot = get_config()
    # Ghi bản ghi job vào MongoDB trước khi chạy luồng gửi Kafka để tránh race condition.
    DB.upload_jobs.insert_one(
        {
            "_id": job,
            "filename": file.filename,
            "total": total_rows,
            "skipped": skipped,
            "scored": 0,
            "alerts": 0,
            "has_label": "label" in header,
            "created_at": int(time.time() * 1000),
            "published": False,
            "error": None,
            "config": cfg_snapshot,
        }
    )

    def mark_published():
        DB.upload_jobs.update_one({"_id": job}, {"$set": {"published": True}})

    def mark_error(err: str):
        DB.upload_jobs.update_one({"_id": job}, {"$set": {"error": err}})

    P.start_upload_publish(header, rows, job, on_done=mark_published, on_error=mark_error)
    return {"job": job, "total": total_rows, "skipped": skipped, "truncated": truncated}


@app.get("/api/uploads", tags=["Phân tích file"], summary="Danh sách 20 tác vụ tải file gần nhất")
def uploads():
    """Liệt kê lịch sử các file đã gửi phân tích gần đây."""
    return [_clean(d) for d in DB.upload_jobs.find().sort("created_at", DESCENDING).limit(20)]


@app.get("/api/uploads/{job}", tags=["Phân tích file"], summary="Kết quả phân tích của một file")
def upload_job(job: str, limit: int = Query(100, ge=1, le=1000)):
    """Tổng hợp tiến độ, ma trận nhầm lẫn (nếu có nhãn), histogram xác suất và top cảnh báo."""
    j = DB.upload_jobs.find_one({"_id": job})
    if not j:
        raise HTTPException(404, "Không tìm thấy tác vụ phân tích")
    j = _clean(j)

    agg = list(
        DB.upload_results.aggregate(
            [
                {"$match": {"job": job}},
                {
                    "$group": {
                        "_id": {"t": "$attack_type", "l": "$label", "a": "$alert"},
                        "n": {"$sum": 1},
                    }
                },
            ]
        )
    )
    by_type: dict[str, int] = {}
    conf = {"tp": 0, "fp": 0, "fn": 0, "tn": 0}
    for g in agg:
        t, lab, is_alert, n = g["_id"].get("t"), g["_id"].get("l"), g["_id"].get("a"), g["n"]
        if is_alert:
            key = t or "?"
            by_type[key] = by_type.get(key, 0) + n
        if lab and lab.strip():
            is_attack = lab.strip().lower() != "benign"
            conf[("tp" if is_attack else "fp") if is_alert else ("fn" if is_attack else "tn")] += n

    hist = [0] * 20
    bucket_agg = DB.upload_results.aggregate(
        [
            {"$match": {"job": job}},
            {
                "$bucket": {
                    "groupBy": "$p_attack",
                    "boundaries": [i / 20 for i in range(20)] + [1.01],
                    "default": "other",
                    "output": {"n": {"$sum": 1}},
                }
            },
        ]
    )
    for g in bucket_agg:
        if g["_id"] != "other":
            hist[min(int(round(g["_id"] * 20)), 19)] += g["n"]

    top = [
        _clean(d)
        for d in DB.upload_results.find({"job": job, "alert": True})
        .sort("p_attack", DESCENDING)
        .limit(limit)
    ]
    j.update(
        {
            "by_type": by_type,
            "confusion": conf if j.get("has_label") else None,
            "p_hist": hist,
            "top_alerts": top,
            "config": j.get("config") or get_config(),
        }
    )
    return j


# --------------------------------------------------------------------------------------
# Kết quả thực nghiệm (batch layer)
# --------------------------------------------------------------------------------------


@app.get("/api/experiments", tags=["Thực nghiệm"], summary="Toàn bộ dữ liệu JSON thực nghiệm")
def experiments():
    """Đọc các file kết quả JSON của batch layer để hiển thị trên trang Thực nghiệm."""
    out = {
        name: _json(RESULTS_DIR / f"{name}.json")
        for name in ("quality_report", "scenario1", "scenario2", "multiclass", "scalability")
    }
    out["deploy"] = {k: v for k, v in deploy_info().items() if k != "val_hist"}
    return out


# --------------------------------------------------------------------------------------
# Phục vụ 5 trang giao diện tĩnh (HTML / CSS / JS)
# --------------------------------------------------------------------------------------


def _page_handler(page_name: str):
    """Tạo handler trả về file HTML tĩnh ứng với từng trang giao diện."""

    def serve():
        return FileResponse(STATIC / f"{page_name}.html")

    return serve


for _page in ("index", "alerts", "upload", "experiments", "config"):
    app.add_api_route(
        "/" if _page == "index" else f"/{_page}",
        _page_handler(_page),
        include_in_schema=False,
    )
app.mount("/static", StaticFiles(directory=STATIC), name="static")
