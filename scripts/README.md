# `scripts/`: công cụ kiểm tra

Ba công cụ chạy độc lập, dùng để kiểm chứng dữ liệu và hệ thống. Không cần chạy khi demo. Các lệnh dưới đây chạy từ thư mục gốc của repo.

## `check_truncation.py`

Kiểm tra 10 file CSV gốc có bị cắt ở giới hạn số dòng của Excel không, còn đủ giờ dữ liệu không, giờ tấn công có khớp lịch công bố không. Chỉ cần Python, không cần Docker.

```powershell
python scripts/check_truncation.py --data data --out results/data_checks.json
```

## `check_skew.py`

Chấm điểm cùng một ngày theo hai đường: dữ liệu đã làm sạch (như lúc huấn luyện) và CSV gốc (như lúc chạy thời gian thực). Hai tỷ lệ cảnh báo trùng nhau nghĩa là hai phần xử lý dữ liệu giống nhau. Cần có `work/parquet/` và file CSV của ngày đó trong `data/`.

```powershell
docker compose --profile batch run --rm batch python3 scripts/check_skew.py --day 2018-02-14
```

## `stream_report.py`

Tổng hợp một lần phát lại từ MongoDB: số luồng, cảnh báo, độ chính xác và độ trễ. Cần hệ thống đang chạy. Đổi mốc `--since` thành giờ bắt đầu phát lại (giờ UTC).

```powershell
Get-Content scripts/stream_report.py | docker compose exec -T api python - --since 2026-12-02T04:30:00
```
