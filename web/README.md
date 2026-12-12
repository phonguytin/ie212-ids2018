# `web/`: trang web demo

Trang web cho người vận hành theo dõi cảnh báo, viết bằng FastAPI.

| File | Vai trò |
|---|---|
| `app/main.py` | Phần xử lý phía sau: đọc cảnh báo từ MongoDB, lưu ngưỡng, nhận file tải lên, trả dữ liệu cho các trang |
| `app/producer.py` | Phát lại file CSV vào Kafka với tốc độ tuỳ chọn, giả lập mạng đang hoạt động |
| `app/static/` | Giao diện của 5 trang |
| `Dockerfile` | Cách đóng gói trang web thành container |
| `requirements.txt` | Danh sách thư viện Python |

## Các trang trong `app/static/`

| File | Trang | Nội dung |
|---|---|---|
| `index.html` | Tổng quan | Phát lại dữ liệu, xem lưu lượng, cảnh báo, chi phí và độ trễ |
| `alerts.html` | Cảnh báo | Danh sách cảnh báo, lọc và xem chi tiết từng luồng |
| `upload.html` | Phân tích file | Tải file CSV lên để hệ thống chấm điểm |
| `experiments.html` | Thực nghiệm | Kết quả trong thư mục [results/](../results/README.md) |
| `config.html` | Cấu hình ngưỡng | Đổi chi phí và ngưỡng cảnh báo, có hiệu lực ngay ở lượt chấm điểm tiếp theo |
| `common.js`, `app.css` | Dùng chung | Thanh menu, hàm phụ; màu sắc và bố cục |

## Cách chạy

Trang web cần Kafka, MongoDB và Spark, nên chạy cùng cả hệ thống. Từ thư mục gốc của repo:

```powershell
docker compose up -d --build
```

* Trang web: http://localhost:8000
* Danh sách API: http://localhost:8000/docs
