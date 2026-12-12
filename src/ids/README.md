# `src/ids/`: mã nguồn chính

Toàn bộ phần xử lý dữ liệu, huấn luyện mô hình và chấm điểm thời gian thực, viết bằng PySpark.

## Các file chạy theo thứ tự

| Thứ tự | File | Vai trò | Tạo ra |
|:---:|---|---|---|
| 1 | `etl.py` | Đọc 10 file CSV, loại dòng lỗi, khử trùng lặp | `work/parquet/`, `results/quality_report.json` |
| 2 | `train.py scenario1` | Kịch bản 1: chia dữ liệu ngẫu nhiên, so sánh 4 mô hình khi có và không có trùng lặp, chọn mô hình triển khai | `results/scenario1.json`, `models/binary/`, `models/deploy.json` |
| 3 | `train.py multiclass` | Huấn luyện mô hình nhận diện loại tấn công | `results/multiclass.json`, `models/multiclass_rf/` |
| 4 | `train.py scenario2` | Kịch bản 2: giấu lần lượt từng ngày để kiểm tra trên ngày chưa thấy | `results/scenario2.json` |
| 5 | `bench.py` | Đo thời gian và RAM của Spark so với pandas/scikit-learn | `results/scalability.json` |
| 6 | `explain.py` | Tìm lý do mô hình bỏ sót một số loại tấn công | `results/explain.json` |
| 7 | `holdout.py` | Huấn luyện mô hình không thấy ngày sẽ phát lại, để đánh giá phần thời gian thực | `results/holdout.json`, `work/models_holdout/` |
| 8 | `figures.py` | Vẽ biểu đồ và lập bảng tổng hợp | `results/figures/`, `results/summary.md` |

`stream_scorer.py` chạy riêng, khi bật hệ thống bằng Docker: nhận luồng mạng từ Kafka, chấm điểm bằng mô hình trong `models/`, ghi cảnh báo vào MongoDB.

## Các file dùng chung

Không chạy trực tiếp, được các file trên gọi tới.

| File | Vai trò |
|---|---|
| `schema.py` | Quy ước tên cột, gộp 15 nhãn gốc thành 7 lớp (bình thường và 6 họ tấn công) |
| `features.py` | Các bước biến đổi đặc trưng, nằm bên trong mô hình nên lúc huấn luyện và lúc chạy thật xử lý giống nhau |
| `evaluate.py` | Tính precision, recall, PR-AUC, chi phí và chọn ngưỡng cảnh báo |
| `spark_utils.py` | Khởi tạo Spark, đọc/ghi JSON, đo thời gian |
| `__init__.py` | Đánh dấu thư mục là một gói Python |

## Cách chạy

Cách chính là dùng notebook [colab_batch.ipynb](../../notebooks/colab_batch.ipynb) trên Google Colab. Chạy trên máy cá nhân bằng Docker, từ thư mục gốc của repo:

```powershell
docker compose --profile batch run --rm batch python3 -m ids.etl
docker compose --profile batch run --rm batch python3 -m ids.train scenario1
docker compose --profile batch run --rm batch python3 -m ids.figures
```

Lưu ý:

* Cần đủ dữ liệu trong `data/` ([cách tải](../../data/README.md)) và nên tắt hệ thống demo trước (`docker compose down`) để đủ RAM.
* Các lệnh này ghi đè `results/` và `models/` có sẵn trong repo. Muốn lấy lại bản gốc: `git checkout results models`.

Đầu mỗi file có phần mô tả và các tham số. Phương pháp chi tiết: [docs/PHUONG_PHAP.md](../../docs/PHUONG_PHAP.md).
