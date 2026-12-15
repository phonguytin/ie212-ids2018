# `results/`: kết quả thực nghiệm

**Nên đọc [summary.md](summary.md) trước**: file này tổng hợp các bảng số liệu. Các file JSON là số liệu gốc, được dùng để vẽ biểu đồ và hiển thị trên trang Thực nghiệm của web.

| File | Nội dung | Tạo bởi |
|---|---|---|
| `summary.md` | Bảng tổng hợp kết quả | `ids.figures` |
| `figures/` | 10 biểu đồ, xem giải thích tại [figures/README.md](figures/README.md) | `ids.figures` |
| `quality_report.json` | Số dòng, dòng lỗi, tỷ lệ trùng lặp theo từng nhãn | `ids.etl` |
| `data_checks.json` | Kiểm tra file CSV gốc: có bị cắt mất dòng không, có đủ giờ không | `scripts/check_truncation.py` |
| `label_checks.json` | Đối chiếu nhãn FTP-BruteForce, SlowHTTPTest, Infiltration trong CSV gốc với Liu et al. (2022); đếm luồng ngắn và giá trị cửa sổ TCP theo nhãn, đối chiếu với Engelen et al. (2021) | `scripts/check_labels.py` |
| `stat_tests.json` | Kiểm định thống kê chi phí của 4 mô hình ở kịch bản 2; điểm của kịch bản 1 khi cân lại thành phần nhãn | `scripts/stat_tests.py` |
| `scenario1.json` | Kịch bản 1: chia ngẫu nhiên, có và không có trùng lặp | `ids.train scenario1` |
| `scenario2.json` | Kịch bản 2: kiểm tra trên ngày chưa thấy (seed 42) | `ids.train scenario2` |
| `seeds/s7/`, `seeds/s2024/` | Kịch bản 2 chạy lại với seed 7 và 2024, để xem kết quả có ổn định không | `ids.train scenario2 --seed` |
| `ablation_no_tcp/` | Thí nghiệm đối chứng bỏ 5 đặc trưng TCP qua 3 seed (`42`, `7`, `2024`) và bảng tổng hợp `summary.json` | `ids.train scenario2 --drop-features`, `scripts/ablation_stats.py` |
| `multiclass.json` | Kết quả phân loại 7 lớp (bình thường và 6 họ tấn công) | `ids.train multiclass` |
| `explain.json` | Lý do mô hình bỏ sót một số loại tấn công | `ids.explain` |
| `scalability.json` | Thời gian và RAM của Spark, pandas, scikit-learn trên máy 50 GB RAM | `ids.bench` |
| `scalability_mem8g.json` | Cùng phép đo, khi chỉ có 8 GB RAM | `ids.bench` |
| `holdout.json` | Đánh giá mô hình trên 3 ngày giữ lại, dùng cho phần thời gian thực | `ids.holdout` |
| `stream_eval.json` | Độ chính xác và độ trễ khi phát lại dữ liệu qua Kafka | Tổng hợp từ các lần phát lại |
| `stream_eval_1job.json` | Đo lại độ trễ bản 2 job và bản 1 job trên cùng dữ liệu và cấu hình, hai đợt | Tổng hợp từ các lần phát lại |

## Các từ viết tắt

| Từ | Nghĩa |
|---|---|
| `clean` / `dedup` | Dữ liệu đã làm sạch nhưng còn trùng lặp / đã khử trùng lặp |
| `LR`, `DT`, `RF`, `GBT` | Logistic Regression, Decision Tree, Random Forest, Gradient-Boosted Trees |
| `FP` / `FN` | Báo động nhầm / bỏ sót tấn công |
| `thr*` | Ngưỡng cảnh báo tối ưu theo chi phí |
| `1:50` | Một lần bỏ sót bị tính chi phí gấp 50 lần một báo động nhầm |
