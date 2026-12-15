# `scripts/`: công cụ kiểm tra

Sáu công cụ chạy độc lập, dùng để kiểm chứng dữ liệu, thống kê và hệ thống. Không cần chạy khi demo. Các lệnh dưới đây chạy từ thư mục gốc của repo.

## `check_truncation.py`

Kiểm tra 10 file CSV gốc có bị cắt ở giới hạn số dòng của Excel không, còn đủ giờ dữ liệu không, giờ tấn công có khớp lịch công bố không. Chỉ cần Python, không cần Docker.

```powershell
python scripts/check_truncation.py --data data --out results/data_checks.json
```

## `check_labels.py`

Đối chiếu nhãn trong CSV gốc với tài liệu của Liu et al. (2022): FTP-BruteForce và SlowHTTPTest có thật sự gửi dữ liệu không, nhãn Infiltration có nằm trong khung giờ công bố không. Script còn đếm luồng ngắn của SSH-Bruteforce, Bot và giá trị cửa sổ TCP theo từng nhãn, để đối chiếu với Engelen et al. (2021). Chỉ cần Python, không cần Docker; chạy khoảng 5 phút.

```powershell
python scripts/check_labels.py --data data --out results/label_checks.json
```

## `stat_tests.py`

Kiểm định chênh lệch chi phí giữa 4 mô hình ở kịch bản 2 (Friedman, Wilcoxon có hiệu chỉnh Holm) và tính lại điểm kịch bản 1 khi cân thành phần nhãn cho giống tập đã khử trùng lặp. Chỉ đọc các file JSON trong `results/`, chạy vài giây, không cần thư viện ngoài.

```powershell
python scripts/stat_tests.py --out results/stat_tests.json
```

## `ablation_stats.py`

Tổng hợp và kiểm định thống kê thí nghiệm đối chứng bỏ 5 đặc trưng TCP trên kịch bản 2 qua 3 seed (`42`, `7`, `2024`): kiểm tra khớp toàn bộ 30 lần chia, tính chi phí trung bình trên 1.000 luồng và kiểm định Wilcoxon có cặp giữa mô hình 64 đặc trưng và 69 đặc trưng. Chỉ dùng thư viện chuẩn Python.

```powershell
python scripts/ablation_stats.py --out results/ablation_no_tcp/summary.json
```

## `plot_ablation.py`

Vẽ lại hình `results/figures/s2_ablation_no_tcp.png` từ `results/ablation_no_tcp/summary.json`: Recall@1:50 của 4 ngày tiêu biểu trước và sau khi bỏ 5 đặc trưng TCP, chi phí trung bình 10 ngày trên 1.000 luồng, kèm p-value Wilcoxon đã hiệu chỉnh Holm. Khi một seed lệch hẳn so với hai seed còn lại, giá trị của seed đó được ghi dọc trong cột. Cần `matplotlib`.

```powershell
python scripts/plot_ablation.py --summary results/ablation_no_tcp/summary.json --out results/figures/s2_ablation_no_tcp.png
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
