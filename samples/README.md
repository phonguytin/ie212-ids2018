# `samples/`: dữ liệu mẫu

`sample_upload_bot.csv` là file để thử trang **Phân tích file** của web, không cần tải bộ dữ liệu 6,9 GB.

| Thông tin | Giá trị |
|---|---|
| Nguồn | Trích từ ngày 02/03/2018 của CSE-CIC-IDS2018 |
| Số luồng | 3.495 |
| Bình thường (`Benign`) | 2.537 |
| Tấn công (`Bot`) | 958 |
| Định dạng | CSV của CICFlowMeter, 80 cột |

## Cách dùng

1. Bật hệ thống: `docker compose up -d --build`.
2. Mở http://localhost:8000/upload và chọn file này.
3. Trang hiển thị tiến độ, số cảnh báo và so sánh với nhãn thật (cột `Label`).
