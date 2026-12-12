# `notebooks/`: chạy trên Google Colab

`colab_batch.ipynb` chạy toàn bộ phần xử lý theo lô: làm sạch dữ liệu, huấn luyện, đo tốc độ và vẽ biểu đồ. Notebook không chứa thuật toán, chỉ gọi lần lượt các file trong [src/ids/](../src/ids/README.md).

| Mục | Nội dung | Thời gian trên Colab Pro |
|:---:|---|---|
| 0 | Thiết lập, chạy lại ở mỗi phiên | |
| 1 | Làm sạch, khử trùng lặp | 15 phút |
| 2 | Kịch bản 1: chia ngẫu nhiên | 2 giờ |
| 3 | Mô hình nhận diện loại tấn công | 18 phút |
| 4 | Kịch bản 2: ngày chưa thấy | 2 giờ 34 phút |
| 5 | So sánh tốc độ Spark và pandas/scikit-learn | 5 giờ 7 phút |
| 5b | Phân tích bổ sung | Khoảng 7 giờ (ước tính) |
| 6 | Biểu đồ, bảng tổng hợp | Dưới 1 phút |
| 7 | Kiểm tra và tải kết quả về | |

## Cách chạy

1. [Mở notebook trên Colab](https://colab.research.google.com/github/phonguytin/ie212-ids2018/blob/main/notebooks/colab_batch.ipynb).
2. Chọn runtime CPU, High-RAM.
3. Chạy lần lượt từ mục 0. Nếu bị ngắt phiên, chạy lại mục 0 rồi chạy tiếp mục đang dở.

Kết quả nằm trong Google Drive, tại `ie212-ids2018/colab_out/`. Repo đã có sẵn kết quả và mô hình, nên không cần chạy notebook để xem demo.
