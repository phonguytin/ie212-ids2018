# `results/figures/`: biểu đồ

Mười biểu đồ do `python -m ids.figures` và `ablation_no_tcp` vẽ từ các file JSON trong [results/](../README.md). Phần đầu tên file cho biết chủ đề: `quality_` là chất lượng dữ liệu, `s1_` là kịch bản 1, `s2_` là kịch bản 2.

## Chất lượng dữ liệu

### `quality_duplicates.png`

Tỷ lệ bản ghi trùng lặp bị loại theo từng nhãn. FTP-BruteForce và DoS-SlowHTTPTest gần như toàn bộ là bản sao.

![Tỷ lệ trùng lặp theo nhãn](quality_duplicates.png)

### `quality_rows_per_hour.png`

Phân bố số dòng theo giờ của từng ngày. Ngày 16/02 và 21/02 chỉ còn 1–2 giờ dữ liệu, nên kết quả kiểm tra trên hai ngày này cần đọc thận trọng.

![Phân bố dòng theo giờ](quality_rows_per_hour.png)

## Kịch bản 1: chia ngẫu nhiên

### `s1_prauc_dup_vs_dedup.png`

PR-AUC khi giữ và khi khử trùng lặp. Cả 4 mô hình đều giảm sau khi khử trùng lặp, tức là dữ liệu trùng làm kết quả trông tốt hơn thực tế. Trục đứng không bắt đầu từ 0.

![PR-AUC trước và sau khử trùng lặp](s1_prauc_dup_vs_dedup.png)

### `s1_cost_threshold_vs_05.png`

Chi phí ở ngưỡng mặc định 0,5 (xám) và ở ngưỡng tối ưu (xanh). Với Random Forest, chi phí giảm 2,6%, 34,3% và 54,5% ở các tỷ lệ 1:10, 1:50 và 1:100.

![Chi phí ở hai ngưỡng](s1_cost_threshold_vs_05.png)

### `s1_cost_curve.png`

Chi phí thay đổi theo ngưỡng, ở tỷ lệ 1:50. Điểm thấp nhất của Random Forest nằm gần 0,13, không phải 0,5. Trục đứng dùng thang log.

![Chi phí theo ngưỡng](s1_cost_curve.png)

## Kịch bản 2: ngày chưa thấy

### `s2_lodo_recall.png`

Bên trái là tỷ lệ phát hiện tấn công (recall, càng cao càng tốt), bên phải là tỷ lệ báo động nhầm (FPR, càng thấp càng tốt). Cần đọc cả hai bên: recall cao mà FPR gần 1 nghĩa là mô hình báo động gần như mọi luồng.

![Recall và FPR trên ngày chưa thấy](s2_lodo_recall.png)

### `s2_seed_stability.png`

Recall khi lặp lại với 3 seed. Ba điểm càng sát nhau thì kết quả càng ổn định. Decision Tree kém ổn định nhất, ví dụ ngày 14/02 và 02/03 dao động từ gần 0 đến gần 1.

![Độ ổn định theo seed](s2_seed_stability.png)

### `s2_ablation_no_tcp.png`

Đối chứng kịch bản 2 trước (69 đặc trưng) và sau khi bỏ 5 đặc trưng TCP (`init_fwd_win_byts`, `tot_fwd_pkts`, `fwd_header_len`, `fwd_seg_size_min`, `subflow_fwd_pkts`), trung bình 3 seed ở tỷ lệ 1:50. Ngày 14/02 GBT sụp đổ (1,000 → 0,002), xác nhận học đường tắt; ngược lại hai ngày DDoS 20–21/02 cải thiện rõ rệt. Tính chung 10 ngày, chi phí trên 1.000 luồng của LR giảm 33,5% và DT giảm 41,7%, còn RF và GBT tăng nhẹ (+6,0%, +3,0%); sau hiệu chỉnh Holm không mô hình nào khác biệt có ý nghĩa ở 1:50. Số ghi dọc trong cột là seed lệch hẳn so với hai seed còn lại (vd: RF ngày 02/03 seed 7 chỉ 0,43). Vẽ lại bằng `python scripts/plot_ablation.py`.

![Đối chứng bỏ 5 đặc trưng TCP](s2_ablation_no_tcp.png)

## Phân loại tấn công

### `multiclass_confusion.png`

Mỗi hàng là loại thật, mỗi cột là loại mô hình dự đoán; đường chéo càng gần 1 càng tốt. 82% luồng Infiltration bị nhận nhầm thành bình thường.

![Ma trận nhầm lẫn](multiclass_confusion.png)

## Khả năng mở rộng

### `scalability.png`

Thời gian chạy tổng (`wall_s`) theo lượng dữ liệu và số core, trên máy 50 GB RAM. Nét liền là Spark, nét đứt là pandas/scikit-learn; khớp với bảng tổng thời gian ở mục 5a của [summary.md](../summary.md).

![Khả năng mở rộng](scalability.png)
