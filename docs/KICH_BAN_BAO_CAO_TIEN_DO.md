# Kịch bản báo cáo tiến độ — Nhóm 26

Đề tài: Phát hiện xâm nhập mạng nhạy chi phí trên CSE-CIC-IDS2018 bằng Apache Spark và Kafka

> **Cập nhật 02/12/2026:** toàn bộ số liệu trong file này đã đổi sang lần chạy Colab Pro (kịch bản 1 và đa lớp: 100% train, cấu hình `full`; kịch bản 2: 50% train, cấu hình `fast`). Số của lần chạy 30% cũ không còn dùng.

Thời lượng gợi ý: 12 phút trình bày, 3 phút demo, sau đó hỏi đáp.
Phân công gợi ý: người 1 trình bày phần 1–5 (bài toán, dữ liệu, phương pháp); người 2 trình bày phần 6–8 (kết quả, demo, tiến độ). Cả hai đều phải nắm được **Phần B** và **Phần C**, vì giảng viên có thể hỏi bất kỳ ai.

---

## PHẦN A — Kịch bản từng slide

### Slide 1. Mở đầu (30 giây)

**Nói:**
> "CSE-CIC-IDS2018 là bộ dữ liệu phát hiện xâm nhập rất phổ biến, nhiều công trình báo cáo accuracy trên 99%. Nhóm em không đặt mục tiêu vượt con số đó. Nhóm em kiểm tra xem con số đó có đáng tin không, đánh giá mô hình theo chi phí vận hành thay vì accuracy, và triển khai thành hệ thống cảnh báo thời gian thực trên Spark và Kafka."

### Slide 2. Phạm vi bài toán (1 phút)

- **Đầu vào:** một luồng mạng với 69 đặc trưng thống kê do CICFlowMeter trích xuất (ban đầu 80 cột).
- **Đầu ra:** xác suất luồng là tấn công, họ tấn công dự đoán và quyết định có cảnh báo hay không.
- **Bài toán nhị phân:** tấn công hay bình thường. **Bài toán đa lớp:** 7 nhóm (Benign và 6 họ tấn công).
- **Ngoài phạm vi:**
  - Không trích đặc trưng từ gói tin thô (pcap).
  - Không triển khai trên mạng thật.
  - Không dùng học sâu.
  - Cụm Spark chạy trên một máy.

### Slide 3. Động lực và tiềm năng (1 phút)

- **Động lực:**
  - Theo khảo sát [1], phần lớn công trình không mô tả cách làm sạch dữ liệu và cách chia tập.
  - Theo [3], bộ dữ liệu có nhiều lỗi nhãn.
  - Accuracy không phản ánh đúng nhu cầu vận hành: bỏ sót một cuộc tấn công đắt hơn nhiều so với một báo động nhầm.
- **Tiềm năng:**
  - Giảm tải cảnh báo cho đội vận hành an ninh (SOC) nhờ ngưỡng chọn theo chi phí.
  - Quy trình kiểm tra trùng lặp và chia theo ngày dùng lại được cho bộ dữ liệu IDS khác.
  - Kết quả về "lạc quan giả" có thể phát triển thành bài báo.

### Slide 4. Nghiên cứu liên quan (1 phút)

Nhớ tên tác giả, năm và **vai trò** của từng bài:

| # | Bài báo | Dùng để làm gì |
|---|---|---|
| [1] | Leevy & Khoshgoftaar, 2020, *Journal of Big Data* | Khảo sát các mô hình trên CSE-CIC-IDS2018; chỉ ra khoảng trống về làm sạch và tái lập. Nhóm dùng làm mốc so sánh. |
| [2] | Sharafaldin và cộng sự, 2018, ICISSP | Bài gốc của bộ dữ liệu: cách sinh dữ liệu, lịch tấn công theo ngày, CICFlowMeter |
| [3] | Liu và cộng sự, 2022, IEEE CNS | Lỗi gán nhãn và lỗi đặc trưng trong bộ dữ liệu; đối chiếu với kết quả kiểm tra chất lượng của nhóm |
| [4] | Shafi và cộng sự, 2025, JNSM | Phiên bản sửa lỗi BCCC-CSE-CIC-IDS2018, khoảng 46 triệu bản ghi; dùng cho hướng phát triển |

### Slide 5. Bộ dữ liệu (1,5 phút) — thầy yêu cầu phân tích kỹ

- **Nguồn:** CIC và CSE Canada, năm 2018. Dựng một mạng giả lập có máy tấn công và tổ chức nạn nhân, ghi lại lưu lượng trong **10 ngày làm việc (14/02–02/03/2018)**. Số máy cụ thể lấy từ trang chính thức của bộ dữ liệu; kiểm tra lại trước khi đưa lên slide.
- **Định dạng:** 10 file CSV, mỗi file một ngày, tổng **6,9 GB**. Riêng file ngày 20/02 nặng 4 GB, có 7,9 triệu dòng và thêm 4 cột (Flow ID, Src IP, Src Port, Dst IP).
- **Đơn vị mẫu:** một **luồng mạng**, gồm các gói tin cùng IP nguồn/đích, cổng nguồn/đích và giao thức.
- **Độ dài:** mỗi luồng **tối đa 120 giây**. Giá trị `flow_duration` lớn nhất là 120.000.000 μs, đúng bằng giới hạn thời gian luồng (timeout) của CICFlowMeter.
- **Số mẫu:** 16.233.002 dòng; sau làm sạch còn 16.137.183; sau khử trùng lặp còn **10.819.647**.
- **Nhãn theo ngày** (cần thuộc, vì đây là nền tảng của kịch bản 2):

| Ngày | Tấn công | Họ |
|---|---|---|
| 14/02 | FTP-BruteForce, SSH-Bruteforce | BruteForce |
| 15/02 | DoS GoldenEye, Slowloris | DoS |
| 16/02 | DoS Hulk, SlowHTTPTest | DoS |
| 20/02 | DDoS LOIC-HTTP | DDoS |
| 21/02 | DDoS HOIC, LOIC-UDP | DDoS |
| 22/02, 23/02 | Brute Force-Web, XSS, SQL Injection (rất ít, tổng cộng khoảng 900 dòng) | WebAttack |
| 28/02, 01/03 | Infiltration | Infiltration |
| 02/03 | Bot | Bot |

- **Lỗi dữ liệu phát hiện được:**
  - 59 dòng tiêu đề bị lặp.
  - 95.760 dòng chứa NaN/Infinity (ở cột `flow_byts_s` và `flow_pkts_s`).
  - 14 dòng có thời lượng âm.
  - 8 cột hằng số.
  - Cột `init_fwd_win_byts` và `init_bwd_win_byts` có hàng triệu giá trị -1, nghĩa là "không có" chứ không phải lỗi.
- **Phát hiện cần kiểm chứng thêm:** 7/10 file có **đúng 1.048.575 dòng**, bằng giới hạn dòng của Excel trừ dòng tiêu đề, nên có thể đã bị cắt. Chỉ nói là "dấu hiệu", chưa khẳng định.

### Slide 6. Kiến trúc hệ thống (1 phút)

Kiến trúc Lambda gồm ba tầng:
- **Batch layer:** PySpark trên Google Colab (8 vCPU, 50 GB RAM). Luồng xử lý: CSV → làm sạch → Parquet → huấn luyện và đánh giá → lưu mô hình và ngưỡng.
- **Speed layer:** Docker gồm Kafka, cụm Spark standalone (1 master, 2 worker) và MongoDB. Bộ phát lại đọc CSV và đẩy vào topic `flows`. Spark Structured Streaming chấm điểm rồi ghi vào MongoDB.
- **Serving layer:** web FastAPI có 5 trang: Tổng quan, Cảnh báo, Phân tích file, Thực nghiệm, Cấu hình ngưỡng.

**Ý cần nhấn mạnh:** phần tiền xử lý nằm **bên trong** `PipelineModel` đã lưu, nên batch và streaming dùng đúng một phép biến đổi và không thể lệch nhau.

### Slide 7. Pipeline làm sạch dữ liệu (1 phút)

1. Đọc mọi cột dưới dạng chuỗi, chuẩn hóa tên cột, dùng `unionByName` để gộp file 84 cột với các file 80 cột.
2. Loại dòng tiêu đề lặp, loại dòng chứa NaN/Infinity.
3. Loại cột định danh (`flow_id`, `src_ip`, `src_port`, `dst_ip`, `dst_port`, `timestamp`) để **tránh rò rỉ thông tin**: mô hình có thể học thuộc "IP này là kẻ tấn công" thay vì học hành vi.
4. Loại 8 cột hằng số, còn **69 đặc trưng**.
5. Khử trùng lặp, đồng thời phát hiện các vector đặc trưng giống nhau nhưng khác nhãn.
6. Lưu Parquet **phân vùng theo ngày** (lưu theo cột, nén tốt, đọc nhanh, lọc theo ngày không phải quét hết dữ liệu).

Thời gian chạy toàn bộ trên Colab Pro khoảng 9,5 phút: đọc CSV 248 giây, báo cáo chất lượng 141 giây, ghi bản sạch 76 giây, ghi bản đã khử trùng lặp 102 giây.

### Slide 8. Phương pháp: mô hình (1,5 phút)

- **4 mô hình nhị phân** (Spark MLlib, cấu hình `full`):
  - Logistic Regression: 100 vòng lặp, regParam 1e-4.
  - Decision Tree: độ sâu 14.
  - Random Forest: 60 cây, độ sâu 14, mỗi cây dùng 70% mẫu, mỗi nút xét √69 ≈ 8 đặc trưng.
  - GBT: 60 vòng, độ sâu 6, bước học 0,1.
- **Biến đổi đặc trưng:** `sign(x)·log(1+|x|)`. Lý do:
  - Các cột byte/giây có giá trị tới cỡ 10⁹, làm Logistic Regression khó hội tụ.
  - Hàm log là đơn điệu nên **không ảnh hưởng mô hình cây**.
  - Giữ được giá trị -1 để phân biệt với 0.
  - Chỉ Logistic Regression cần thêm bước chuẩn hóa `StandardScaler`, và bước này chỉ fit trên tập train.
- **Trọng số lớp** `w_c = N / (K·N_c)`:
  - Bình thường ≈ 0,57, tấn công ≈ 4,08 (dữ liệu đã khử trùng lặp, 100% train).
  - Mô hình đa lớp dùng căn bậc hai của công thức này, giới hạn tối đa 100; WebAttack nhận trọng số 42,5.
- **Mô hình đa lớp:** Random Forest trên 7 nhóm.

### Slide 9. Phương pháp: thiết kế đánh giá (1,5 phút)

- **Kịch bản 1, chia ngẫu nhiên phân tầng 70/15/15:**
  - Mỗi dòng được gán vào train/val/test bằng hàm băm `xxhash64(rid, seed)`, nên kết quả chia cố định dù Spark quét lại dữ liệu bao nhiêu lần.
  - Ngưỡng cắt giống nhau cho mọi nhãn, nên tập chia tự động phân tầng theo nhãn.
  - Chạy hai lần: trên dữ liệu **giữ trùng lặp** và trên dữ liệu **đã khử trùng lặp**.
  - Đo rò rỉ: đếm số dòng test có bản sao (cùng đặc trưng và nhãn) trong tập train.
- **Kịch bản 2, leave-one-day-out:**
  - Huấn luyện trên 9 ngày (85% train, 15% validation), kiểm tra trên ngày còn lại; lặp đủ 10 ngày.
  - Mỗi lượt đánh dấu những họ tấn công có trong ngày test nhưng **chưa xuất hiện** khi huấn luyện: ngày 14/02 là BruteForce, ngày 02/03 là Bot.
- **Chỉ số chính:** PR-AUC, recall, precision, F1 và chi phí. **Không dùng accuracy** làm chỉ số chính.

### Slide 10. Phương pháp: tối ưu ngưỡng theo chi phí (1,5 phút) — trọng tâm

- **Công thức:** Cost = c_FP·FP + c_FN·FN, phân tích với các tỷ lệ c_FP : c_FN = 1:10, 1:50, 1:100.
- **Cơ sở lý thuyết (lý thuyết quyết định Bayes):** nếu xác suất p mô hình trả ra là chính xác, thì nên cảnh báo khi kỳ vọng chi phí bỏ sót lớn hơn kỳ vọng chi phí báo nhầm:
  p·c_FN > (1−p)·c_FP  ⟺  **p > c_FP / (c_FP + c_FN)**
  - Ngưỡng lý thuyết: 1:10 → 0,091; 1:50 → 0,020; 1:100 → 0,010.
- **Thực tế:** ngưỡng nhóm tìm được cao hơn: 0,399 / 0,130 / 0,080 (Random Forest, dữ liệu đã khử trùng lặp). Lý do:
  - Xác suất của Random Forest là tỷ lệ phiếu bầu của các cây, chưa được hiệu chỉnh.
  - Trọng số lớp đẩy xác suất tấn công lên cao.
  - Vì vậy phải **quét ngưỡng trên tập validation** thay vì dùng công thức.
- **Cách quét hiệu quả trên Spark:**
  - Gom xác suất dự đoán thành histogram 1000 khoảng cho từng nhãn, rồi đưa về driver.
  - Mảng nhỏ này cho ra TP/FP/FN/TN, PR-AUC và chi phí ở **mọi** ngưỡng k/1000 cùng lúc, không phải chạy lại Spark.
  - Web dùng chính mảng này cho thanh trượt tỷ lệ chi phí.
- **Chọn mô hình triển khai:** mô hình có chi phí validation thấp nhất ở tỷ lệ 1:50 là **Random Forest, ngưỡng 0,13**.

### Slide 11. Kết quả sơ bộ (2 phút)

Nói rõ điều kiện chạy: kịch bản 1 và đa lớp dùng 100% tập train; kịch bản 2 dùng 50% tập train (lấy mẫu phân tầng, giữ nguyên nhãn hiếm) với cấu hình `fast`; tập validation và test luôn giữ nguyên.

1. **Chất lượng dữ liệu:**
   - 32,95% bản ghi trùng lặp.
   - FTP-BruteForce giảm từ 193.354 xuống 53 dòng; SlowHTTPTest từ 139.890 xuống 55 dòng.
   - 657.632 dòng (21.602 nhóm) có cùng vector đặc trưng nhưng khác nhãn.
2. **RQ1, trùng lặp:**
   - Khi giữ trùng lặp, **35,72%** dòng test có bản sao trong tập train.
   - PR-AUC giảm ở cả 4 mô hình: Random Forest 0,9835 → 0,9678; Logistic Regression 0,8819 → 0,8385; Decision Tree giảm mạnh nhất 0,9764 → 0,8886.
3. **RQ2, ngày chưa thấy:**
   - Khả năng bắt họ tấn công chưa thấy **không ổn định, phụ thuộc mô hình**:
     - Ngày 14/02 (BruteForce chưa thấy): LR, DT, RF recall chỉ 0,001–0,003, riêng GBT đạt 1,0.
     - Ngày 02/03 (Bot chưa thấy): LR, DT, RF recall 0,96–0,998, riêng GBT chỉ 0,009.
   - Ngày 21/02 (HOIC, LOIC-UDP là nhãn mới trong họ DDoS đã biết): RF và GBT recall 1,0 nhưng FPR 0,995, tức là báo động gần hết; LR và DT có FPR 0,001 nhưng recall chỉ 0,025 và 0,157. Không mô hình nào thực sự phân biệt được.
   - **Recall phải đọc cùng FPR**: ngày 16/02, mọi mô hình có FPR 0,97–1,0, tức là báo động gần như toàn bộ luồng bình thường; ngày 20/02 FPR 0,43–0,60. Đây là dấu hiệu lưu lượng bình thường thay đổi theo ngày.
   - Ngày Infiltration (28/02, 01/03): recall không quá 0,33 ở mọi mô hình, dù họ này đã có trong train (ngày kia).
   - Random Forest có chi phí thấp nhất: trung bình 2.613 trên 1.000 luồng mỗi ngày (GBT 3.253, LR 4.707, DT 5.567); tổng 10 ngày 22,4 triệu so với 31,5 triệu của GBT.
   - Chỉ chạy một seed, nên kết quả từng ngày có thể dao động; chưa kết luận mô hình nào "phát hiện được tấn công mới".
4. **RQ3, chi phí:**
   - Random Forest trên dữ liệu đã khử trùng lặp: ở tỷ lệ 1:10, ngưỡng tối ưu giảm chi phí 2,6%; ở 1:50 giảm 34,3%; ở 1:100 giảm 54,5% (mọi mô hình: 0,5–7,6% / 10,7–34,3% / 35,4–54,5%).
   - Ngưỡng chọn trên validation cho chi phí test **489.789**, chỉ cao hơn **0,2%** so với ngưỡng tốt nhất có thể chọn nếu nhìn trước tập test (488.650). Điều này chứng minh **cách chọn ngưỡng tổng quát tốt**.
5. **Đa lớp:**
   - Weighted-F1 0,983 nhưng macro-F1 chỉ 0,772.
   - Infiltration: F1 0,21; 13.857 trên 16.982 dòng bị đoán là Benign.
   - WebAttack: recall 0,73 nhưng precision chỉ 0,126 vì 706 luồng bình thường bị đoán nhầm thành WebAttack (F1 0,22).

### Slide 12. Demo (3 phút)

Chuẩn bị trước: chạy `docker compose up -d --build` **trước giờ báo cáo**, mở sẵn http://localhost:8000 và http://localhost:8080.

1. **Trang Spark master (8080):** chỉ ra 2 worker và ứng dụng `ids-stream-scorer` đang chạy. Câu nói: "Job streaming chạy trên cụm Spark standalone gồm master và 2 worker, không phải ở chế độ local."
2. **Trang Tổng quan:** chọn file `Wednesday-14-02-2018`, bắt đầu từ khoảng 40% file, tốc độ 500–1000 luồng/giây, bấm phát lại. Chỉ ra cảnh báo tăng dần, TP/FP/FN, chi phí cộng dồn và độ trễ.
3. **Trang Cấu hình ngưỡng:** đổi tỷ lệ sang 1:10 và bấm "Áp dụng ngưỡng tối ưu". Quay lại trang Tổng quan cho thấy số FP giảm ngay ở micro-batch tiếp theo, không cần khởi động lại job.
4. **Trang Thực nghiệm:** kéo thanh trượt tỷ lệ chi phí để ngưỡng tối ưu của từng mô hình thay đổi theo.
5. **Phương án dự phòng:** nếu Docker lỗi khi demo, mở trang Thực nghiệm và các hình trong `results/figures/`. Nên quay sẵn một video demo.

### Slide 13. Tiến độ và kế hoạch (1 phút)

| Hạng mục | Trạng thái |
|---|---|
| Làm sạch và báo cáo chất lượng dữ liệu (toàn bộ 16,2 triệu dòng) | ✅ Xong |
| Kịch bản 1 (4 mô hình, giữ và khử trùng lặp, 3 tỷ lệ chi phí) | ✅ Xong với 100% train |
| Random Forest đa lớp | ✅ Xong với 100% train |
| Kịch bản 2 (leave-one-day-out) | ✅ Xong với 50% train, cấu hình `fast`; nên chạy thêm seed |
| Streaming Kafka → Spark → MongoDB | ✅ Chạy được |
| Web demo 5 trang | ✅ Xong |
| Benchmark Spark so với pandas/scikit-learn | ✅ Xong (39 lần chạy) |
| Đo độ trễ và thông lượng streaming | ✅ Đã đo độ trễ đầu-cuối (9,8–10,9 giây) với mô hình chưa thấy ngày phát lại |
| Đánh giá độc lập speed layer (ngày giữ lại) | ✅ 02/03, 14/02, 28/02 |
| Kiểm chứng dấu hiệu file bị cắt ở 1.048.575 dòng; phân bố thời lượng luồng | ⏳ Chưa làm |
| Báo cáo cuối kỳ (tuần 10) | ⏳ Chưa làm |

---

## PHẦN B — Kiến thức phải nắm chắc

### B1. Chỉ số đánh giá

- **Precision** = TP/(TP+FP): trong số cảnh báo, bao nhiêu là tấn công thật.
- **Recall** = TP/(TP+FN): trong số tấn công thật, bắt được bao nhiêu.
- **F1:** trung bình điều hòa của precision và recall.
- **FPR** = FP/(FP+TN): tỷ lệ luồng bình thường bị báo nhầm.
- **Vì sao dùng PR-AUC thay cho ROC-AUC:** khi lớp âm (bình thường) chiếm đa số, FPR luôn nhỏ vì mẫu số TN rất lớn. Do đó ROC-AUC trông đẹp dù số báo động nhầm tuyệt đối vẫn lớn. PR-AUC dựa trên precision nên phản ánh đúng gánh nặng cảnh báo.
- **Macro-F1 và weighted-F1:**
  - Macro-F1 là trung bình đều các lớp, nên lớp hiếm có trọng lượng bằng lớp lớn.
  - Weighted-F1 tính theo số mẫu, nên bị lớp Benign áp đảo.
  - Ví dụ của nhóm: weighted-F1 0,983 nhưng macro-F1 0,772, chứng tỏ có những lớp hiếm làm rất kém.

### B2. Thuật toán (giải thích được trong 2–3 câu mỗi thuật toán)

- **Logistic Regression:** mô hình tuyến tính, tính p = sigmoid(w·x + b). Nhanh, dễ giải thích nhưng chỉ tạo được ranh giới tuyến tính, nên kém nhất trong 4 mô hình.
- **Decision Tree:** chia dữ liệu theo ngưỡng đặc trưng sao cho các nhánh "thuần" nhất (đo bằng Gini). Dễ hiểu nhưng dễ overfit.
- **Random Forest (bagging):**
  - Nhiều cây, mỗi cây học trên một mẫu ngẫu nhiên của dữ liệu và chỉ xét một tập con đặc trưng (√69) ở mỗi nút; kết quả là bỏ phiếu.
  - Giảm phương sai, chống overfit tốt.
- **GBT (boosting):** các cây nông được học tuần tự, cây sau sửa sai cho cây trước. Thường chính xác hơn nhưng phải học tuần tự nên chậm hơn và dễ overfit vào phân bố của tập train.
- **Spark huấn luyện cây phân tán như thế nào:**
  - Mỗi đặc trưng được chia sẵn thành tối đa `maxBins` = 64 khoảng.
  - Mỗi executor tính thống kê trên phần dữ liệu (partition) của mình, rồi gộp lại để chọn điểm chia tốt nhất.
  - Dữ liệu không phải gom về một máy.

### B3. Spark

- **Lazy evaluation:** các phép biến đổi như `filter` hay `select` chỉ được ghi vào kế hoạch thực thi; Spark chỉ chạy khi gặp action như `count`, `write`, `collect`.
- **Partition:** dữ liệu được chia thành nhiều phần để xử lý song song.
- **`cache()`:** giữ tập train trong bộ nhớ, vì mỗi mô hình phải quét dữ liệu nhiều lần.
- **Parquet:** lưu theo cột, có nén, chỉ đọc những cột cần dùng. Phân vùng theo ngày giúp kịch bản 2 lọc theo ngày rất nhanh.
- **Vì sao chia tập bằng hàm băm mà không dùng `rand()`:** `rand()` có thể cho kết quả khác nhau mỗi lần Spark tính lại, khi đó một dòng có thể rơi vào cả train lẫn test. Hàm băm cho kết quả cố định, nên có thể tái lập.
- **`PipelineModel`:** gói các bước biến đổi đặc trưng và bộ phân lớp thành một đối tượng. Lưu một lần, nạp lại ở job streaming.

### B4. Kafka và Structured Streaming

- **Kafka:** hệ thống hàng đợi thông điệp phân tán. Bên gửi (producer) ghi vào **topic** (của nhóm là `flows`); topic chia thành **partition**; mỗi thông điệp có **offset**. Bên đọc (consumer) tự theo dõi offset nên có thể đọc lại.
- **Vì sao cần Kafka:** tách bên sinh dữ liệu khỏi bên xử lý, làm bộ đệm khi lưu lượng tăng đột biến, và cho phép phát lại.
- **Structured Streaming:** coi luồng dữ liệu như một bảng được thêm dòng liên tục, xử lý theo **micro-batch**. Cấu hình của nhóm:
  - `trigger = 2 seconds`: mỗi 2 giây xử lý một batch.
  - `maxOffsetsPerTrigger = 20000`: mỗi batch tối đa 20.000 thông điệp.
  - Dùng `foreachBatch` để ghi vào MongoDB.
- **Checkpoint:** lưu offset đã xử lý. Khi job khởi động lại, Spark đọc tiếp từ chỗ dừng mà không mất dữ liệu.
  - Lưu ý trung thực: nhóm ghi MongoDB bằng `insert_many`, nên khi một batch bị xử lý lại có thể sinh **bản ghi trùng**. Đây là đảm bảo *at-least-once*, chưa phải *exactly-once*.
  - Muốn đạt exactly-once cần ghi idempotent, ví dụ dùng `uid` của luồng làm `_id`.
- **Mỗi micro-batch làm 3 việc:**
  1. Đọc cấu hình ngưỡng mới nhất từ MongoDB.
  2. Chấm điểm bằng mô hình nhị phân và mô hình đa lớp.
  3. Ghi cảnh báo (`alerts`), kết quả file tải lên (`upload_results`) và bộ đếm theo cửa sổ 10 giây (`metrics`).

### B5. MongoDB và kiến trúc Lambda

- **Vì sao chọn MongoDB:** lưu tài liệu JSON có schema linh hoạt, mỗi cảnh báo kèm toàn bộ đặc trưng; ghi nhanh; truy vấn được theo chỉ mục (thời gian, loại tấn công).
- **Kiến trúc Lambda:**
  - Batch layer xử lý toàn bộ dữ liệu, chính xác nhưng chậm, dùng để huấn luyện.
  - Speed layer xử lý dữ liệu mới với độ trễ thấp, dùng để chấm điểm.
  - Serving layer phục vụ truy vấn cho web.

---

## PHẦN C — Bảng số liệu phải thuộc

| Nội dung | Con số |
|---|---|
| Kích thước dữ liệu | 10 file, 6,9 GB, 16.233.002 dòng |
| Sau làm sạch / sau khử trùng lặp | 16.137.183 / 10.819.647 |
| Tỷ lệ trùng lặp | 32,95% (5.317.536 dòng) |
| Cùng đặc trưng, khác nhãn | 657.632 dòng / 21.602 nhóm |
| Số đặc trưng dùng | 69 (từ 80 cột) |
| Thời lượng luồng tối đa | 120 giây |
| Dòng test có bản sao trong train (khi giữ trùng lặp) | 35,72% |
| PR-AUC của RF: giữ → khử trùng lặp | 0,9835 → 0,9678 |
| Mô hình triển khai | Random Forest, ngưỡng 0,13 (tỷ lệ 1:50) |
| Chỉ số trên test của mô hình triển khai | Recall 0,973, precision 0,470, FPR 15,4% |
| Mức giảm chi phí so với ngưỡng 0,5 (RF) | 1:10 2,6% · 1:50 34,3% · 1:100 54,5% |
| Ngưỡng theo validation so với ngưỡng tốt nhất trên test | 489.789 so với 488.650 (chênh 0,2%) |
| Kịch bản 2, tấn công chưa thấy | 14/02 BruteForce: chỉ GBT bắt (1,0), còn lại ≤ 0,003 · 02/03 Bot: LR/DT/RF 0,96–0,998, GBT 0,009 |
| Kịch bản 2, FPR | 16/02: 0,97–1,0 ở mọi mô hình · 20/02: 0,43–0,60 · 21/02 RF, GBT: 0,995 |
| Kịch bản 2, chi phí trung bình/1k luồng | RF 2.613 · GBT 3.253 · LR 4.707 · DT 5.567 |
| Recall các ngày Infiltration | không quá 0,33 |
| Đa lớp | weighted-F1 0,983, macro-F1 0,772 |
| Thời gian ETL toàn bộ | khoảng 9,5 phút (Colab Pro, 8 vCPU) |
| Thời gian huấn luyện RF (7,57 triệu dòng) | khoảng 985 giây |
| Ngày giữ lại (RF không thấy ngày đó, 1:50, dòng thô) | 02/03: recall 0,984, FPR 0,48 · 14/02: recall 0,754 (FTP 1,0, SSH 0,50), FPR 0,35 · 28/02: recall 0,505, FPR 0,45 |
| Cùng ngày, mô hình triển khai (đã thấy ngày đó) | recall 1,0 / 1,0 / 0,755, tức là bị thổi phồng |
| FPR: validation → ngày chưa thấy | 0,07–0,16 → 0,19–0,38 (theo vector) → 0,35–0,48 (dòng thô) |
| Chọn ngưỡng theo tần suất | FPR giảm ở cả 3 ngày (02/03 0,48 → 0,22) nhưng recall sụp (Bot 0,98 → 0,20, Infiltration 0,51 → 0,18); không dùng làm mặc định |
| Độ trễ đầu-cuối streaming | 9,8–10,9 giây = khoảng 4 giây chờ micro-batch + 6 giây xử lý |

**Hỏi: Sao FPR khi chạy thời gian thực cao hơn nhiều so với tập test (15,4%)?**
> "Có hai lý do, nhóm em đã tách được bằng thí nghiệm ngày giữ lại. Lý do chính là lưu lượng bình thường mỗi ngày một khác: cùng ngưỡng, FPR trên validation chỉ 0,07–0,16 nhưng sang ngày chưa thấy lên 0,19–0,38. Lý do phụ là trùng lặp: tập test tính mỗi vector một lần, còn dữ liệu thật lặp lại nhiều lần chính những luồng ngắn bị báo nhầm, nên FPR theo dòng thô lên 0,35–0,48. Nhóm em đã thử chọn ngưỡng theo tần suất trên 3 ngày: FPR giảm còn 0,07–0,22 nhưng bỏ sót phần lớn tấn công, nên không dùng."

---

## PHẦN D — Câu hỏi khó về tiến độ

**Hỏi: Sao kịch bản 2 chỉ huấn luyện trên 50% dữ liệu?**
> "Kịch bản 2 phải huấn luyện 4 mô hình × 10 fold, tức 40 lần, nên nhóm em dùng 50% tập train (lấy mẫu phân tầng, giữ nguyên nhãn hiếm) và cấu hình `fast` để vừa thời gian Colab. Tập test của mỗi fold là toàn bộ ngày bị giữ lại. Kịch bản 1 và đa lớp đã dùng 100% tập train."

**Hỏi: FPR 15,4%, tức 219 nghìn báo động nhầm, có quá nhiều không?**
> "Đó là ở tỷ lệ 1:50, khi giả định bỏ sót một tấn công đắt bằng 50 báo động nhầm, nên hệ thống chủ động báo nhiều hơn để đạt recall 97%. Nếu tổ chức chịu được ít báo động hơn, chỉ cần chọn 1:10 thì ngưỡng lên 0,399 và FPR giảm còn 1,9%. Trang Cấu hình cho phép đổi ngay khi hệ thống đang chạy. Chính sự đánh đổi này là lý do nhóm em đánh giá theo chi phí."

**Hỏi: Vì sao triển khai Random Forest mà không phải GBT?**
> "Nhóm em chọn theo chi phí trên tập validation ở tỷ lệ 1:50, và Random Forest thấp nhất. Ở kịch bản 2, Random Forest cũng có chi phí thấp nhất: trung bình 2.613 trên 1.000 luồng mỗi ngày, so với 3.253 của GBT. GBT dao động rất mạnh giữa các ngày: bắt trọn BruteForce ngày 14/02 nhưng gần như bỏ sót hết Bot ngày 02/03."

**Hỏi: Ngày 02/03, sao GBT bắt được Bot với recall chỉ 0,009 mà Logistic Regression lại được 0,968?**
> "Nhóm em đang phân tích. Giả thuyết là mô hình cây chia theo các khoảng giá trị đã thấy khi huấn luyện; đặc trưng của Bot rơi vào những khoảng mà trong train là lưu lượng bình thường. Logistic Regression thì ngoại suy tuyến tính nên tình cờ đẩy được Bot qua ngưỡng. Nhóm em sẽ kiểm tra bằng độ quan trọng đặc trưng."
>
> *Lưu ý: chỉ nói đây là giả thuyết, không khẳng định.*

**Hỏi: Sao không dùng SMOTE để xử lý mất cân bằng?**
> "SMOTE sinh mẫu giả bằng nội suy, trên 10 triệu dòng thì rất tốn kém và Spark MLlib không hỗ trợ sẵn. Hơn nữa, dữ liệu vốn đã có nhiều bản trùng; sinh thêm mẫu giả càng làm khó đánh giá trung thực. Nhóm em dùng trọng số lớp, cho tác dụng tương đương mà không phải thay đổi dữ liệu."

**Hỏi: Sao bỏ `dst_port`? Cổng đích là thông tin hữu ích mà.**
> "Đúng là hữu ích, nhưng trong dữ liệu giả lập mỗi kiểu tấn công gắn với một cổng cố định, ví dụ FTP là cổng 21. Mô hình sẽ học thuộc cổng thay vì học hành vi, và kẻ tấn công thật có thể đổi cổng dễ dàng. Nhóm em bỏ cột này để kết quả phản ánh khả năng thật của mô hình."

**Hỏi: Benchmark khả năng mở rộng có kết quả chưa?**
> "Đã xong 39 lần chạy trên Colab Pro (8 vCPU): Spark local 1, 2, 4, 8 core so với pandas/scikit-learn, trên 25%, 50%, 100% dữ liệu thật. Trên một máy, scikit-learn huấn luyện Random Forest nhanh hơn Spark ở mọi cấu hình (100% dữ liệu, 8 core: 233 so với 299 giây). Spark chỉ nhanh hơn pandas ở bước làm sạch khi chạy 100% dữ liệu với từ 4 core trở lên (806 và 681 so với 778 giây). Lợi thế của Spark là không phải nạp hết dữ liệu vào RAM: pandas cần khoảng 22 GB ở 100% dữ liệu và tăng tuyến tính theo kích thước."

**Hỏi: Hệ thống chạy trên một máy thì sao gọi là Big Data?**
> "Phần batch xử lý toàn bộ 16 triệu dòng, khoảng 6,9 GB, bằng Spark mà không lấy mẫu ở bước làm sạch. Phần streaming chạy trên cụm Spark gồm 1 master và 2 worker. Code giữ nguyên khi chuyển lên cụm nhiều máy. Benchmark cho thấy trên một máy với 16 triệu dòng, Spark chưa nhanh hơn rõ rệt; lợi thế của Spark là giới hạn bộ nhớ và khả năng mở rộng ra nhiều máy."

---

## PHẦN E — Những điểm không được nói sai

1. **Nói đúng điều kiện huấn luyện:** làm sạch và đánh giá trên toàn bộ dữ liệu; kịch bản 1 và đa lớp huấn luyện với 100% tập train (70% dữ liệu); kịch bản 2 với 50% tập train, cấu hình `fast`.
2. **Không khẳng định file bị cắt ở 1.048.575 dòng**, chỉ nói "có dấu hiệu, đang kiểm chứng".
3. **Không nói "Spark nhanh hơn pandas/scikit-learn"** trên một máy: số liệu benchmark không ủng hộ điều đó.
4. **Không nói hệ thống đạt exactly-once**: ghi MongoDB bằng `insert_many` nên chỉ là at-least-once.
5. **Không nói "mô hình phát hiện được tấn công chưa thấy"** hay "không phát hiện được": kết quả kịch bản 2 không ổn định, phụ thuộc mô hình và ngày; recall luôn phải đọc kèm FPR.
6. **Giả thuyết thì nói là giả thuyết**, ví dụ chuyện GBT bắt Bot kém.

---

## Việc nên làm trước buổi báo cáo

- [ ] Chạy thử demo đầy đủ ít nhất một lần, quay video dự phòng.
- [ ] Tính trung vị và phân bố của `flow_duration` để trả lời câu hỏi "độ dài mấy giây" cho đầy đủ.
- [ ] Kiểm chứng 7 file có đúng 1.048.575 dòng, đối chiếu với số luồng gốc hoặc với bản BCCC.
- [ ] Lấy số máy tấn công và máy nạn nhân từ trang chính thức của bộ dữ liệu cho slide 5.
- [ ] Nếu lần chạy với 100% train đã xong, cập nhật số liệu.
