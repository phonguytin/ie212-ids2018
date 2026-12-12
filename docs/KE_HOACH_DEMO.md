# Kế hoạch Demo và Kịch bản Thuyết trình 10 phút (Nhóm 26)

Tài liệu này hướng dẫn cách trình bày trọn vẹn bài báo cáo cuối kỳ trong **10 phút** (20 slide + 3 phút demo trực tiếp trên hệ thống Docker thật), kèm danh sách chuẩn bị trước giờ bảo vệ, phương án dự phòng và bộ câu hỏi phản biện thường gặp.

---

## 1. Phân bổ thời gian 10 phút (Slide + Demo)

| Thời gian | Slide | Nội dung trọng tâm | Người nói gợi ý |
|---|:---:|---|---|
| 0:00 – 0:45 (45s) | 1 – 2 | Giới thiệu đề tài, phạm vi bài toán, 4 câu hỏi nghiên cứu (RQ1–RQ4) | Thành viên 1 |
| 0:45 – 1:45 (60s) | 3 – 4 | Động lực chọn đề tài, tổng quan 4 công trình liên quan & khoảng trống | Thành viên 1 |
| 1:45 – 2:45 (60s) | 5 – 6 | Phân tích bộ dữ liệu CSE-CIC-IDS2018 (16,23M luồng, kiểm định lỗi & trùng lặp) | Thành viên 1 |
| 2:45 – 4:15 (90s) | 7 – 9 | Phương pháp trọng tâm: kiến trúc, PipelineModel chống skew, tối ưu ngưỡng 1.000 bin, tối ưu 1 job streaming | Thành viên 2 |
| 4:15 – 6:30 (135s) | 10 – 15 | Kết quả thực nghiệm & phân tích ý nghĩa: RQ1, RQ3, Đa lớp 7 họ, RQ2 (LODO + 3 seed + mốc luôn cảnh báo), Holdout, RQ4 (50 GB & 8 GB OOM) | Thành viên 2 |
| **6:30 – 9:15 (165s)** | **16 – 17** | **DEMO TRỰC TIẾP HỆ THỐNG (2 phút 45 giây)** qua 5 trang web + Spark UI | **Thành viên 1 / 2** |
| 9:15 – 10:00 (45s) | 18 – 20 | Ý nghĩa thực tiễn, hạn chế trung thực, kết luận & hướng phát triển | Thành viên 1 |

> **Nguyên tắc vàng:** Không để hội đồng chờ màn hình đứng yên. Mọi bước làm nóng Spark và kiểm tra container đều làm **trước khi lên bảng**, và trong 15–20 giây Spark chấm file upload, người nói chuyển ngay sang giải thích trang Cấu hình ngưỡng rồi quay lại xem kết quả đã hoàn tất.

---

## 2. Checklist chuẩn bị trước giờ bảo vệ (10–15 phút trước khi lên trình bày)

1. **Giải phóng tài nguyên máy:** đóng bớt trình duyệt/ứng dụng nặng không cần thiết, cắm sạc và chọn chế độ nguồn *Best Performance* (tránh CPU bị bóp làm tăng độ trễ Spark).
2. **Kiểm tra hệ thống đã chạy sạch:**
   ```powershell
   docker compose up -d
   docker compose logs -f scorer
   ```
   Chờ đến khi thấy dòng `[scorer] running: model=Random Forest multiclass=yes topic=flows` rồi nhấn `Ctrl+C`.
3. **Làm nóng (warm-up) Spark executor trước khi vào phòng:**
   * Mở `http://localhost:8000/upload`, tải lên `samples/sample_upload_bot.csv`. Lần đầu sau khi bật sẽ mất khoảng 25–30 giây vì JVM khởi tạo và nạp mô hình vào executor; các lần sau chỉ còn khoảng 10–15 giây.
   * Sau khi thấy `3.495 / 3.495 · hoàn tất`, quay về `http://localhost:8000` bấm **Xoá dữ liệu demo** để bảng số liệu sạch về 0.
   * Kiểm tra trang **Cấu hình ngưỡng** đang ở mặc định `c_FP = 1`, `c_FN = 50`, ngưỡng `0,130`.
4. **Mở sẵn 5 tab trình duyệt theo đúng thứ tự trình diễn:**
   * Tab 1: `http://localhost:8000/experiments` (Thực nghiệm)
   * Tab 2: `http://localhost:8000/upload` (Phân tích file — để sẵn thư mục `samples/` trong hộp thoại chọn file)
   * Tab 3: `http://localhost:8000/config` (Cấu hình ngưỡng)
   * Tab 4: `http://localhost:8000/` (Tổng quan — chọn sẵn `Friday-02-03-2018`, tốc độ `1000`, bắt đầu từ `25%`)
   * Tab 5: `http://localhost:8080/` (Spark Master UI — cho thấy 2 worker và ứng dụng `ids-stream-scorer` đang chạy)
5. **Không lo mất mạng:** thư viện `chart.umd.min.js` đã đóng gói cục bộ trong `web/app/static/`, toàn bộ biểu đồ vẫn hiển thị bình thường khi phòng báo cáo không có Internet.

---

## 3. Kịch bản Demo trực tiếp (2 phút 45 giây — 5 bước mạch lạc)

### Bước 1 (30 giây) — Chứng minh tối ưu ngưỡng nhạy chi phí trên `/experiments`
* **Thao tác:** Mở Tab 1 (`http://localhost:8000/experiments`). Chỉ nhanh biểu đồ PR-AUC trước/sau khử trùng lặp và kéo thanh trượt tỷ lệ chi phí qua các nút `1:10` → `1:50` → `1:100`.
* **Lời nói:** *"Toàn bộ bảng và đường cong chi phí được tính trực tiếp từ histogram 1.000 bin của batch layer. Khi đổi tỷ lệ chi phí từ 1:10 lên 1:100, ngưỡng tối ưu dịch ngay từ 0,399 xuống 0,080 và mức tiết kiệm chi phí tăng từ 2,6% lên 54,5% mà không phải huấn luyện lại mô hình."*

### Bước 2 (35 giây) — Tải file CSV thật đi qua đúng luồng Kafka → Spark trên `/upload`
* **Thao tác:** Chuyển sang Tab 2 (`http://localhost:8000/upload`), chọn `samples/sample_upload_bot.csv`, bấm **Tải lên và chấm điểm**. Ngay khi thanh trạng thái báo *"Đã đưa 3.495 luồng vào Kafka"*, **chuyển luôn sang Tab 3** (không đứng chờ).
* **Lời nói:** *"File tải lên không chấm cục bộ trong FastAPI mà được đẩy thẳng vào topic `flows` của Kafka để chính job Spark Structured Streaming chấm điểm. Trong lúc Spark xử lý 3.495 luồng trong khoảng 10–15 giây, nhóm xin trình bày cơ chế đổi ngưỡng trực tiếp."*

### Bước 3 (35 giây) — Giải thích đường cong chi phí và đổi ngưỡng nóng trên `/config`
* **Thao tác:** Ở Tab 3 (`http://localhost:8000/config`), chỉ hai chấm xanh/đỏ trên đường cong chi phí validation. Thử kéo ngưỡng lên `0,500` (hoặc bấm **Đặt về 0,5**) để chỉ số ước lượng bên dưới nhảy ngay, sau đó bấm **Áp dụng ngưỡng tối ưu chi phí cho tỷ lệ này** để giữ nguyên `0,130` (hoặc nếu muốn minh họa đổi ngưỡng thực sự trên luồng đang chạy, có thể bấm *Đặt về 0,5* ngay trong Bước 4).
* **Lời nói:** *"Ngưỡng mới lưu vào MongoDB và Spark đọc lại ở mỗi micro-batch nên có hiệu lực ngay ở lượt chấm kế tiếp. Với tỷ lệ 1:50, nếu dùng ngưỡng mặc định 0,5 thì bỏ sót tới 50 luồng Bot trên file mẫu, làm chi phí tăng gấp hơn 2 lần (từ 1.139 lên 2.628)."*
* **Quay lại Tab 2 (`/upload`):** lúc này đã hiện **3.495 / 3.495 luồng · hoàn tất**, **2.097 cảnh báo**, **TP = 958, FP = 1.139, FN = 0** (bắt trọn 100% Bot).

### Bước 4 (50 giây) — Phát lại lưu lượng mạng thời gian thực trên `/` và xem chi tiết trên `/alerts`
* **Thao tác:**
  1. Chuyển sang Tab 4 (`http://localhost:8000/`), bấm **▶ Bắt đầu phát lại** (`Friday-02-03-2018`, `1.000 luồng/s`, từ `25%`).
  2. Chờ 8–10 giây thấy KPI, biểu đồ lưu lượng/cảnh báo theo cửa sổ 10 giây, chi phí cộng dồn, độ trễ trung bình và bảng cảnh báo mới nhất cập nhật liên tục.
  3. Bấm **■ Dừng** để tránh đẩy quá nhiều dữ liệu vào RAM khi chuyển sang phần hỏi đáp.
  4. Bấm vào một dòng cảnh báo `Bot` trong bảng *Cảnh báo mới nhất* -> tự mở trang `/alerts` kèm drawer chi tiết bên phải.
* **Lời nói:** *"Mỗi cảnh báo hiển thị đầy đủ xác suất tấn công, họ tấn công dự đoán kèm độ tin cậy từ mô hình 7 lớp, độ trễ từ lúc gửi vào Kafka đến khi ghi xong MongoDB, và toàn bộ 78 đặc trưng CICFlowMeter phục vụ phân tích viên SOC xác minh."*

### Bước 5 (15 giây) — Minh chứng hạ tầng xử lý phân tán trên Spark UI
* **Thao tác:** Mở nhanh Tab 5 (`http://localhost:8080/`).
* **Lời nói:** *"Phía sau trang web là cụm Spark standalone gồm 1 master, 2 worker đang chạy ứng dụng `ids-stream-scorer` với đúng 1 Spark job mỗi micro-batch."*

---

## 4. Phương án dự phòng khi có sự cố

| Tình huống bất ngờ | Cách xử lý trong 5 giây |
|---|---|
| Phòng báo cáo mất Wi-Fi | Hệ thống chạy hoàn toàn trên `localhost`, Chart.js đã đóng gói sẵn -> demo bình thường 100%. |
| Máy tính bị chậm / Spark mất > 20s để chấm | Đừng chờ màn hình trống: chuyển sang giải thích biểu đồ ở `/experiments` hoặc `/config` rồi quay lại; nếu quá chậm, mở ảnh chụp sẵn trong slide 16–17. |
| Docker chưa kịp khởi động hoặc lỗi cổng | Chạy `docker compose ps` kiểm tra; nếu cần reset sạch hoàn toàn: `docker compose down -v && docker compose up -d`. Lưu ý giữa các lần trình bày nên dùng `docker compose stop` / `start` thay vì `down -v`. |
| Hội đồng yêu cầu thử đổi ngưỡng ngay lúc đang phát lại | Giữ replay ở `500 luồng/s`, sang Tab 3 bấm **Đặt về 0,5**, quay lại Tab 4 chờ 1–2 micro-batch (~10s) sẽ thấy cột FP giảm mạnh và cột FN xuất hiện trên biểu đồ cửa sổ 10 giây. |

---

## 5. Bộ câu hỏi phản biện thường gặp và cách trả lời ngắn gọn

1. **Hội đồng: *"Trên file mẫu có tới 1.139 báo động nhầm (45% Benign), như vậy mô hình có quá tệ không?"***
   * **Trả lời:** Đây là đánh đổi có chủ đích của tỷ lệ chi phí **1:50** (1 lần bỏ sót đắt bằng 50 báo động nhầm). Với ngưỡng tối ưu `0,130`, mô hình bắt trọn **958/958 Bot (FN = 0)**, tổng chi phí = `1.139`. Nếu nâng ngưỡng lên `0,5`, FP giảm còn `128` nhưng bỏ sót `50` luồng Bot -> tổng chi phí tăng lên `128 + 50×50 = 2.628` (đắt hơn 2,3 lần). Người vận hành SOC có thể kéo ngưỡng cao hơn trên trang Cấu hình nếu tổ chức coi trọng giảm tải cảnh báo hơn.

2. **Hội đồng: *"Ở kịch bản 2 (ngày chưa thấy), cả 4 mô hình đều đắt hơn mốc 'luôn cảnh báo' (849), vậy mô hình có giá trị gì?"***
   * **Trả lời:** Thứ nhất, *"luôn cảnh báo"* không thể triển khai ngoài đời vì SOC bị ngập 100% lưu lượng; mốc này trông rẻ chỉ vì hàm chi phí tuyến tính chưa có ràng buộc giới hạn số cảnh báo và tỷ lệ tấn công trong bộ dữ liệu (~15%) cao hơn mạng thật rất nhiều. Thứ hai, ở kịch bản 1 (cùng phân bố), RF rẻ hơn gấp gần 3 lần mốc luôn cảnh báo (`489.789` so với `1.424.104`). Kết quả ở kịch bản 2 là phát hiện khoa học quan trọng: mô hình có giám sát mạnh trên tấn công đã biết nhưng không đủ tin cậy cho tấn công zero-day/chưa thấy, nên cần kết hợp thêm phát hiện bất thường.

3. **Hội đồng: *"Tại sao dùng Spark nếu trên máy 50 GB RAM thì scikit-learn nhanh hơn ở 4–8 core?"***
   * **Trả lời:** Đúng là khi dữ liệu nằm gọn trong RAM một máy, scikit-learn nhanh hơn theo tổng thời gian ở 4–8 core (`233 s` vs `299 s`). Nhưng điểm bùng phát của Spark là **giới hạn bộ nhớ**: trong thực nghiệm container **8 GB RAM**, cả pandas và scikit-learn đều bị hệ điều hành kill vì hết RAM ngay từ mốc **50% dữ liệu**, trong khi Spark xử lý trơn tru **100% dữ liệu (16,2 triệu luồng)** với RAM đỉnh ổn định ~6,2 GB nhờ xử lý theo phân vùng và spill ra đĩa. Hơn nữa, Spark cho phép dùng chung đúng 1 `PipelineModel` cho cả batch và Structured Streaming.

4. **Hội đồng: *"Tại sao điểm Infiltration trong mô hình 7 lớp chỉ đạt F1 = 0,21?"***
   * **Trả lời:** Nhóm đã kiểm tra trực tiếp bằng `ids.explain`: **40,9% số dòng Infiltration** (18,7% số vector) có 69 đặc trưng **trùng hệt** với lưu lượng Benign, trong đó 47.664 dòng mà vector đó xuất hiện dưới nhãn Benign nhiều hơn. Nguyên nhân (khớp nghiên cứu Liu et al., 2022) là bộ dữ liệu gán nhãn theo IP máy bị nhiễm nên cả lưu lượng bình thường của máy đó cũng mang nhãn Infiltration. Đây là giới hạn của chất lượng nhãn dữ liệu, không phải lỗi mô hình.

5. **Hội đồng: *"Tại sao ngưỡng tối ưu 1:50 là 0,130 chứ không phải 1/(1+50) = 0,020 theo Bayes?"***
   * **Trả lời:** Vì lúc huấn luyện nhóm có dùng trọng số lớp $w_1/w_0 = k \approx 7{,}16$ để xử lý mất cân bằng. Khi có trọng số lớp, ngưỡng Bayes lý thuyết dịch thành $t^* = \frac{k}{k+r} = \frac{7{,}16}{7{,}16+50} = 0{,}125$, gần như trùng khớp với ngưỡng thực nghiệm `0,130` (chênh chi phí chỉ 0,2%). Tương tự cho 1:10 (`0,417` vs `0,399`) và 1:100 (`0,067` vs `0,080`).

6. **Hội đồng: *"Làm sao đảm bảo batch và streaming không bị lệch đặc trưng (train/serve skew)?"***
   * **Trả lời:** Toàn bộ bước xử lý giá trị lỗi (`NaN`/`Infinity` -> `0`) và biến đổi `sign(x)·ln(1+|x|)` nằm trong `SQLTransformer` bên trong `PipelineModel` đã lưu. Producer chỉ gửi chuỗi gốc chuẩn hóa tên cột qua Kafka, Spark ép sang `double` rồi đưa thẳng vào `PipelineModel.transform()`. Nhóm cũng có script `scripts/check_skew.py` để đối chiếu trực tiếp hai đường.

7. **Hội đồng: *"Một số ngày 16/02 và 21/02 có FPR gần 100%, có phải mô hình hỏng không?"***
   * **Trả lời:** Nhóm đã viết `scripts/check_truncation.py` đối chiếu trực tiếp 10 file CSV gốc với lịch tấn công chính thức của CIC: 7/10 file có đúng `1.048.575` dòng (giới hạn dòng của Excel), và riêng hai file `16/02` và `21/02` chắc chắn bị thiếu dữ liệu, chỉ còn **1–2 giờ** ghi trong đúng khung giờ đang bị tấn công DoS/DDoS thay vì cả ngày 8h–17h. Vì vậy FPR gần 1 ở hai ngày này phản ánh dữ liệu bị cắt thiếu hơn là lỗi mô hình.
