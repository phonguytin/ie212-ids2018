# Phương pháp và chi tiết kỹ thuật

Tài liệu này giữ phần mô tả kỹ thuật chi tiết của đồ án. Phần giới thiệu, kiến trúc và hướng dẫn chạy xem tại [README.md](../README.md); hướng dẫn vận hành và xử lý sự cố xem tại [HUONG_DAN_CHAY.md](../HUONG_DAN_CHAY.md).

## Phương pháp

**Làm sạch** (`ids.etl`)
* Đọc mọi cột dạng chuỗi, đổi tên về dạng chuẩn (`Flow Byts/s` → `flow_byts_s`), `unionByName` để gộp file ngày 20/02 (84 cột) với 9 file còn lại (80 cột).
* Đánh dấu và loại các dòng tiêu đề bị lặp giữa file (`Label == "Label"`).
* Ép kiểu double; dòng chứa NaN, ±Infinity hoặc chuỗi không phải số bị loại (thống kê theo cột trong báo cáo).
* Loại các cột định danh `flow_id, src_ip, src_port, dst_ip, dst_port, timestamp` để mô hình không học thuộc IP/cổng/khung giờ tấn công của mạng thí nghiệm. Loại thêm các cột hằng số.
* Khử trùng lặp trên toàn bộ đặc trưng + nhãn (`groupBy` có `dup_count`), đồng thời đếm các vector đặc trưng giống hệt nhau nhưng mang nhãn khác nhau (nhiễu nhãn, xem Liu et al. 2022).

**Mô hình** (`ids.train`): Logistic Regression, Decision Tree, Random Forest, GBT cho bài toán nhị phân; Random Forest cho bài toán 7 lớp (bình thường và 6 họ tấn công). Mỗi mô hình là một `PipelineModel` gồm `SQLTransformer` (điền 0 cho giá trị lỗi, `sign(x)·log(1+|x|)`), `VectorAssembler`, `StandardScaler` (chỉ cho LR, chỉ fit trên train) và bộ phân lớp. Vì phần tiền xử lý nằm trong mô hình nên batch và streaming dùng cùng một phép biến đổi. Trọng số lớp `N / (K·N_c)` tính trên tập train. Elkan (2001) khuyên cách khác: huấn luyện trên dữ liệu nguyên trạng rồi chỉ chỉnh ngưỡng. Nhóm giữ trọng số lớp để có một cách làm chung cho cả 4 mô hình và cho bài toán 7 lớp, rồi dời ngưỡng theo Định lý 1 của bài báo (`k/(k+r)`, k ≈ 7,16); chưa so sánh trực tiếp hai cách.

**Đánh giá**
* Kịch bản 1: chia train/val/test 70/15/15 theo hash của id dòng (cùng điểm cắt cho mọi nhãn nên phân tầng theo nhãn), chạy trên dữ liệu có trùng lặp và đã khử trùng lặp. Báo cáo thêm tỷ lệ dòng test có bản sao y hệt trong train.
* Kịch bản 2: leave-one-day-out trên dữ liệu đã khử trùng lặp. Mỗi ngày test được đánh dấu các họ tấn công chưa xuất hiện trong 9 ngày huấn luyện. Lặp lại với 3 seed (42 trên Colab, 7 và 2024 trên Docker local); seed đổi cách chia train/validation và nửa tập train được lấy mẫu, ngày test và tham số mô hình giữ nguyên. Vì `rid` phụ thuộc cách Spark chia partition, cách chia còn khác nhau giữa hai máy.
* Chỉ số: precision, recall, F1, PR-AUC, ROC-AUC, chi phí và recall/chi phí bỏ sót của từng loại tấn công.

**Tối ưu chi phí**: mỗi tập dự đoán được thu gọn trên Spark thành histogram P(tấn công) 1000 bin theo nhãn, từ đó tính FP/FN cho mọi ngưỡng `k/1000` cùng lúc. Ngưỡng tối ưu được chọn trên **validation** cho các tỷ lệ c_FP:c_FN = 1:10, 1:50, 1:100 rồi áp lên test và so với ngưỡng 0,5. Mô hình triển khai là mô hình có chi phí validation nhỏ nhất ở tỷ lệ 1:50 (kịch bản 1, dữ liệu khử trùng lặp).

**Ngày giữ lại** (`ids.holdout`): Random Forest huấn luyện trên 9 ngày, chấm trên **toàn bộ dòng thô** của ngày còn lại (đúng như khi phát lại vào Kafka). Cùng một mô hình, ngưỡng được chọn trên validation theo hai cách: mỗi vector đặc trưng tính một lần, hoặc tính theo số lần vector đó xuất hiện trong dữ liệu thô. Mô hình được lưu kèm `deploy.json` để chạy trên speed layer.

**Độ trễ streaming**: đo từ lúc gửi vào Kafka đến khi micro-batch đã chấm điểm và ghi xong cảnh báo, tách thành thời gian chờ trong Kafka và thời gian xử lý batch (`results/stream_eval.json`). Ở đợt đo trong `stream_eval.json`, mỗi micro-batch chạy 2 job Spark (giảm từ 6 job ở bản đầu): một lượt `foreachPartition` ghi cảnh báo và kết quả upload, một lượt `groupBy` tính mọi bộ đếm; thời gian xử lý giảm từ khoảng 12 s xuống 6–7 s với mô hình triển khai và từ 6 s xuống 3,3 s với mô hình nhị phân, kết quả chấm điểm giống hệt. Bản mã nguồn hiện tại tiếp tục gộp thành đúng **1 job Spark duy nhất** mỗi micro-batch (`mapPartitions` vừa ghi idempotent vào MongoDB vừa gom bộ đếm theo cửa sổ trên từng phân vùng, đồng thời bỏ cột trung gian trước khi cache và không mang map đặc trưng cho luồng không cảnh báo) để giảm thêm một lượt broadcast mô hình RF (~35 MiB) mỗi batch; đo lại trên cùng dữ liệu và cấu hình ngày 13/12/2026, độ trễ giảm từ 30,6 xuống 14,7 giây (400 luồng/giây) và từ 39,9 xuống 16,0 giây (1.000 luồng/giây), kết quả chấm điểm giống hệt (`results/stream_eval_1job.json`; lúc đo máy chạy hai cụm Docker nên số tuyệt đối cao hơn `stream_eval.json`). Đợt đo ngày 14/12/2026 chỉ bật một cụm, mỗi mức hai lượt, cho 19,0 xuống 13,6 giây (400 luồng/giây) và 22,4 xuống 17,7 giây (1.000 luồng/giây): bản 1 job vẫn nhanh hơn, nhưng mức giảm khác nhau giữa hai đợt nên chỉ dùng để tham khảo. Batch đầu tiên sau khi khởi động scorer chậm hơn do nạp mô hình vào executor, nên trước khi demo hãy phát lại vài nghìn luồng để làm nóng.

**Khả năng mở rộng**: dữ liệu thật lấy mẫu lồng nhau 25% ⊂ 50% ⊂ 100% (không nhân bản dữ liệu giả). Mỗi lần đo chạy trong một tiến trình riêng, ghi thời gian và RAM đỉnh của cả cây tiến trình (gồm JVM). Lần chạy bị hệ điều hành kill được ghi `oom`, lần chạy quá giờ ghi `timeout`.

## Các phân tích bổ sung trên Docker local

Chạy bằng dịch vụ `batch`, cần Parquet ở `work/parquet` (tải bản sao lưu `MyDrive/ie212_parquet` của notebook về thư mục này).

```powershell
# kịch bản 2 lặp lại với seed khác (khoảng 1,5 giờ mỗi seed trên 12 core)
$env:SPARK_DRIVER_MEMORY="10g"; docker compose --profile batch run --rm batch python3 -m ids.train scenario2 --preset fast --train-frac 0.5 --seed 7 --results results/seeds/s7 --resume
# giải thích kịch bản 2 (khoảng 20 phút)
docker compose --profile batch run --rm batch python3 -m ids.explain all
# benchmark RQ4 trong container giới hạn 8 GB (cần chạy ids.bench prepare trước, khoảng 1 giờ)
docker run --rm -m 8g --memory-swap 8g --entrypoint python3 -v "${PWD}:/opt/ids" -w /opt/ids ids2018-spark:4.0.1 -m ids.bench all --fracs 0.25,0.5,1.0 --cores 4 --spark-mem 5g --out results/scalability_mem8g.json --note "Docker container -m 8g (no swap), Spark driver 5g"
# kiểm chứng CSV gốc (chạy được không cần Docker)
python scripts/check_truncation.py --data data --out results/data_checks.json
python scripts/check_labels.py --data data --out results/label_checks.json
# kiểm định thống kê kịch bản 2, cân lại thành phần nhãn kịch bản 1 và đối chứng bỏ 5 đặc trưng TCP (vài giây, chỉ đọc JSON trong results/)
python scripts/stat_tests.py --out results/stat_tests.json
python scripts/ablation_stats.py --out results/ablation_no_tcp/summary.json
```

## Đối chiếu mục tiêu đề cương

| Mục tiêu | Thực hiện |
|---|---|
| Pipeline PySpark trên toàn bộ ~16 triệu luồng, làm sạch, khử trùng lặp, Parquet | `ids.etl` → `work/parquet/{clean,dedup}/day=*`, `results/quality_report.json` |
| So sánh 4 thuật toán MLlib theo chi phí | `ids.train scenario1/scenario2`, `results/scenario*.json`, trang Thực nghiệm |
| Tác động của chất lượng dữ liệu và cách chia | Kịch bản 1 (có / không trùng lặp), kịch bản 2 (theo ngày), báo cáo chất lượng |
| Khả năng mở rộng trên dữ liệu thật | `ids.bench`, `results/scalability.json`, `figures/scalability.png`; khi giới hạn 8 GB: `results/scalability_mem8g.json` |
| Kafka + Structured Streaming + MongoDB | `ids.stream_scorer`, `docker-compose.yml` |
| Web demo cho người vận hành | `web/app` (5 trang) |
| Tái lập | Notebook Colab cho batch layer, `docker compose up` cho speed layer và serving layer |

## Hạn chế và hướng phát triển

* Liu et al. (2022) chỉ ra lỗi gán nhãn và lỗi sinh đặc trưng trong CSE-CIC-IDS2018; riêng nhãn Infiltration sai nhiều đến mức gần như không suy ngược được cách gán. Trên CSV gốc, cả 161.934 dòng Infiltration nằm trong khung giờ công bố, nhưng cùng khung giờ vẫn có 176.188 dòng Benign (`results/label_checks.json`). 40,9% dòng Infiltration có vector đặc trưng trùng hệt một dòng Benign (`results/explain.json`), nên kết quả trên lớp này bị giới hạn bởi chất lượng nhãn, không phải bởi mô hình. Do khử trùng lặp gom theo `(đặc trưng, nhãn)`, các cặp vector trùng đặc trưng nhưng khác nhãn vẫn tồn tại thành 2 dòng riêng trong tập `dedup`.
* File ngày 16/02 và 21/02 chỉ còn 1–2 giờ dữ liệu (`results/data_checks.json`, mục 1b của `summary.md`); FPR gần 1 ở hai ngày này trong kịch bản 2 phản ánh dữ liệu thiếu hơn là mô hình. Ngày 20/02 có 797 luồng LOIC-UDP bị gán nhãn LOIC-HTTP, đúng lỗi Liu et al. (2022) đã nêu.
* FTP-BruteForce (14/02) và SlowHTTPTest (16/02) là tấn công thất bại vì cổng 21 của máy đích đã đóng (Liu et al. 2022): cả 333.250 dòng đều nhắm cổng 21 và không gửi dữ liệu. Vì vậy hai nhãn này gần như biến mất sau khử trùng lặp.
* Khử trùng lặp toàn cục gán vector trùng về ngày sớm nhất (`min(day)`), khiến tập test của các ngày sau trong kịch bản 2 bị giảm bớt các vector Benign đã gặp ở ngày trước (vd: ngày 28/02 còn 413.664 trên 458.133 vector, ngày 02/03 còn 743.225 trên 771.587 vector); phần đánh giá độc lập `ids.holdout` tách riêng khử trùng lặp giữa 9 ngày train và ngày test để kiểm chứng.
* Học đường tắt (Engelen et al. 2021): ở kịch bản 2 với đủ 69 đặc trưng, năm đặc trưng GBT dùng nhiều nhất ngày 14/02 có đủ bốn đặc trưng TCP `init_fwd_win_byts`, `tot_fwd_pkts`, `fwd_header_len`, `fwd_seg_size_min`. Trong 479.290 luồng có `init_fwd_win_byts` = 26.883 thì 99,2% là tấn công (`results/label_checks.json`). Khi chạy đối chứng kịch bản 2 qua 3 seed (42, 7, 2024) trên cùng tập chia train/val/test sau khi bỏ bốn đặc trưng này cùng `subflow_fwd_pkts` (trùng hoàn toàn với `tot_fwd_pkts` trên cả 16.232.943 dòng CSV, giữ 64 đặc trưng; `results/ablation_no_tcp/summary.json`), recall@1:50 của GBT ngày 14/02 tụt từ 1,000 xuống 0,0017 / 0,0030 / 0,0011 (PR-AUC 0,999 → 0,200), khẳng định kết quả 100% trước đó hoàn toàn do học đường tắt. Ngược lại, bỏ nhóm cột này cải thiện rõ tổng quát hoá trên DDoS (20/02: recall GBT 0,511 → 0,988, RF 0,716 → 0,989; 21/02: LR 0,024 → 1,000) và giảm chi phí trung bình 10 ngày của DT ở 1:50 từ 5.430,8 xuống 3.168,5/1k luồng (−41,7%, Wilcoxon p = 0,0273, Holm = 0,1094) và ở 1:10 từ 1.449,2 xuống 822,7/1k (−43,2%, p = 0,0098, Holm = 0,0391). Đây là kết quả duy nhất còn ý nghĩa sau hiệu chỉnh Holm, và 822,7/1k vẫn chưa thấp hơn có ý nghĩa so với mốc "luôn cảnh báo" 848,8/1k (Wilcoxon p = 0,85). Tính chung 10 ngày ở 1:50, LR giảm 33,5% nhưng RF và GBT tăng nhẹ (+6,0% và +3,0%); tổng chi phí thô giảm ở cả 4 mô hình chủ yếu nhờ ngày 20/02, vốn chiếm một nửa số luồng test. Ngày 02/03 dao động mạnh giữa các seed: RF bỏ 5 cột đạt 0,961 / 0,433 / 0,998, GBT gốc đạt 0,009 / 0,017 / 0,989 (seed 42 / 7 / 2024).
* Luồng thừa do CICFlowMeter tách kết nối TCP (Engelen et al. 2021): một nửa số luồng SSH-Bruteforce và Bot ngắn dưới 1 ms, gần như đều chỉ có 2–3 gói và không mang dữ liệu. Khử trùng lặp loại gần hết các luồng này.
* Kịch bản 2 chỉ có 10 ngày nên chênh lệch chi phí giữa 4 mô hình chưa có ý nghĩa thống kê (Friedman, p = 0,95 / 0,10 / 0,34 ở 1:10 / 1:50 / 1:100, `results/stat_tests.json`). Kịch bản 1 và phần đo khả năng mở rộng chỉ chạy một lần cho mỗi cấu hình.
* Mọi loại tấn công dùng chung một giá bỏ sót, trong khi bỏ sót Infiltration có thể đắt hơn nhiều so với một kết nối FTP-BruteForce thất bại (Elkan 2001 gọi là chi phí phụ thuộc từng mẫu). Ngưỡng chọn trên validation cũng giả định tỷ lệ tấn công lúc dùng giống lúc học.
* Batch loại 95.760 dòng chứa NaN/Infinity (0,59%), trong khi speed layer điền 0 rồi vẫn chấm điểm để không làm rơi sự kiện thời gian thực.
* Khi so sánh RQ4, baseline pandas/scikit-learn dùng cách đọc chuẩn (float64 cho ETL, chưa đọc theo khối hay tối ưu cột) và khác với thuật toán chia 32 bin của Spark MLlib RF; ngoài ra số dòng đầu ra ETL ở mốc 100% chênh nhẹ 603 dòng giữa Spark (10.819.647) và pandas (10.819.044).
* Trên kịch bản 2, cả 4 mô hình đều có chi phí trung bình cao hơn mốc tầm thường "luôn cảnh báo" (849/1k luồng) do hàm chi phí chưa giới hạn tải cảnh báo SOC và tỷ lệ tấn công trong bộ dữ liệu cao hơn mạng thật; trên ngày giữ lại 14/02 (`holdout.json`), recall dòng thô là 0,754 nhưng recall trên vector duy nhất chỉ 0,007 do phần lớn mẫu bắt được thuộc nhóm vector lặp lại.
* Áp dụng cùng pipeline trên bản CSE-CIC-IDS2018 đã gán lại nhãn của Liu et al. (2022), rồi trên bản cập nhật BCCC-CSE-CIC-IDS2018 (khoảng 46 triệu bản ghi, Shafi et al. 2025, cần ánh xạ lại đặc trưng) để so sánh ảnh hưởng của chất lượng nhãn; thử nghiệm học sâu.
