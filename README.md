# [IE212.XXX.Group26] - Cost-sensitive Network Intrusion Detection on CSE-CIC-IDS2018, using Spark and Kafka streaming

* Khoa Khoa học và Kỹ thuật thông tin, Trường Đại học Công nghệ Thông tin, Đại học Quốc gia Thành phố Hồ Chí Minh.
* GVHD: TS. Đỗ Trọng Hợp.
* Nhóm sinh viên thực hiện: Nhóm 26.

## Danh sách thành viên

|STT | Họ tên | MSSV | Vai trò |
|:---:|:-------------:|:-----:|:-----:|
|1. | [Họ tên thành viên 1] | [MSSV] | Trưởng nhóm |
|2. | [Họ tên thành viên 2] | [MSSV] | Thành viên |

## Giới thiệu

Phát hiện xâm nhập mạng (IDS) là lớp phòng thủ quan trọng của một trung tâm điều hành an ninh mạng (SOC). Bộ dữ liệu CSE-CIC-IDS2018 (16,23 triệu luồng mạng, 6,9 GB, thu trong 10 ngày) được dùng rất rộng rãi và nhiều công trình báo cáo accuracy trên 99%. Tuy nhiên, khảo sát của Leevy & Khoshgoftaar (2020) nhận xét điểm số này cao bất thường và không công trình nào mô tả đầy đủ cách làm sạch dữ liệu. Accuracy cũng không phản ánh chi phí vận hành thật: bỏ sót một cuộc tấn công đắt hơn nhiều so với một báo động nhầm.

Đề tài xây dựng hệ thống học máy phân tán trên Apache Spark, xử lý toàn bộ 16 triệu luồng của CSE-CIC-IDS2018 để phát hiện luồng mạng độc hại (bài toán nhị phân và bài toán 7 lớp: bình thường và 6 họ tấn công). Ngưỡng cảnh báo được chọn theo **chi phí** (`Cost = c_FP·FP + c_FN·FN`) thay vì accuracy. Mô hình sau khi huấn luyện được triển khai thời gian thực qua Kafka → Spark Structured Streaming → MongoDB, kèm trang web cho người vận hành. Đề tài trả lời 4 câu hỏi nghiên cứu:

* RQ1: Trùng lặp dữ liệu làm kết quả đánh giá lạc quan đến mức nào?
* RQ2: Mô hình có phát hiện được họ tấn công ở ngày chưa thấy khi huấn luyện không?
* RQ3: Tối ưu ngưỡng theo chi phí giảm được bao nhiêu so với ngưỡng mặc định 0,5?
* RQ4: Spark bắt đầu có lợi thế so với pandas/scikit-learn ở quy mô dữ liệu nào?

## Kiến trúc hệ thống

Nhóm xây dựng hệ thống theo hướng kiến trúc Lambda (huấn luyện theo lô, chấm điểm theo luồng), gồm 3 thành phần chính.

* Thành phần xử lý theo lô (Batch layer): chạy trên Google Colab bằng notebook `notebooks/colab_batch.ipynb`. Dữ liệu CSV gốc được làm sạch, khử trùng lặp và lưu thành Parquet (`ids.etl`). Sau đó nhóm huấn luyện 4 mô hình Spark MLlib (Logistic Regression, Decision Tree, Random Forest, Gradient-Boosted Trees) cho bài toán nhị phân và Random Forest đa lớp (`ids.train`), chọn ngưỡng tối ưu chi phí cho các tỷ lệ 1:10, 1:50, 1:100 (`ids.evaluate`), đo khả năng mở rộng so với pandas/scikit-learn (`ids.bench`) và xuất biểu đồ (`ids.figures`). Mô hình tốt nhất được lưu vào `models/`, kết quả lưu vào `results/`.
* Thành phần thời gian thực (Speed layer): chạy trên Docker. Producer phát lại các file CSV (hoặc file người dùng tải lên) vào topic `flows` của Kafka. Job Spark Structured Streaming (1 master + 2 worker, chu kỳ kích hoạt 2 giây, thời gian xử lý thực tế 3–7 giây tuỳ mô hình) nạp mô hình từ `models/`, chấm điểm từng luồng và ghi cảnh báo cùng thống kê vào MongoDB. Toàn bộ bước tiền xử lý nằm bên trong `PipelineModel` nên batch và streaming dùng cùng một phép biến đổi.
* Thành phần phục vụ (Serving layer): MongoDB lưu cảnh báo, thống kê và cấu hình ngưỡng; FastAPI cung cấp trang web 5 trang (Tổng quan, Cảnh báo, Phân tích file, Thực nghiệm, Cấu hình ngưỡng). Ngưỡng đổi trên web có hiệu lực ngay ở micro-batch tiếp theo.

![Kiến trúc hệ thống](docs/images/kien_truc_he_thong.png)

Nét liền là luồng dữ liệu, nét đứt là cấu hình và điều khiển (ngưỡng cảnh báo, lệnh phát lại, file tải lên). Mô hình tốt nhất từ batch layer (`models/`) được nạp vào job streaming ở speed layer; kết quả thực nghiệm (`results/`) hiển thị trên trang Thực nghiệm. Nguồn của hình: [docs/images/kien_truc_he_thong.html](docs/images/kien_truc_he_thong.html).

## Công nghệ và môi trường sử dụng

* Windows 11, Docker Desktop (WSL 2).
* Google Colab Pro High-RAM (8 vCPU, 50 GB RAM) cho batch layer.
* Apache Spark 4.0.1 (PySpark, MLlib, Structured Streaming), Java 17, Python 3.10.
* Apache Kafka 3.9.1 (chế độ KRaft, không cần Zookeeper).
* MongoDB 8.0.
* FastAPI 0.164.0, Uvicorn 0.54.0 (Python 3.12).
* Bộ dữ liệu CSE-CIC-IDS2018 (10 file CSV định dạng CICFlowMeter).

## Chạy nhanh

Chỉ cần Docker Desktop và Git, **không cần tải bộ dữ liệu 6,9 GB**: repo đã kèm mô hình đã huấn luyện, toàn bộ kết quả và một file dữ liệu mẫu.

```
git clone https://github.com/phonguytin/ie212-ids2018.git
cd ie212-ids2018
docker compose up -d --build
```

1. Lần đầu Docker tải khoảng 1,5 GB (chiếm khoảng 5 GB ổ đĩa) và build image, mất 5–20 phút tuỳ mạng. Các lần sau chỉ mất khoảng 1 phút.
2. Mở http://localhost:8000/upload, chọn file `samples/sample_upload_bot.csv` rồi bấm **Tải lên và chấm điểm**.
3. Lần chấm đầu tiên chờ khoảng 2–4 phút vì Spark còn nạp mô hình. Kết quả đúng là **3.495 luồng, 2.097 cảnh báo, TP = 958, FP = 1.139, FN = 0**.
4. Xem toàn bộ kết quả thực nghiệm dạng biểu đồ tại http://localhost:8000/experiments.
5. Dừng hệ thống: `docker compose down`.

Muốn phát lại lưu lượng thật của một ngày như trong demo thì làm thêm Bước 3 bên dưới. Gặp lỗi: xem mục *Xử lý sự cố* trong [HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md).

## Hướng dẫn cài đặt và thực thi

### Bước 1. Cài đặt Docker Desktop và Git

* Tải và cài Docker Desktop: https://www.docker.com/products/docker-desktop/ và Git: https://git-scm.com/downloads
* Máy nên có 16 GB RAM trở lên; cấp cho Docker ít nhất 8 GB (hệ thống dùng khoảng 6–8 GB khi đang chấm điểm). Với Docker Desktop dùng WSL 2, khai báo trong file `%UserProfile%\.wslconfig` rồi khởi động lại Docker Desktop:

```
[wsl2]
memory=12GB
```

* Kiểm tra cài đặt:

```
docker --version
docker compose version
```

### Bước 2. Clone Github repository

```
git clone https://github.com/phonguytin/ie212-ids2018.git
cd ie212-ids2018
```

### Bước 3. Tải bộ dữ liệu CSE-CIC-IDS2018 (có thể bỏ qua)

* Chỉ cần khi muốn phát lại lưu lượng trên trang Tổng quan hoặc chạy lại batch layer trên máy. Trang Phân tích file và trang Thực nghiệm không cần bước này.
* Để xem demo, tải **một ngày** là đủ: bấm vào link [Friday-02-03-2018 (Botnet, 336 MB)](https://cse-cic-ids2018.s3.amazonaws.com/Processed%20Traffic%20Data%20for%20ML%20Algorithms/Friday-02-03-2018_TrafficForML_CICFlowMeter.csv) hoặc [Wednesday-14-02-2018 (FTP/SSH brute force, 342 MB)](https://cse-cic-ids2018.s3.amazonaws.com/Processed%20Traffic%20Data%20for%20ML%20Algorithms/Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv), lưu vào thư mục `data/` và giữ nguyên tên file. Tải lại trang web là thấy file, không cần khởi động lại.
* Để có đủ 10 file CSV (6,9 GB), dùng [AWS CLI](https://aws.amazon.com/cli/). Bộ dữ liệu công khai nên không cần tài khoản AWS:

```
aws s3 cp --no-sign-request "s3://cse-cic-ids2018/Processed Traffic Data for ML Algorithms/" data/ --recursive
```

* Xem thêm: [data/README.md](data/README.md) (danh sách 10 file cần có và link tải dự phòng từ Google Drive).

### Bước 4. Chạy batch layer trên Google Colab (có thể bỏ qua)

* Repo đã kèm sẵn mô hình (`models/`) và kết quả (`results/`) của lần chạy trên Colab Pro, nên có thể chuyển thẳng sang Bước 5.
* Muốn chạy lại: mở [notebooks/colab_batch.ipynb](https://colab.research.google.com/github/phonguytin/ie212-ids2018/blob/main/notebooks/colab_batch.ipynb) trên Colab rồi chạy lần lượt các ô. Notebook tự clone repo vào Google Drive, cài `pyspark==4.0.1`, tự tải dữ liệu nếu thiếu, và ghi kết quả vào `colab_out/{results,models}`. Chạy xong, chép đè `colab_out/results` và `colab_out/models` vào `results/` và `models/`.

| Bước | Mục trong notebook | Lệnh | Thời gian trên Colab Pro |
|---|:---:|---|---|
| ETL, báo cáo chất lượng dữ liệu | 1 | `ids.etl` | 15 phút |
| Kịch bản 1 (có / không trùng lặp) | 2 | `ids.train scenario1` | 2 giờ |
| Random Forest đa lớp | 3 | `ids.train multiclass` | 18 phút |
| Kịch bản 2 (leave-one-day-out) | 4 | `ids.train scenario2` | 2 giờ 34 phút |
| Benchmark khả năng mở rộng | 5 | `ids.bench prepare`, `ids.bench all` | 5 giờ 7 phút |
| Biểu đồ, bảng tổng hợp | 6 | `ids.figures` | < 1 phút |

* Trên Colab miễn phí (2 vCPU, khoảng 12 GB RAM), đặt `S1_TRAIN_FRAC = 0.3` và `S2_TRAIN_FRAC = 0.2` trong ô thiết lập.

### Bước 5. Khởi động hệ thống (Kafka, Spark, MongoDB, Web)

* Build image và chạy toàn bộ dịch vụ (lần đầu mất vài phút):

```
docker compose up -d --build
```

* Trang web mở được sau khoảng 1 phút, job streaming cần thêm 1–3 phút để nạp mô hình. Theo dõi log, đến khi thấy dòng `[scorer] running` là hệ thống đã sẵn sàng (nhấn `Ctrl+C` để thoát log):

```
docker compose logs -f scorer
```

* Các địa chỉ sau khi khởi động:

| Địa chỉ | Thành phần |
|---|---|
| http://localhost:8000 | Trang web demo |
| http://localhost:8080 | Spark master (thấy 2 worker và ứng dụng `ids-stream-scorer`) |
| http://localhost:4040 | Spark UI của job streaming (tab Structured Streaming) |
| localhost:29092 | Kafka (từ máy host), topic `flows` |
| localhost:27017 | MongoDB, database `ids` |

### Bước 6. Chạy demo trên trang web

* Mở http://localhost:8000. Trang web có 5 trang:
  * **Tổng quan**: chọn một ngày dữ liệu và tốc độ phát lại rồi bấm *Bắt đầu phát lại*; trang hiển thị lưu lượng, cảnh báo, TP/FP/FN, precision/recall, chi phí cộng dồn và độ trễ, tự làm mới mỗi 2 giây. Gợi ý: `Friday-02-03-2018` (Botnet) hoặc `Wednesday-14-02-2018` (FTP/SSH brute force), bắt đầu từ 25–30% file để thấy cả tấn công lẫn luồng bình thường.
  * **Cảnh báo**: lọc theo loại, nguồn, TP/FP, xác suất; bấm một dòng để xem toàn bộ đặc trưng của luồng.
  * **Phân tích file**: tải lên CSV định dạng CICFlowMeter (file mẫu `samples/sample_upload_bot.csv`); các dòng đi qua chính Kafka → Spark và trang hiển thị kết quả.
  * **Thực nghiệm**: kết quả của batch layer (chất lượng dữ liệu, kịch bản 1 và 2, ma trận nhầm lẫn đa lớp, khả năng mở rộng).
  * **Cấu hình ngưỡng**: đổi c_FP, c_FN và ngưỡng; nút *Áp dụng ngưỡng tối ưu chi phí* tính lại ngưỡng cho mô hình đang chạy.
* Có thể phát lại bằng dòng lệnh thay cho trang web:

```
docker compose exec api python -m app.producer --file /data/Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv --rate 1000 --start-pct 25
```

### Bước 7. Đánh giá độc lập với mô hình chưa thấy ngày phát lại (tuỳ chọn)

* Mô hình trong `models/` đã thấy khoảng 70% dữ liệu của mọi ngày khi huấn luyện. Để đo speed layer một cách độc lập, huấn luyện một Random Forest không có ngày cần phát lại (cần Parquet ở `work/parquet`). Các lệnh ở bước này viết cho PowerShell; trên Linux/macOS thay `$env:TEN="giá trị"; lệnh` bằng `TEN="giá trị" lệnh`:

```
$env:SPARK_DRIVER_MEMORY="11g"; docker compose --profile batch run --rm batch python3 -m ids.holdout --days 2018-03-02 --preset full --train-frac 0.5
```

* Chạy hệ thống với mô hình vừa huấn luyện:

```
$env:IDS_MODELS="./work/models_holdout/2018-03-02"; docker compose up -d; docker compose up -d --force-recreate scorer api
```

* Sau khi đổi mô hình, vào trang **Cấu hình ngưỡng** bấm *Áp dụng ngưỡng tối ưu chi phí* (ngưỡng lưu trong MongoDB nên không tự đổi theo mô hình). Quay lại mô hình triển khai bằng `Remove-Item Env:IDS_MODELS` rồi `docker compose up -d --force-recreate scorer api`.

### Bước 8. Dừng hệ thống

```
docker compose down
```

* Cảnh báo, thống kê và cấu hình ngưỡng được giữ lại cho lần chạy sau. Muốn xoá sạch để chạy lại từ đầu (Kafka, MongoDB, vị trí đọc của Spark): `docker compose down -v`.
* Xem thêm: [HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md) (biến môi trường, chạy 18 bài kiểm thử, kiểm tra nhất quán batch/streaming, xử lý sự cố).

## Kết quả thực nghiệm

| Câu hỏi | Kết quả chính |
|---|---|
| RQ1 | 32,95% bản ghi bị trùng lặp. Khi giữ trùng lặp và chia ngẫu nhiên, 35,72% dòng test có bản sao y hệt trong train; sau khi khử trùng lặp, PR-AUC giảm ở cả 4 mô hình (Random Forest 0,9835 → 0,9678; Decision Tree 0,9764 → 0,8886). Mức giảm này phản ánh đồng thời hai yếu tố: loại bỏ rò rỉ train/test và thay đổi thành phần dữ liệu (tỷ lệ tấn công giảm từ 17,0% xuống 12,3%). Với Random Forest và GBT, phần lớn mức giảm đến từ yếu tố thứ hai; riêng Decision Tree còn giảm mạnh ngay cả khi đã cân lại thành phần. ROC-AUC cũng giảm ở cả 4 mô hình (Random Forest 0,9930 → 0,9889; Decision Tree 0,9915 → 0,9822). |
| RQ2 | Khả năng phát hiện họ tấn công chưa thấy không ổn định và phụ thuộc thuật toán: ngày 14/02 (BruteForce) chỉ GBT phát hiện ổn định qua cả 3 seed, ngày 02/03 (Bot) thì Random Forest và Logistic Regression đạt recall 0,97–0,99 còn GBT chỉ 0,01–0,02 qua 3 seed (chạy lại seed 2024 trên bộ Parquet Colab thì GBT lên 0,99, cho thấy kết quả ngày này rất nhạy với cách chia dữ liệu). Trong 4 mô hình, Random Forest có chi phí trung bình thấp nhất ở tỷ lệ 1:10 (928–1.017/1k luồng qua 3 seed) và 1:50 (2.571–2.670/1k luồng), còn GBT thấp nhất ở 1:100 (2.818–3.514/1k luồng); tuy nhiên trên ngày chưa thấy chưa mô hình nào thấp hơn mốc tầm thường "luôn cảnh báo" (849/1k luồng) khi hàm chi phí chưa giới hạn số cảnh báo. Với 10 ngày kiểm tra, chênh lệch chi phí giữa 4 mô hình chưa có ý nghĩa thống kê (kiểm định Friedman, p = 0,95 / 0,10 / 0,34 ở 1:10 / 1:50 / 1:100). Thí nghiệm đối chứng bỏ 5 đặc trưng TCP (`results/ablation_no_tcp/summary.json`) xác nhận điểm 100% của GBT ngày 14/02 là học đường tắt: recall tụt xuống 0,001–0,003 trên cả 3 seed; đồng thời việc bỏ các cột này giúp giảm mạnh chi phí trên hai ngày DDoS 20–21/02. Tính chung 10 ngày ở 1:50, chi phí trên 1.000 luồng của LR giảm 33,5% và DT giảm 41,7%, còn RF và GBT tăng nhẹ (+6,0% và +3,0%); sau hiệu chỉnh Holm, chỉ mức giảm của DT ở 1:10 còn ý nghĩa thống kê (Holm p = 0,0391). |
| RQ3 | Random Forest triển khai (ngưỡng 0,130 ở tỷ lệ 1:50) giảm chi phí 2,6% / 34,3% / 54,5% ở tỷ lệ 1:10 / 1:50 / 1:100 so với ngưỡng 0,5 (lưu ý: do mô hình dùng trọng số lớp $w_1/w_0 \approx 7{,}16$, ngưỡng 0,5 tương đương tỷ lệ chi phí khoảng 1:7 và ngưỡng Bayes có trọng số là 0,417 / 0,125 / 0,067, khá sát ngưỡng thực nghiệm 0,399 / 0,130 / 0,080). |
| RQ4 | Trên máy 50 GB RAM, scikit-learn huấn luyện nhanh hơn Spark theo tổng thời gian khi dùng 4 hoặc 8 core (100% dữ liệu, 8 core: 233 so với 299 giây), còn Spark nhanh hơn ở 1–2 core (838 so với 1.101 giây ở 1 core). Trong container giới hạn 8 GB RAM, pandas/scikit-learn bị tràn bộ nhớ từ mốc 50% dữ liệu, còn Spark chạy hết 100% dữ liệu với RAM đỉnh ~6,2 GB. |
| Streaming | Độ trễ đầu-cuối 9,8–11,1 giây với mô hình nhị phân + đa lớp, 5,4–5,5 giây với mô hình nhị phân (đo trên máy 12 CPU, 16 GB RAM cho Docker; máy yếu hơn hoặc đang bận có thể lâu gấp vài lần). |

### So sánh 4 mô hình (kịch bản 1, tập test 1.623.938 luồng, tỷ lệ chi phí 1:50)

| Mô hình | PR-AUC (còn trùng lặp) | PR-AUC (đã khử) | Ngưỡng tối ưu | Recall | Precision | Chi phí ở ngưỡng 0,5 | Chi phí ở ngưỡng tối ưu | Giảm |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Logistic Regression | 0,8819 | 0,8385 | 0,133 | 0,9609 | 0,2760 | 1.000.895 | 894.193 | 10,7% |
| Decision Tree | 0,9764 | 0,8886 | 0,129 | 0,9716 | 0,4464 | 661.215 | 524.225 | 20,7% |
| **Random Forest** | 0,9835 | 0,9678 | 0,130 | 0,9729 | 0,4699 | 745.628 | **489.789** | 34,3% |
| Gradient-Boosted Trees | 0,9815 | 0,9666 | 0,113 | 0,9754 | 0,4184 | 761.750 | 517.098 | 32,1% |

Trừ cột PR-AUC đầu tiên, mọi số liệu đo trên dữ liệu đã khử trùng lặp. Ngưỡng được chọn trên tập validation, chi phí tính trên tập test: `Cost = FP + 50·FN`.

![PR-AUC trước và sau khử trùng lặp](results/figures/s1_prauc_dup_vs_dedup.png)

![Chi phí ở ngưỡng 0,5 và ngưỡng tối ưu](results/figures/s1_cost_threshold_vs_05.png)

### Phân loại 7 lớp (Random Forest)

| Lớp | Số luồng test | Precision | Recall | F1 |
|---|---:|---:|---:|---:|
| Benign | 1.424.104 | 0,9900 | 0,9921 | 0,9911 |
| DoS | 29.438 | 0,9880 | 0,9994 | 0,9937 |
| DDoS | 116.999 | 0,9895 | 0,9984 | 0,9940 |
| BruteForce | 14.241 | 0,9985 | 0,9999 | 0,9992 |
| WebAttack | 139 | 0,1262 | 0,7338 | 0,2154 |
| Bot | 22.035 | 0,9997 | 0,9943 | 0,9970 |
| Infiltration | 16.982 | 0,2564 | 0,1814 | 0,2125 |

Weighted-F1 = 0,9833, macro-F1 = 0,7718. Hai lớp yếu là WebAttack (chỉ 139 luồng test) và Infiltration (82% bị nhận nhầm thành bình thường).

![Ma trận nhầm lẫn của mô hình 7 lớp](results/figures/multiclass_confusion.png)

### Ngày tấn công chưa thấy khi huấn luyện (kịch bản 2)

![Recall và FPR trên từng ngày chưa thấy](results/figures/s2_lodo_recall.png)

Cần đọc cả hai bên: recall cao mà FPR gần 1 nghĩa là mô hình báo động gần như mọi luồng bình thường (LR, RF và GBT ở ngày 16/02; RF và GBT ở ngày 21/02; riêng Decision Tree ở ngày 16/02 có FPR 0,974 nhưng recall chỉ 0,153).

![Đối chứng bỏ 5 đặc trưng TCP trên kịch bản 2](results/figures/s2_ablation_no_tcp.png)

Thí nghiệm đối chứng bỏ 5 đặc trưng TCP (`init_fwd_win_byts`, `tot_fwd_pkts`, `fwd_header_len`, `fwd_seg_size_min`, `subflow_fwd_pkts`; `results/ablation_no_tcp/summary.json`, khớp toàn bộ 30 lần chia qua 3 seed 42, 7, 2024) cho thấy recall của GBT ngày 14/02 rơi từ 1,000 xuống 0,001–0,003 (PR-AUC 0,999 → 0,200), khẳng định mô hình phụ thuộc vào dấu vết TCP thay vì hành vi dò mật khẩu. Ngược lại, trên các đợt DDoS ngày 20–21/02, bỏ 5 đặc trưng này giúp giảm mạnh chi phí (RF và GBT ngày 20/02 giảm 72–80%). Tính chung 10 ngày ở tỷ lệ 1:50, chi phí trên 1.000 luồng của LR giảm 33,5% và DT giảm 41,7%, còn RF và GBT tăng nhẹ (+6,0% và +3,0%). Sau hiệu chỉnh Holm, không mô hình nào khác biệt có ý nghĩa ở 1:50 (DT: p = 0,0273, Holm = 0,1094); chỉ mức giảm 43,2% của DT ở 1:10 còn ý nghĩa (p = 0,0098, Holm = 0,0391), và mức 822,7/1k khi đó vẫn chưa thấp hơn có ý nghĩa so với mốc "luôn cảnh báo" 848,8/1k (Wilcoxon p = 0,85). Tổng chi phí thô 10 ngày giảm ở cả 4 mô hình chủ yếu nhờ ngày 20/02, vốn chiếm một nửa số luồng test; không tính ngày này thì tổng chi phí thô của RF và GBT tăng 17,6% và 15,8%.

### Khả năng mở rộng (100% dữ liệu, tổng thời gian, máy 8 vCPU / 50 GB RAM, mỗi cấu hình đo một lần)

| Tác vụ | 1 core | 2 core | 4 core | 8 core |
|---|---:|---:|---:|---:|
| Spark: CSV → Parquet | 2.466 giây (×1,00) | 1.364 giây (×1,81) | 806 giây (×3,06) | 681 giây (×3,62) |
| Spark: huấn luyện Random Forest | 838 giây (×1,00) | 504 giây (×1,66) | 350 giây (×2,40) | 299 giây (×2,80) |
| scikit-learn: huấn luyện Random Forest | 1.101 giây (×1,00) | 570 giây (×1,93) | 302 giây (×3,65) | 233 giây (×4,73) |

![Khả năng mở rộng Spark và pandas/scikit-learn](results/figures/scalability.png)

* Xem thêm: [results/summary.md](results/summary.md) (toàn bộ bảng số liệu) và [docs/PHUONG_PHAP.md](docs/PHUONG_PHAP.md) (phương pháp chi tiết, hạn chế và hướng phát triển).

## Cấu trúc thư mục

| Đường dẫn | Nội dung |
|---|---|
| `src/ids/` | Mã nguồn Spark: `etl.py`, `train.py`, `evaluate.py`, `bench.py`, `figures.py`, `holdout.py`, `explain.py`, `stream_scorer.py` |
| `notebooks/colab_batch.ipynb` | Chạy toàn bộ batch layer trên Google Colab |
| `web/app/` | FastAPI (`main.py`), producer Kafka (`producer.py`), giao diện (`static/`) |
| `docker-compose.yml`, `docker/`, `web/Dockerfile` | Hạ tầng speed layer và serving layer |
| `scripts/` | Kiểm tra dữ liệu gốc và nhãn, kiểm định thống kê, kiểm tra train/serve skew, tổng hợp lần phát lại |
| `models/` | Mô hình Random Forest đã huấn luyện (`binary/`, `multiclass_rf/`, `deploy.json`) |
| `results/` | Kết quả thực nghiệm: JSON, biểu đồ `figures/`, bảng tổng hợp `summary.md` |
| `data/` | 10 file CSV gốc (không đưa lên git, tải theo Bước 3) |
| `samples/` | File CSV mẫu cho trang Phân tích file |
| `tests/` | 18 bài kiểm thử tự động cho đánh giá chi phí, chọn đặc trưng, producer, scorer và API web (`test_core.py`, `test_web.py`) |
| `docs/` | Mô tả đề tài, phương pháp chi tiết, ghi chú notebook, sơ đồ kiến trúc, ảnh chụp demo. Báo cáo (`.docx`) và slide (`.pptx`) chỉ giữ ở máy nhóm, không đưa lên git |

## Tài liệu tham khảo

1. Leevy, J. L., & Khoshgoftaar, T. M. (2020). A survey and analysis of intrusion detection models based on CSE-CIC-IDS2018 Big Data. *Journal of Big Data*, 7, 104. https://doi.org/10.1186/s40537-020-00382-x
2. Sharafaldin, I., Habibi Lashkari, A., & Ghorbani, A. A. (2018). Toward Generating a New Intrusion Detection Dataset and Intrusion Traffic Characterization. *ICISSP 2018*, 108–116. https://doi.org/10.5220/0006639801080116
3. Liu, L., Engelen, G., Lynar, T., Essam, D., & Joosen, W. (2022). Error Prevalence in NIDS datasets: A Case Study on CIC-IDS-2017 and CSE-CIC-IDS-2018. *IEEE CNS 2022*, 254–262. https://doi.org/10.1109/CNS56114.2022.9947235
4. Shafi, M., Habibi Lashkari, A., & Haghighian Roudsari, A. (2025). Toward Generating a Large Scale Intrusion Detection Dataset and Intruders Behavioral Profiling Using Network and Transportation Layers Traffic Flow Analyzer (NTLFlowLyzer). *Journal of Network and Systems Management*, 33, 44. https://doi.org/10.1007/s10922-025-09917-0
5. Engelen, G., Rimmer, V., & Joosen, W. (2021). Troubleshooting an intrusion detection dataset: The CICIDS2017 case study. *2021 IEEE Security and Privacy Workshops (SPW)*, 7–12. https://doi.org/10.1109/SPW53761.2021.00009
6. Elkan, C. (2001). The foundations of cost-sensitive learning. *IJCAI'01*, 973–978.
7. Meng, X., Bradley, J., Yavuz, B., et al. (2016). MLlib: Machine learning in Apache Spark. *Journal of Machine Learning Research*, 17(34), 1–7.
8. Armbrust, M., Das, T., Torres, J., et al. (2018). Structured Streaming: A declarative API for real-time applications in Apache Spark. *ACM SIGMOD '18*, 601–613. https://doi.org/10.1145/3183713.3190664
