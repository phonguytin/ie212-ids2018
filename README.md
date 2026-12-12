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

Phát hiện xâm nhập mạng (IDS) là lớp phòng thủ quan trọng của một trung tâm điều hành an ninh mạng (SOC). Bộ dữ liệu CSE-CIC-IDS2018 (16,23 triệu luồng mạng, 6,9 GB, thu trong 10 ngày) được dùng rất rộng rãi và nhiều công trình báo cáo accuracy trên 99%. Tuy nhiên, các khảo sát gần đây cho thấy phần lớn công trình không mô tả cách làm sạch và cách chia tập, giữ nguyên bản ghi trùng lặp khi chia ngẫu nhiên, và dùng độ đo không phản ánh chi phí vận hành thật: bỏ sót một cuộc tấn công đắt hơn nhiều so với một báo động nhầm.

Đề tài xây dựng hệ thống học máy phân tán trên Apache Spark, xử lý toàn bộ 16 triệu luồng của CSE-CIC-IDS2018 để phát hiện luồng mạng độc hại (bài toán nhị phân và bài toán 7 lớp: bình thường và 6 họ tấn công). Ngưỡng cảnh báo được chọn theo **chi phí** (`Cost = c_FP·FP + c_FN·FN`) thay vì accuracy. Mô hình sau khi huấn luyện được triển khai thời gian thực qua Kafka → Spark Structured Streaming → MongoDB, kèm trang web cho người vận hành. Đề tài trả lời 4 câu hỏi nghiên cứu:

* RQ1: Trùng lặp dữ liệu làm kết quả đánh giá lạc quan đến mức nào?
* RQ2: Mô hình có phát hiện được họ tấn công ở ngày chưa thấy khi huấn luyện không?
* RQ3: Tối ưu ngưỡng theo chi phí giảm được bao nhiêu so với ngưỡng mặc định 0,5?
* RQ4: Spark bắt đầu có lợi thế so với pandas/scikit-learn ở quy mô dữ liệu nào?

## Kiến trúc hệ thống

Nhóm xây dựng hệ thống theo kiến trúc Lambda, gồm 3 thành phần chính.

* Thành phần xử lý theo lô (Batch layer): chạy trên Google Colab bằng notebook `notebooks/colab_batch.ipynb`. Dữ liệu CSV gốc được làm sạch, khử trùng lặp và lưu thành Parquet (`ids.etl`). Sau đó nhóm huấn luyện 4 mô hình Spark MLlib (Logistic Regression, Decision Tree, Random Forest, Gradient-Boosted Trees) cho bài toán nhị phân và Random Forest đa lớp (`ids.train`), chọn ngưỡng tối ưu chi phí cho các tỷ lệ 1:10, 1:50, 1:100 (`ids.evaluate`), đo khả năng mở rộng so với pandas/scikit-learn (`ids.bench`) và xuất biểu đồ (`ids.figures`). Mô hình tốt nhất được lưu vào `models/`, kết quả lưu vào `results/`.
* Thành phần thời gian thực (Speed layer): chạy trên Docker. Producer phát lại các file CSV (hoặc file người dùng tải lên) vào topic `flows` của Kafka. Job Spark Structured Streaming (1 master + 2 worker, micro-batch 2 giây) nạp mô hình từ `models/`, chấm điểm từng luồng và ghi cảnh báo cùng thống kê vào MongoDB. Toàn bộ bước tiền xử lý nằm bên trong `PipelineModel` nên batch và streaming dùng cùng một phép biến đổi.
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

## Hướng dẫn cài đặt và thực thi

### Bước 1. Cài đặt Docker Desktop và Git

* Tải và cài Docker Desktop: https://www.docker.com/products/docker-desktop/ và Git: https://git-scm.com/downloads
* Cấp cho Docker ít nhất 8 GB RAM (khuyến nghị 16 GB). Với Docker Desktop dùng WSL 2, khai báo trong file `%UserProfile%\.wslconfig` rồi khởi động lại Docker Desktop:

```
[wsl2]
memory=16GB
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

### Bước 3. Tải bộ dữ liệu CSE-CIC-IDS2018

* Tải 10 file CSV (6,9 GB) vào thư mục `data/` bằng AWS CLI. Bộ dữ liệu công khai nên không cần tài khoản AWS:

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

* Theo dõi log của job streaming, đến khi thấy dòng `[scorer] running` là hệ thống đã sẵn sàng (nhấn `Ctrl+C` để thoát log):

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

* Mô hình trong `models/` đã thấy khoảng 70% dữ liệu của mọi ngày khi huấn luyện. Để đo speed layer một cách độc lập, huấn luyện một Random Forest không có ngày cần phát lại (cần Parquet ở `work/parquet`):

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

* Muốn xoá sạch dữ liệu của speed layer (Kafka, MongoDB): chạy `docker compose down -v`, xoá thư mục `work/checkpoints/`, rồi `docker compose up -d`.
* Xem thêm: [HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md) (biến môi trường, kiểm tra nhất quán batch/streaming, xử lý sự cố).

## Kết quả thực nghiệm

| Câu hỏi | Kết quả chính |
|---|---|
| RQ1 | 32,95% bản ghi bị trùng lặp. Khi giữ trùng lặp và chia ngẫu nhiên, 35,72% dòng test có bản sao y hệt trong train; sau khi khử trùng lặp, PR-AUC giảm ở cả 4 mô hình (Random Forest 0,9835 → 0,9678; Decision Tree 0,9764 → 0,8886). |
| RQ2 | Khả năng phát hiện họ tấn công chưa thấy không ổn định và phụ thuộc thuật toán: ngày 14/02 (BruteForce) chỉ GBT phát hiện được, ngày 02/03 (Bot) thì Random Forest và Logistic Regression đạt recall 0,97–0,99 còn GBT gần như bỏ sót. Random Forest có chi phí trung bình thấp nhất qua 3 seed. |
| RQ3 | Random Forest triển khai (ngưỡng 0,130 ở tỷ lệ 1:50) giảm chi phí 2,6% / 34,3% / 54,5% ở tỷ lệ 1:10 / 1:50 / 1:100 so với ngưỡng 0,5. |
| RQ4 | Trên máy 50 GB RAM, scikit-learn huấn luyện nhanh hơn Spark khi dùng 4 hoặc 8 core (100% dữ liệu, 8 core: 233 so với 299 giây). Trong container giới hạn 8 GB RAM, pandas/scikit-learn bị tràn bộ nhớ từ mốc 50% dữ liệu, còn Spark chạy hết 100% dữ liệu. |
| Streaming | Độ trễ đầu-cuối 9,8–11,1 giây với mô hình nhị phân + đa lớp, 5,4–5,5 giây với mô hình nhị phân. |

![PR-AUC trước và sau khử trùng lặp](results/figures/s1_prauc_dup_vs_dedup.png)

![Chi phí ở ngưỡng 0,5 và ngưỡng tối ưu](results/figures/s1_cost_threshold_vs_05.png)

![Khả năng mở rộng Spark và pandas/scikit-learn](results/figures/scalability.png)

* Xem thêm: [results/summary.md](results/summary.md) (toàn bộ bảng số liệu) và [docs/PHUONG_PHAP.md](docs/PHUONG_PHAP.md) (phương pháp chi tiết, hạn chế và hướng phát triển).

## Cấu trúc thư mục

| Đường dẫn | Nội dung |
|---|---|
| `src/ids/` | Mã nguồn Spark: `etl.py`, `train.py`, `evaluate.py`, `bench.py`, `figures.py`, `holdout.py`, `explain.py`, `stream_scorer.py` |
| `notebooks/colab_batch.ipynb` | Chạy toàn bộ batch layer trên Google Colab |
| `web/app/` | FastAPI (`main.py`), producer Kafka (`producer.py`), giao diện (`static/`) |
| `docker-compose.yml`, `docker/`, `web/Dockerfile` | Hạ tầng speed layer và serving layer |
| `scripts/` | Kiểm tra dữ liệu gốc, kiểm tra train/serve skew, tổng hợp lần phát lại |
| `models/` | Mô hình Random Forest đã huấn luyện (`binary/`, `multiclass_rf/`, `deploy.json`) |
| `results/` | Kết quả thực nghiệm: JSON, biểu đồ `figures/`, bảng tổng hợp `summary.md` |
| `data/` | 10 file CSV gốc (không đưa lên git, tải theo Bước 3) |
| `samples/` | File CSV mẫu cho trang Phân tích file |
| `docs/` | Đề cương, phương pháp chi tiết, ghi chú notebook |

## Tài liệu tham khảo

1. Leevy, J. L., & Khoshgoftaar, T. M. (2020). A survey and analysis of intrusion detection models based on CSE-CIC-IDS2018 Big Data. *Journal of Big Data*, 7, 104. https://doi.org/10.1186/s40537-020-00382-x
2. Sharafaldin, I., Habibi Lashkari, A., & Ghorbani, A. A. (2018). Toward Generating a New Intrusion Detection Dataset and Intrusion Traffic Characterization. *ICISSP 2018*, 108–116. https://doi.org/10.5220/0006639801080116
3. Liu, L., Engelen, G., Lynar, T., Essam, D., & Joosen, W. (2022). Error Prevalence in NIDS datasets: A Case Study on CIC-IDS-2017 and CSE-CIC-IDS-2018. *IEEE CNS 2022*, 254–262. https://doi.org/10.1109/CNS56114.2022.9947235
4. Shafi, M., Habibi Lashkari, A., & Haghighian Roudsari, A. (2025). Toward Generating a Large Scale Intrusion Detection Dataset and Intruders Behavioral Profiling Using NTLFlowLyzer. *Journal of Network and Systems Management*, 33, 44. https://doi.org/10.1007/s10922-025-09917-0
