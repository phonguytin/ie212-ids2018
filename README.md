# Phát hiện xâm nhập mạng nhạy chi phí trên CSE-CIC-IDS2018 bằng Apache Spark và Kafka

Đồ án IE212. Hệ thống học máy phân tán trên Apache Spark phát hiện luồng mạng độc hại trong khoảng 16 triệu luồng của CSE-CIC-IDS2018. Ngưỡng cảnh báo được chọn theo **chi phí** (`Cost = c_FP·FP + c_FN·FN`) thay vì accuracy. Phần thời gian thực đi qua Kafka → Spark Structured Streaming → MongoDB, có trang web cho người vận hành.

```mermaid
flowchart TB
    csv[("10 file CSV · CSE-CIC-IDS2018<br/>16 triệu luồng · 6,9 GB")]

    subgraph batch["Batch layer · Google Colab · notebooks/colab_batch.ipynb"]
        direction LR
        etl["<b>ids.etl</b><br/>làm sạch · khử trùng lặp"]
        pq[("Parquet<br/>clean · dedup")]
        train["<b>ids.train</b><br/>LR · DT · RF · GBT · RF đa lớp<br/>kịch bản 1 và 2"]
        evalu["<b>ids.evaluate</b><br/>ngưỡng tối ưu chi phí<br/>1:10 · 1:50 · 1:100"]
        bench["<b>ids.bench</b><br/>Spark vs pandas · scikit-learn"]
        fig["<b>ids.figures</b><br/>biểu đồ · summary.md"]
        etl --> pq --> train --> evalu --> fig
        pq --> bench --> fig
    end

    models[("<b>models/</b><br/>PipelineModel RF · deploy.json")]
    results[("<b>results/</b><br/>JSON · figures · summary.md")]

    subgraph speed["Speed layer · Docker"]
        direction LR
        prod["<b>producer</b><br/>phát lại CSV · file tải lên"]
        kafka[["<b>Kafka</b><br/>topic flows"]]
        scorer["<b>Spark Structured Streaming</b><br/>stream_scorer · 1 master + 2 worker<br/>micro-batch 2 giây"]
        prod --> kafka --> scorer
    end

    subgraph serving["Serving layer · Docker"]
        direction LR
        mongo[("<b>MongoDB</b><br/>alerts · metrics · config")]
        api["<b>FastAPI</b><br/>web/app/main.py"]
        web["<b>Web</b><br/>Tổng quan · Cảnh báo · Phân tích file<br/>Thực nghiệm · Cấu hình ngưỡng"]
        mongo <--> api <--> web
    end

    csv --> etl
    csv --> prod
    evalu --> models
    fig --> results
    models -. "nạp khi khởi động" .-> scorer
    scorer -- "cảnh báo · thống kê 10 giây" --> mongo
    mongo -. "ngưỡng mỗi micro-batch" .-> scorer
    results -. "trang Thực nghiệm" .-> api
    api -- "phát lại · tải file" --> prod

    classDef store fill:#E6F1FB,stroke:#185FA5,color:#0C447C
    classDef batchNode fill:#EEEDFE,stroke:#534AB7,color:#3C3489
    classDef rtNode fill:#E1F5EE,stroke:#0F6E56,color:#085041
    class csv,pq,models,results,mongo store
    class etl,train,evalu,bench,fig batchNode
    class prod,kafka,scorer,api,web rtNode
```

Màu tím là các bước batch, màu xanh lá là các thành phần thời gian thực, màu xanh dương là nơi lưu dữ liệu. Nét liền là luồng dữ liệu chính, nét đứt là cấu hình và mô hình được nạp vào.

## Cấu trúc thư mục

| Đường dẫn | Nội dung |
|---|---|
| `src/ids/schema.py` | Tên cột chuẩn hoá, 15 nhãn gốc → 7 họ tấn công, danh sách cột định danh bị loại |
| `src/ids/etl.py` | CSV → Parquet (`clean/`, `dedup/` phân vùng theo `day`) + `results/quality_report.json` |
| `src/ids/features.py` | Các bước biến đổi nằm **bên trong** PipelineModel (điền giá trị lỗi, log có dấu, chuẩn hoá) |
| `src/ids/train.py` | Kịch bản 1, kịch bản 2, RF đa lớp, chọn và lưu mô hình triển khai |
| `src/ids/evaluate.py` | Histogram điểm 1000 bin → mọi chỉ số tại mọi ngưỡng, PR-AUC, chi phí, ngưỡng tối ưu |
| `src/ids/bench.py` | Benchmark khả năng mở rộng Spark vs pandas/scikit-learn |
| `src/ids/figures.py` | Biểu đồ PNG + `results/summary.md` cho báo cáo |
| `src/ids/stream_scorer.py` | Job Spark Structured Streaming: Kafka → chấm điểm → MongoDB |
| `src/ids/holdout.py` | Đánh giá độc lập cho speed layer: RF không thấy một ngày, so sánh 2 cách chọn ngưỡng, lưu mô hình để phát lại |
| `scripts/stream_report.py` | Tổng hợp recall, FPR, độ trễ của một lần phát lại từ MongoDB |
| `src/ids/explain.py` | Giải thích kịch bản 2: độ quan trọng đặc trưng, phân bố điểm theo nhãn, vector tấn công trùng hệt Benign |
| `scripts/check_truncation.py` | Kiểm chứng CSV gốc: file bị cắt, độ phủ theo giờ so với lịch tấn công, phân bố thời lượng luồng (chỉ dùng thư viện chuẩn) |
| `web/app/` | FastAPI (`main.py`), producer Kafka (`producer.py`), giao diện (`static/`) |
| `notebooks/colab_batch.ipynb` | Chạy toàn bộ batch layer trên Google Colab |
| `docker-compose.yml`, `docker/spark/Dockerfile`, `web/Dockerfile` | Hạ tầng speed layer và serving layer bằng Docker |
| `data/` | 10 file CSV (không đưa vào git, tải theo `data/README.md`) |
| `models/` | `binary/`, `multiclass_rf/`, `deploy.json`: mô hình RF huấn luyện trên Colab, đủ để chạy demo ngay |
| `results/` | Kết quả: JSON, `figures/`, `summary.md`; `seeds/s<seed>/` là kịch bản 2 lặp lại với seed khác, `data_checks.json`, `explain.json`, `scalability_mem8g.json` chạy trên Docker local |
| `samples/sample_upload_bot.csv` | File mẫu để thử trang Phân tích file (Benign + Bot, có nhãn) |
| `scripts/check_skew.py` | Kiểm tra batch và streaming có cho cùng kết quả không (train/serve skew) |
| `HUONG_DAN_CHAY.md` | **Hướng dẫn chạy lại từng bước**, nên đọc trước |
| `docs/` | Đề cương của nhóm (`MO_TA_DE_TAI_NHOM26.txt`), kịch bản báo cáo tiến độ, ghi chú lần chạy notebook Colab Pro |

> Mới bắt đầu? Đọc [HUONG_DAN_CHAY.md](HUONG_DAN_CHAY.md).

## Yêu cầu

* Google Colab cho batch layer (không cần cài gì trên máy). Cấu hình mặc định dành cho Colab Pro High-RAM.
* Docker Desktop cho speed layer và serving layer (cấp ít nhất 8 GB RAM cho Docker).
* Phiên bản cố định: Spark 4.0.1 (Java 17, Python 3.10 trong container), Kafka 3.9.1, MongoDB 8.0. Colab cài `pyspark==4.0.1` để mô hình lưu ở Colab nạp được trong container.

## 1. Tải dữ liệu

Xem [data/README.md](data/README.md): tải 10 file CSV (6,9 GB) bằng AWS CLI, không cần tài khoản, hoặc từ thư mục Google Drive.

## 2. Batch layer (Google Colab)

Mở [`notebooks/colab_batch.ipynb`](https://colab.research.google.com/github/phonguytin/ie212-ids2018/blob/main/notebooks/colab_batch.ipynb) trên Colab, rồi chạy lần lượt các ô.

- Notebook tự clone repo vào `MyDrive/ie212-ids2018`. Dữ liệu lấy từ `MyDrive/ie212_data` nếu đã có đủ 10 file, nếu không thì tự tải từ AWS.
- Kết quả và mô hình được ghi vào `colab_out/{results,models}` để không ghi đè bộ kết quả đang có trong repo. Muốn cập nhật thì chép đè lên `results/` và `models/`.
- Parquet được sao lưu ở `MyDrive/ie212_parquet` (khoảng 3,4 GB), nên khi bị ngắt phiên có thể chạy tiếp mà không phải làm lại ETL.
- Ô thiết lập tự tính bộ nhớ driver, số phân vùng shuffle và số core benchmark theo máy.

Notebook mặc định cấu hình cho Colab Pro High-RAM (8 vCPU, 50 GB RAM, khoảng 10 giờ): 100% tập train cho kịch bản 1 và đa lớp, 50% cho kịch bản 2. Trên Colab miễn phí (2 vCPU, khoảng 12 GB), đặt `S1_TRAIN_FRAC = 0.3` và `S2_TRAIN_FRAC = 0.2`. `--train-frac` lấy mẫu phân tầng **chỉ trên tập train**, giữ nguyên nhãn hiếm; validation và test luôn đầy đủ.

| Bước | Mục trong notebook | Lệnh | Thời gian trên Colab Pro |
|---|---|---|---|
| ETL, báo cáo chất lượng dữ liệu | 1 | `ids.etl` | 15 phút |
| Kịch bản 1 (có / không trùng lặp) | 2 | `ids.train scenario1` | 2 giờ |
| Random Forest đa lớp | 3 | `ids.train multiclass` | 18 phút |
| Kịch bản 2 (leave-one-day-out) | 4 | `ids.train scenario2` | 2 giờ 34 phút |
| Benchmark khả năng mở rộng | 5 | `ids.bench prepare`, `ids.bench all` | 5 giờ 7 phút |
| Biểu đồ, bảng tổng hợp | 6 | `ids.figures` | < 1 phút |

Tham số chính của `ids.train` (tỷ lệ train và preset đặt bằng biến trong ô thiết lập): `--models lr,dt,rf,gbt`, `--preset full|fast`, `--train-frac`, `--days 2018-02-14,...` (kịch bản 2), `--seed`. Mỗi kịch bản ghi kết quả từng phần sau mỗi mô hình, nên dừng giữa chừng vẫn giữ được phần đã xong (`--resume` cho kịch bản 2).

Các phân tích bổ sung chạy trên Docker local (dịch vụ `batch`, cần Parquet ở `work/parquet`):

```powershell
# kịch bản 2 lặp lại với seed khác (khoảng 1,5 giờ mỗi seed trên 12 core)
$env:SPARK_DRIVER_MEMORY="10g"; docker compose --profile batch run --rm batch python3 -m ids.train scenario2 --preset fast --train-frac 0.5 --seed 7 --results results/seeds/s7 --resume
# giải thích kịch bản 2 (khoảng 20 phút)
docker compose --profile batch run --rm batch python3 -m ids.explain all
# benchmark RQ4 trong container giới hạn 8 GB (cần chạy ids.bench prepare trước, khoảng 1 giờ)
docker run --rm -m 8g --memory-swap 8g --entrypoint python3 -v "${PWD}:/opt/ids" -w /opt/ids ids2018-spark:4.0.1 -m ids.bench all --fracs 0.25,0.5,1.0 --cores 4 --spark-mem 5g --out results/scalability_mem8g.json --note "Docker container -m 8g (no swap), Spark driver 5g"
# kiểm chứng CSV gốc (chạy được không cần Docker)
python scripts/check_truncation.py --data data --out results/data_checks.json
```

## 3. Speed layer + serving layer

Repo đã kèm `models/deploy.json`, `models/binary/` và `models/multiclass_rf/` từ lần chạy Colab, nên chạy được ngay mà không cần chạy lại bước 2.

```powershell
docker compose up -d --build
```

| Địa chỉ | Thành phần |
|---|---|
| http://localhost:8000 | Trang web demo |
| http://localhost:8080 | Spark master (thấy 2 worker và ứng dụng `ids-stream-scorer`) |
| http://localhost:4040 | Spark UI của job streaming (tab Structured Streaming) |
| localhost:29092 | Kafka (từ máy host), topic `flows` |
| localhost:27017 | MongoDB, database `ids` |

Xem log của job streaming:

```powershell
docker compose logs -f scorer
```

### Các trang web

* **Tổng quan**: chọn một ngày dữ liệu và tốc độ phát lại (luồng/giây) rồi bấm *Bắt đầu phát lại*. Trang hiển thị lưu lượng, cảnh báo, TP/FP/FN, precision/recall, chi phí cộng dồn, độ trễ, phân bố loại tấn công và cảnh báo mới nhất, tự làm mới mỗi 2 giây. Gợi ý: `Wednesday-14-02-2018` (FTP/SSH brute force ở khoảng 0–35% đầu file, phần sau là Benign) và `Friday-02-03-2018` (Botnet ở khoảng 0–35% đầu file). Bắt đầu từ 25–30% để thấy cả tấn công lẫn luồng bình thường.
* **Cảnh báo**: lọc theo loại, nguồn, TP/FP, xác suất; bấm một dòng để xem toàn bộ đặc trưng của luồng.
* **Phân tích file**: tải lên CSV định dạng CICFlowMeter; các dòng đi qua **chính** Kafka → Spark, trang theo dõi tiến độ và thống kê kết quả (có thêm TP/FP/FN nếu file có cột `Label`).
* **Thực nghiệm**: chất lượng dữ liệu, bảng kịch bản 1 và 2, recall từng loại tấn công, ma trận nhầm lẫn đa lớp, biểu đồ mở rộng. Thanh trượt tỷ lệ chi phí tính lại ngưỡng tối ưu cho mọi mô hình.
* **Cấu hình ngưỡng**: đổi c_FP, c_FN, ngưỡng; nút *Áp dụng ngưỡng tối ưu chi phí* tính ngưỡng từ histogram validation của mô hình đang triển khai (nếu mô hình không có histogram, như mô hình ngày giữ lại, dùng ngưỡng 1:10/1:50/1:100 ghi sẵn trong `deploy.json`). Job streaming đọc cấu hình ở mỗi micro-batch nên thay đổi có hiệu lực ngay.

Phát lại bằng dòng lệnh (không qua web):

```powershell
docker compose exec api python -m app.producer --file /data/Wednesday-14-02-2018_TrafficForML_CICFlowMeter.csv --rate 1000 --start-pct 25
```

### Phát lại với mô hình chưa thấy ngày đó (đánh giá độc lập)

Mô hình trong `models/` đã thấy khoảng 70% dữ liệu của **mọi** ngày khi huấn luyện, nên phát lại bất kỳ ngày nào cũng là chấm lại dữ liệu nó đã học. Để đo speed layer một cách độc lập, huấn luyện một Random Forest không có ngày cần phát lại (cần Parquet ở `work/parquet`; trên Docker Desktop 16 GB dùng `--train-frac 0.5`):

```powershell
$env:SPARK_DRIVER_MEMORY="11g"; docker compose --profile batch run --rm batch python3 -m ids.holdout --days 2018-03-02 --preset full --train-frac 0.5
```

Lệnh này ghi `results/holdout.json` và mô hình vào `work/models_holdout/<ngày>/`. Chạy stack với mô hình đó:

```powershell
$env:IDS_MODELS="./work/models_holdout/2018-03-02"; docker compose up -d; docker compose up -d --force-recreate scorer api
```

Tổng hợp một lần phát lại từ MongoDB (recall, FPR, độ trễ tách thành chờ trong Kafka và xử lý batch); `--since` là giờ UTC lúc bắt đầu phát lại:

```powershell
Get-Content scripts/stream_report.py | docker compose exec -T api python - --since 2026-12-02T04:25:10
```

Bỏ biến `IDS_MODELS` (`Remove-Item Env:IDS_MODELS`) rồi `docker compose up -d --force-recreate scorer api` để quay lại mô hình triển khai. Ngưỡng đang áp dụng lưu trong MongoDB nên **không tự đổi theo mô hình**: sau khi đổi mô hình, vào trang Cấu hình ngưỡng bấm *Áp dụng ngưỡng tối ưu chi phí* để dùng ngưỡng của mô hình mới.

## Phương pháp

**Làm sạch** (`ids.etl`)
* Đọc mọi cột dạng chuỗi, đổi tên về dạng chuẩn (`Flow Byts/s` → `flow_byts_s`), `unionByName` để gộp file ngày 20/02 (84 cột) với 9 file còn lại (80 cột).
* Đánh dấu và loại các dòng tiêu đề bị lặp giữa file (`Label == "Label"`).
* Ép kiểu double; dòng chứa NaN, ±Infinity hoặc chuỗi không phải số bị loại (thống kê theo cột trong báo cáo).
* Loại các cột định danh `flow_id, src_ip, src_port, dst_ip, dst_port, timestamp` để mô hình không học thuộc IP/cổng/khung giờ tấn công của mạng thí nghiệm. Loại thêm các cột hằng số.
* Khử trùng lặp trên toàn bộ đặc trưng + nhãn (`groupBy` có `dup_count`), đồng thời đếm các vector đặc trưng giống hệt nhau nhưng mang nhãn khác nhau (nhiễu nhãn, xem Liu et al. 2022).

**Mô hình** (`ids.train`): Logistic Regression, Decision Tree, Random Forest, GBT cho bài toán nhị phân; Random Forest cho 7 họ tấn công. Mỗi mô hình là một `PipelineModel` gồm `SQLTransformer` (điền 0 cho giá trị lỗi, `sign(x)·log(1+|x|)`), `VectorAssembler`, `StandardScaler` (chỉ cho LR, chỉ fit trên train) và bộ phân lớp. Vì phần tiền xử lý nằm trong mô hình nên batch và streaming dùng cùng một phép biến đổi. Trọng số lớp `N / (K·N_c)` tính trên tập train.

**Đánh giá**
* Kịch bản 1: chia train/val/test 70/15/15 theo hash của id dòng (cùng điểm cắt cho mọi nhãn nên phân tầng theo nhãn), chạy trên dữ liệu có trùng lặp và đã khử trùng lặp. Báo cáo thêm tỷ lệ dòng test có bản sao y hệt trong train.
* Kịch bản 2: leave-one-day-out trên dữ liệu đã khử trùng lặp. Mỗi ngày test được đánh dấu các họ tấn công chưa xuất hiện trong 9 ngày huấn luyện. Lặp lại với 3 seed (42 trên Colab, 7 và 2024 trên Docker local); seed đổi cách chia train/validation và nửa tập train được lấy mẫu, ngày test và tham số mô hình giữ nguyên. Vì `rid` phụ thuộc cách Spark chia partition, cách chia còn khác nhau giữa hai máy.
* Chỉ số: precision, recall, F1, PR-AUC, ROC-AUC, chi phí và recall/chi phí bỏ sót của từng loại tấn công.

**Tối ưu chi phí**: mỗi tập dự đoán được thu gọn trên Spark thành histogram P(tấn công) 1000 bin theo nhãn, từ đó tính FP/FN cho mọi ngưỡng `k/1000` cùng lúc. Ngưỡng tối ưu được chọn trên **validation** cho các tỷ lệ c_FP:c_FN = 1:10, 1:50, 1:100 rồi áp lên test và so với ngưỡng 0,5. Mô hình triển khai là mô hình có chi phí validation nhỏ nhất ở tỷ lệ 1:50 (kịch bản 1, dữ liệu khử trùng lặp).

**Ngày giữ lại** (`ids.holdout`): Random Forest huấn luyện trên 9 ngày, chấm trên **toàn bộ dòng thô** của ngày còn lại (đúng như khi phát lại vào Kafka). Cùng một mô hình, ngưỡng được chọn trên validation theo hai cách: mỗi vector đặc trưng tính một lần, hoặc tính theo số lần vector đó xuất hiện trong dữ liệu thô. Mô hình được lưu kèm `deploy.json` để chạy trên speed layer.

**Độ trễ streaming**: đo từ lúc gửi vào Kafka đến khi micro-batch đã chấm điểm và ghi xong cảnh báo, tách thành thời gian chờ trong Kafka và thời gian xử lý batch (`results/stream_eval.json`). Mỗi micro-batch chạy 2 job Spark: một lượt `foreachPartition` ghi cảnh báo và kết quả upload (mỗi executor dùng lại một kết nối MongoDB), một lượt `groupBy` duy nhất tính mọi bộ đếm (TP/FP/FN/TN, theo loại tấn công, theo nhãn, tiến độ upload); mô hình đa lớp chỉ chấm các luồng bị cảnh báo; đầu ra gộp còn `SCORER_OUT_PARTITIONS` phân vùng (mặc định 4, bằng số core của cụm). So với bản đầu (6 job mỗi batch), thời gian xử lý giảm từ khoảng 12 s xuống 6–7 s với mô hình triển khai và từ 6 s xuống 3,3 s với mô hình nhị phân, kết quả chấm điểm giống hệt. Batch đầu tiên sau khi khởi động scorer chậm hơn (khoảng 16 s, nạp mô hình vào executor), nên trước khi demo hãy phát lại vài nghìn luồng để làm nóng.

**Khả năng mở rộng**: dữ liệu thật lấy mẫu lồng nhau 25% ⊂ 50% ⊂ 100% (không nhân bản dữ liệu giả). Mỗi lần đo chạy trong một tiến trình riêng, ghi thời gian và RAM đỉnh của cả cây tiến trình (gồm JVM). Lần chạy bị hệ điều hành kill được ghi `oom`, lần chạy quá giờ ghi `timeout`.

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

* Liu et al. (2022) chỉ ra lỗi gán nhãn và lỗi sinh đặc trưng trong CSE-CIC-IDS2018. 40,9% dòng Infiltration có vector đặc trưng trùng hệt một dòng Benign (`results/explain.json`), nên kết quả trên lớp này bị giới hạn bởi chất lượng nhãn, không phải bởi mô hình.
* File ngày 16/02 và 21/02 chỉ còn 1–2 giờ dữ liệu (`results/data_checks.json`, mục 1b của `summary.md`); FPR gần 1 ở hai ngày này trong kịch bản 2 phản ánh dữ liệu thiếu hơn là mô hình. Ngày 20/02 có 797 luồng LOIC-UDP bị gán nhãn LOIC-HTTP.
* Áp dụng cùng pipeline trên phiên bản đã sửa lỗi BCCC-CSE-CIC-IDS2018 (khoảng 46 triệu bản ghi, Shafi et al. 2025) để so sánh ảnh hưởng của chất lượng nhãn; thử nghiệm học sâu.

## Tài liệu tham khảo

1. Leevy, J. L., & Khoshgoftaar, T. M. (2020). A survey and analysis of intrusion detection models based on CSE-CIC-IDS2018 Big Data. *Journal of Big Data*, 7, 104. https://doi.org/10.1186/s40537-020-00382-x
2. Sharafaldin, I., Habibi Lashkari, A., & Ghorbani, A. A. (2018). Toward Generating a New Intrusion Detection Dataset and Intrusion Traffic Characterization. *ICISSP 2018*, 108–116. https://doi.org/10.5220/0006639801080116
3. Liu, L., Engelen, G., Lynar, T., Essam, D., & Joosen, W. (2022). Error Prevalence in NIDS datasets: A Case Study on CIC-IDS-2017 and CSE-CIC-IDS-2018. *IEEE CNS 2022*, 254–262. https://doi.org/10.1109/CNS56114.2022.9947235
4. Shafi, M., Habibi Lashkari, A., & Haghighian Roudsari, A. (2025). Toward Generating a Large Scale Intrusion Detection Dataset and Intruders Behavioral Profiling Using NTLFlowLyzer. *Journal of Network and Systems Management*, 33, 44. https://doi.org/10.1007/s10922-025-09917-0
