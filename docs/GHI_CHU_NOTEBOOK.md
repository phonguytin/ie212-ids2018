# Ghi chú theo dõi notebook Colab

Notebook: `ie212-colab/notebooks/colab_batch.ipynb` · Máy: Colab Pro High-RAM, 8 vCPU, 50 GB RAM · Cấu hình: `S1_TRAIN_FRAC=1.0`, `S2_TRAIN_FRAC=0.5`, `S2_PRESET=fast`

## Bảng tổng quan

| Ô | Việc | Chạy file / hàm | Đầu ra | Log báo xong | Thời gian | Trạng thái |
|---|---|---|---|---|---|---|
| 1 | Thiết lập | Code trong ô: gắn Drive, khai báo đường dẫn, tự tính tham số theo máy, đặt `PYTHONPATH` / `JAVA_HOME` / bộ nhớ Spark | – | `8 vCPU, 50 GB RAM \| driver 32g …` và danh sách file của project | vài giây | ☑ |
| 2 | Cài môi trường | `apt-get` cài Java 17; `pip` cài `pyspark==4.0.1`, `awscli`; thử `import ids` | – | `pyspark 4.0.1 \| ids …/src/ids/__init__.py` | 1–2 phút | ☑ |
| 3 | Hàm tiện ích | Định nghĩa `n_csv()`, `data_dir()`, `ensure_parquet()` | – | `parquet: …` và số CSV ở từng nơi | vài giây | ☑ |
| 4 | ETL | `python -m ids.etl` → `etl.py` | `/content/work/parquet/{clean,dedup}`, `results/quality_report.json`, bản sao `MyDrive/ie212_parquet` | `done: 16,137,183 clean rows, 10,819,647 after dedup` | 15 phút 9 giây | ☑ |
| 5 | Kịch bản 1 | `python -m ids.train scenario1` → `train.py` + `features.py` + `evaluate.py` | `results/scenario1.json`, `models/binary/`, `models/deploy.json` | `deployed rf -> …/models/binary (threshold …)` | 2 giờ 0 phút (clean 73 phút · dedup 47 phút) | ☑ |
| 6 | RF đa lớp | `python -m ids.train multiclass` → `train.py` + `features.py` | `results/multiclass.json`, `models/multiclass_rf/`, cập nhật `deploy.json` | `macro F1=… weighted F1=…` rồi `wrote …/multiclass.json` | 18 phút 20 giây | ☑ |
| 7 | Kịch bản 2 | `python -m ids.train scenario2 --resume` → `train.py` + `features.py` + `evaluate.py` | `results/scenario2.json` (ghi sau mỗi ngày) | `wrote …/scenario2.json` sau ngày `2018-03-02` | 2 giờ 33 phút 50 giây | ☑ |
| 8 | Benchmark | `python -m ids.bench prepare`, rồi `ids.bench all --resume` → `bench.py` | `/content/work/bench/*`, `results/scalability.json` | `wrote …/scalability.json` | 5 giờ 7 phút 25 giây | ☑ |
| 9 | Biểu đồ | `python -m ids.figures` → `figures.py` | `results/figures/*.png`, `results/summary.md`, hiển thị trong notebook | Hình và bảng hiện dưới ô | < 1 phút | ☑ |
| 10 | Kiểm tra | `du`, `ls` trên `results/` và `models/` | – | Danh sách file | vài giây | ☑ |

**Tổng ô 4 → 10: khoảng 10 giờ 15 phút** (24/11, 11:47 → 22:02). Bản sao kết quả: `ket_qua_colab/summary.md` và `ket_qua_colab/figures/`.

Ký hiệu: ☑ xong · ◐ đang chạy · ☐ chưa chạy. Ô thời gian ghi theo `Wall time` in ở cuối mỗi ô.

**Khi bị ngắt phiên**: chạy lại ô 1 → 3, rồi chạy tiếp ô đang dở.
- Ô 4 không cần chạy lại vì Parquet đã khôi phục từ Drive.
- Ô 7 và ô 8 chạy tiếp từ chỗ dở nhờ `--resume`.
- Ô 5 và ô 6 chạy lại từ đầu.

---

## Chi tiết các hàm được gọi

### Ô 4 · `src/ids/etl.py`

| Thứ tự | Hàm | Làm gì |
|---|---|---|
| 1 | `spark_utils.get_spark()` | Tạo SparkSession `local[*]` với bộ nhớ `DRIVER_MEM`, tắt ANSI để chuỗi lỗi thành NULL |
| 2 | `read_raw()` | Đọc 10 CSV dạng chuỗi, chuẩn hoá tên cột bằng `schema.canon()`, gộp bằng `unionByName` |
| 3 | `parse()` + `family_col()` | Đánh dấu dòng tiêu đề lặp, ép kiểu double, đánh dấu NaN/Inf, gán ngày và họ tấn công |
| 4 | Ghi Parquet tạm | Lưu kết quả `parse` để các bước sau không phải đọc lại CSV |
| 5 | `quality_report()` | Đếm dòng theo file, NaN/Inf/giá trị âm theo cột, cột hằng số, nhãn theo ngày |
| 6 | Ghi `clean/` | Loại dòng lỗi, thêm mã dòng `rid`, ghi Parquet chia theo `day` |
| 7 | Ghi `dedup/` | `groupBy` toàn bộ đặc trưng + nhãn, giữ mỗi vector một bản kèm `dup_count` |
| 8 | Đếm nhãn, nhãn mâu thuẫn | So số dòng mỗi nhãn trước và sau dedup; đếm vector giống nhau nhưng khác nhãn |
| 9 | `write_json()` | Ghi `meta.json` (69 đặc trưng, các ngày) và `quality_report.json` |

### Ô 5 · `src/ids/train.py scenario1`

| Thứ tự | Hàm | Làm gì |
|---|---|---|
| 1 | `main()` → `scenario1()` | Lặp qua 2 biến thể `clean` và `dedup` |
| 2 | `load()` | Đọc Parquet của biến thể |
| 3 | `random_split()` | Chia train / val / test = 70 / 15 / 15 theo `xxhash64(rid, seed)` |
| 4 | `subsample()` | Lấy mẫu tập train theo `--train-frac`; giữ nguyên nhãn dưới 20.000 dòng |
| 5 | `add_weights()` | Trọng số lớp `N / (K·N_c)` |
| 6 | `fit_eval()` × 4 (LR, DT, RF, GBT) | Gọi `binary_pipeline()` → huấn luyện → dự đoán val và test |
| 6a | `binary_pipeline()` + `features.feature_stages()` | SQLTransformer (thay giá trị lỗi bằng 0, log có dấu) → VectorAssembler → StandardScaler (chỉ LR) → bộ phân lớp |
| 6b | `evaluate.score_histograms()` | Thu dự đoán thành histogram 1000 bin theo nhãn |
| 6c | `evaluate.summarize()` | Từ histogram: `confusion_curve`, `pr_auc`, `roc_auc`, `costs`, `best_k` (ngưỡng tối ưu trên val cho 1:10 / 1:50 / 1:100), `metrics_at`, `per_attack` |
| 7 | Tính tỷ lệ rò rỉ | Đếm dòng test có bản sao y hệt trong train |
| 8 | `deploy_best()` | Chọn mô hình có chi phí val nhỏ nhất ở 1:50 (biến thể dedup), chép sang `models/binary`, ghi `deploy.json` |

**Cách đọc log mỗi mô hình:**
`rf fit= 1730.3s PR-AUC=0.9835 F1@0.5=0.9454 | 1:50 thr=0.086 cost=641,775 (0.5 -> 955,865)`
nghĩa là: thời gian huấn luyện · PR-AUC trên test · F1 ở ngưỡng 0,5 · ngưỡng tối ưu ở tỷ lệ 1:50 · chi phí ở ngưỡng đó · (chi phí nếu giữ ngưỡng 0,5).

### Ô 6 · `src/ids/train.py multiclass`

| Thứ tự | Hàm | Làm gì |
|---|---|---|
| 1 | `multiclass()` | Dùng biến thể `dedup`, cùng phép chia như kịch bản 1 |
| 2 | `subsample()`, `add_weights(mode="sqrt")` | Lấy mẫu train; trọng số căn bậc hai, giới hạn 100 để lớp hiếm không bị đẩy quá tay |
| 3 | `multiclass_pipeline()` | Random Forest 7 lớp (Benign, DoS, DDoS, BruteForce, WebAttack, Bot, Infiltration) |
| 4 | Đánh giá | Ma trận nhầm lẫn, precision / recall / F1 từng lớp, macro-F1, weighted-F1 |
| 5 | Lưu | `models/multiclass_rf/`; thêm `multiclass_model` vào `deploy.json` |

### Ô 7 · `src/ids/train.py scenario2`

| Thứ tự | Hàm | Làm gì |
|---|---|---|
| 1 | `scenario2()` | Lặp 10 ngày; với `--resume`, bỏ qua ngày đã có trong `scenario2.json` |
| 2 | Chia theo ngày | Test = ngày đang xét; train và val = 9 ngày còn lại (val chia theo hash) |
| 3 | Đánh dấu họ mới | Ghi lại họ tấn công của ngày test không có trong 9 ngày train |
| 4 | `fit_eval()` × 4 | Như kịch bản 1, với preset `S2_PRESET` và `--train-frac S2_TRAIN_FRAC` |
| 5 | `write_json()` | Ghi `scenario2.json` sau mỗi ngày |

### Ô 8 · `src/ids/bench.py`

| Thứ tự | Hàm | Làm gì |
|---|---|---|
| 1 | `prepare()` | Cắt CSV thành mẫu lồng nhau 25% ⊂ 50%; tạo tập train 25 / 50 / 100% từ Parquet dedup |
| 2 | `run_all()` | Lặp qua mọi tổ hợp {spark, pandas} × {etl, train} × kích thước × số core; mỗi lần chạy trong tiến trình riêng, có timeout |
| 3a | `spark_etl()` / `pandas_etl()` | Đọc CSV → làm sạch → ghi Parquet, bằng Spark `local[k]` hoặc pandas |
| 3b | `spark_train()` / `sklearn_train()` | Huấn luyện RF bằng Spark MLlib hoặc scikit-learn (20 cây, độ sâu 10) |
| 4 | `run_one()` | Đo thời gian và RAM đỉnh (psutil), ghi trạng thái `ok` / `oom` / `timeout` / `error` |

### Ô 9 · `src/ids/figures.py`

| Hình / file | Lấy từ |
|---|---|
| `quality_duplicates.png` | `quality_report.json` |
| `s1_prauc_dup_vs_dedup.png`, `s1_cost_threshold_vs_05.png`, `s1_cost_curve.png` | `scenario1.json` |
| `s2_lodo_recall.png` | `scenario2.json` |
| `multiclass_confusion.png` | `multiclass.json` |
| `scalability.png` | `scalability.json` |
| `summary.md` | Tất cả file trên |

---

## Kết quả ghi nhận

### Ô 5 · biến thể clean

| Mô hình | Fit (s) | PR-AUC | Ngưỡng 1:50 | Chi phí 1:50 | Chi phí @0,5 |
|---|---:|---:|---:|---:|---:|
| LR | 564 | 0,8819 | 0,317 | 1.157.495 | 1.368.612 |
| DT | 408 | 0,9764 | 0,090 | 679.960 | 881.768 |
| RF | 1.730 | 0,9835 | 0,086 | 641.775 | 955.865 |
| GBT | 1.236 | 0,9815 | 0,090 | 688.015 | 978.991 |

Train / val / test = 11.292.825 / 2.422.227 / 2.422.131 · 865.082 dòng test (35,7%) có bản sao trong train.

### Ô 5 · biến thể dedup

| Mô hình | Fit (s) | PR-AUC | Ngưỡng 1:50 | Chi phí 1:50 | Chi phí @0,5 |
|---|---:|---:|---:|---:|---:|
| LR | 356 | 0,8385 | 0,133 | 894.193 | 1.000.895 |
| DT | 261 | 0,8886 | 0,129 | 524.225 | 661.215 |
| RF | 985 | 0,9678 | 0,130 | 489.789 | 745.628 |
| GBT | 812 | 0,9666 | 0,113 | 517.098 | 761.750 |

Train / val / test = 7.571.361 / 1.624.348 / 1.623.938 · 0 dòng test có bản sao trong train.

Mô hình triển khai: **Random Forest (dedup)** · ngưỡng: **0,13** (lần chạy cũ: 0,103). Tại ngưỡng này trên test: recall 0,9729 · precision 0,4699 · FP 219.339 · FN 5.409.

### Ô 6 · RF đa lớp

Train 7.571.361 dòng (dedup) · **macro-F1 = 0,7718 · weighted-F1 = 0,9833**.

| Lớp | Support | Precision | Recall | F1 |
|---|---:|---:|---:|---:|
| Benign | 1.424.104 | 0,9900 | 0,9921 | 0,9911 |
| DoS | 29.438 | 0,9880 | 0,9994 | 0,9937 |
| DDoS | 116.999 | 0,9895 | 0,9984 | 0,9940 |
| BruteForce | 14.241 | 0,9985 | 0,9999 | 0,9992 |
| WebAttack | 139 | 0,1262 | 0,7338 | 0,2154 |
| Bot | 22.035 | 0,9997 | 0,9943 | 0,9970 |
| Infiltration | 16.982 | 0,2564 | 0,1814 | 0,2125 |

### Ô 7 · kịch bản 2 (recall ở tỷ lệ 1:50)

| Ngày test | LR | DT | RF | GBT |
|---|---:|---:|---:|---:|
| 14/02 (BruteForce, họ mới) | 0,003 | 0,001 | 0,003 | **1,000** |
| 15/02 | 0,746 | 0,348 | 0,893 | 0,609 |
| 16/02 | 0,987 | 0,153 | 1,000 | 0,979 |
| 20/02 | 0,720 | 0,530 | 0,688 | 0,515 |
| 21/02 | 0,025 | 0,157 | 1,000 | 1,000 |
| 22/02 | 0,551 | 0,985 | 0,977 | 0,853 |
| 23/02 | 0,376 | 0,709 | 0,707 | 0,696 |
| 28/02 | 0,181 | 0,137 | 0,276 | 0,054 |
| 01/03 | 0,170 | 0,258 | 0,331 | 0,263 |
| 02/03 (Bot, họ mới) | 0,968 | 0,964 | 0,998 | 0,009 |
| **Recall trung bình** | 0,473 | 0,424 | **0,687** | 0,598 |
| **Tổng chi phí** | 32.156.394 | 43.023.382 | **22.364.878** | 31.508.267 |
| **Chi phí trung bình/1k luồng** | 4.707 | 5.567 | **2.613** | 3.253 |

FPR tại cùng ngưỡng (phải đọc kèm recall: recall cao mà FPR gần 1 nghĩa là báo động gần hết):

| Ngày test | LR | DT | RF | GBT |
|---|---:|---:|---:|---:|
| 14/02 | 0,369 | 0,230 | 0,247 | 0,199 |
| 15/02 | 0,394 | 0,202 | 0,221 | 0,165 |
| 16/02 | **0,968** | **0,974** | **0,984** | **1,000** |
| 20/02 | 0,428 | 0,519 | 0,586 | 0,603 |
| 21/02 | 0,001 | 0,001 | **0,995** | **0,995** |
| 22/02 | 0,513 | 0,164 | 0,137 | 0,115 |
| 23/02 | 0,527 | 0,106 | 0,116 | 0,172 |
| 28/02 | 0,200 | 0,101 | 0,178 | 0,043 |
| 01/03 | 0,159 | 0,189 | 0,229 | 0,190 |
| 02/03 | 0,167 | 0,341 | 0,373 | 0,382 |

Vì vậy recall 1,000 của RF ngày 16/02 và của RF, GBT ngày 21/02 không có ý nghĩa phát hiện. Các trường hợp bắt tấn công chưa thấy có ý nghĩa là GBT ngày 14/02 (recall 1,000, FPR 0,199) và LR/DT/RF ngày 02/03 (recall 0,96–0,998, FPR 0,17–0,37).


### Ô 8 · benchmark

`prepare`: cắt CSV mẫu 16:54–16:55, tạo tập train 25 / 50 / 100% lúc 16:55–16:58.

| Engine | Việc | Dữ liệu | Core | Thời gian (s) | RAM đỉnh (MB) | Tăng tốc so với 1 core |
|---|---|---:|---:|---:|---:|---:|
| Spark | ETL | 25% | 1 | 662,8 | 6.258 | 1,00× |
| Spark | ETL | 25% | 2 | 395,3 | 11.906 | 1,68× |
| Spark | ETL | 25% | 4 | 255,5 | 10.947 | 2,59× |
| Spark | ETL | 25% | 8 | 209,6 | 16.079 | 3,16× |
| Spark | ETL | 50% | 1 | 1.245,9 | 11.299 | 1,00× |
| Spark | ETL | 50% | 2 | 733,8 | 8.688 | 1,70× |
| Spark | ETL | 50% | 4 | 417,4 | 11.576 | 2,98× |
| Spark | ETL | 50% | 8 | 365,9 | 12.363 | 3,41× |
| Spark | ETL | 100% | 1 | 2.465,9 | 10.654 | 1,00× |
| Spark | ETL | 100% | 2 | 1.364,4 | 9.902 | 1,81× |
| Spark | ETL | 100% | 4 | 806,2 | 15.841 | 3,06× |
| Spark | ETL | 100% | 8 | 680,8 | 13.694 | 3,62× |
| pandas | ETL | 25% | 1 | 139,1 | 5.588 | – |
| pandas | ETL | 50% | 1 | 300,5 | 11.012 | – |
| pandas | ETL | 100% | 1 | 778,0 | 21.875 | – |

Spark ETL xong 16:58 → 19:38 (2 giờ 40 phút). Ở 8 core, hiệu suất song song là 3,62 / 8 = 45%.

| Engine | Việc | Dữ liệu | Core | Thời gian (s) | RAM đỉnh (MB) | Tăng tốc so với 1 core |
|---|---|---:|---:|---:|---:|---:|
| Spark | Train RF | 25% | 1 | 238,2 | 5.192 | 1,00× |
| Spark | Train RF | 25% | 2 | 138,4 | 6.947 | 1,72× |
| Spark | Train RF | 25% | 4 | 112,2 | 14.570 | 2,12× |
| Spark | Train RF | 25% | 8 | 116,7 | 11.694 | 2,04× |
| Spark | Train RF | 50% | 1 | 439,2 | 8.449 | 1,00× |
| Spark | Train RF | 50% | 2 | 254,2 | 7.908 | 1,73× |
| Spark | Train RF | 50% | 4 | 162,1 | 10.810 | 2,71× |
| Spark | Train RF | 50% | 8 | 174,7 | 15.188 | 2,51× |
| Spark | Train RF | 100% | 1 | 837,8 | 14.495 | 1,00× |
| Spark | Train RF | 100% | 2 | 503,8 | 17.787 | 1,66× |
| Spark | Train RF | 100% | 4 | 349,8 | 16.599 | 2,40× |
| Spark | Train RF | 100% | 8 | 299,4 | 24.242 | 2,80× |
| scikit-learn | Train RF | 25% | 1 | 245,8 | 5.284 | 1,00× |
| scikit-learn | Train RF | 25% | 2 | 127,4 | 5.333 | 1,93× |
| scikit-learn | Train RF | 25% | 4 | 70,5 | 5.291 | 3,49× |
| scikit-learn | Train RF | 25% | 8 | 54,1 | 5.320 | 4,54× |
| scikit-learn | Train RF | 50% | 1 | 532,8 | 10.392 | 1,00× |
| scikit-learn | Train RF | 50% | 2 | 264,7 | 10.346 | 2,01× |
| scikit-learn | Train RF | 50% | 4 | 140,6 | 10.326 | 3,79× |
| scikit-learn | Train RF | 50% | 8 | 107,9 | 10.406 | 4,94× |
| scikit-learn | Train RF | 100% | 1 | 1.101,3 | 20.409 | 1,00× |
| scikit-learn | Train RF | 100% | 2 | 569,9 | 20.585 | 1,93× |
| scikit-learn | Train RF | 100% | 4 | 301,8 | 20.586 | 3,65× |
| scikit-learn | Train RF | 100% | 8 | 232,7 | 20.599 | 4,73× |

Cả 39 lần chạy đều `ok`, không có `timeout` hay `oom`.

