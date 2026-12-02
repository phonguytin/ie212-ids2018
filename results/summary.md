# Tóm tắt kết quả thực nghiệm

## 1. Chất lượng dữ liệu

| Chỉ số | Giá trị |
|---|---:|
| Dòng đọc từ CSV | 16,233,002 |
| Dòng tiêu đề lặp | 59 |
| Dòng chứa NaN/Infinity | 95,760 |
| Dòng sạch | 16,137,183 |
| Bản ghi trùng lặp bị loại | 5,317,536 (32.95%) |
| Dòng sau khử trùng lặp | 10,819,647 |
| Vector đặc trưng trùng nhưng khác nhãn (dòng / nhóm) | 657,632 / 21,602 |
| Số đặc trưng dùng cho mô hình | 69 |
| Cột hằng số bị loại | bwd_psh_flags, bwd_urg_flags, fwd_byts_b_avg, fwd_pkts_b_avg, fwd_blk_rate_avg, bwd_byts_b_avg, bwd_pkts_b_avg, bwd_blk_rate_avg |

| Nhãn | Trước | Sau | % loại |
|---|---:|---:|---:|
| Benign | 13,390,249 | 9,493,802 | 29.1% |
| DDOS attack-HOIC | 686,012 | 198,861 | 71.0% |
| DDoS attacks-LOIC-HTTP | 576,191 | 575,364 | 0.1% |
| DoS attacks-Hulk | 461,912 | 145,199 | 68.6% |
| Bot | 286,191 | 144,535 | 49.5% |
| FTP-BruteForce | 193,354 | 53 | 100.0% |
| SSH-Bruteforce | 187,589 | 94,048 | 49.9% |
| Infilteration | 160,639 | 113,819 | 29.1% |
| DoS attacks-SlowHTTPTest | 139,890 | 55 | 100.0% |
| DoS attacks-GoldenEye | 41,508 | 41,406 | 0.2% |
| DoS attacks-Slowloris | 10,990 | 9,908 | 9.8% |
| DDOS attack-LOIC-UDP | 1,730 | 1,730 | 0.0% |
| Brute Force -Web | 611 | 555 | 9.2% |
| Brute Force -XSS | 230 | 228 | 0.9% |
| SQL Injection | 87 | 84 | 3.4% |

## 2. Kịch bản 1 — chia ngẫu nhiên phân tầng

**Có trùng lặp** — train/val/test = 11,292,825 / 2,422,227 / 2,422,131; 35.72% dòng test có bản sao trong train.

**Đã khử trùng lặp** — train/val/test = 7,571,361 / 1,624,348 / 1,623,938; 0.00% dòng test có bản sao trong train.


**Tỷ lệ chi phí 1:10**

| Dữ liệu | Mô hình | PR-AUC | F1@0.5 | Chi phí@0.5 | thr* | Recall@thr* | Precision@thr* | FP | FN | Chi phí@thr* | Giảm |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| clean | Logistic Regression | 0.8819 | 0.8211 | 389,572 | 0.423 | 0.9490 | 0.7001 | 167,916 | 21,073 | 378,646 | 2.8% |
| clean | Decision Tree | 0.9764 | 0.9506 | 195,528 | 0.339 | 0.9634 | 0.9123 | 38,260 | 15,124 | 189,500 | 3.1% |
| clean | Random Forest | 0.9835 | 0.9454 | 212,745 | 0.200 | 0.9663 | 0.8671 | 61,201 | 13,900 | 200,201 | 5.9% |
| clean | Gradient-Boosted Trees | 0.9815 | 0.9566 | 208,951 | 0.342 | 0.9609 | 0.9086 | 39,938 | 16,153 | 201,468 | 3.6% |
| dedup | Logistic Regression | 0.8385 | 0.7220 | 298,415 | 0.635 | 0.8955 | 0.7276 | 67,003 | 20,886 | 275,863 | 7.6% |
| dedup | Decision Tree | 0.8886 | 0.8870 | 160,415 | 0.412 | 0.9410 | 0.8188 | 41,610 | 11,794 | 159,550 | 0.5% |
| dedup | Random Forest | 0.9678 | 0.9157 | 164,788 | 0.399 | 0.9330 | 0.8751 | 26,599 | 13,395 | 160,549 | 2.6% |
| dedup | Gradient-Boosted Trees | 0.9666 | 0.9272 | 163,630 | 0.410 | 0.9315 | 0.8874 | 23,629 | 13,682 | 160,449 | 1.9% |

**Tỷ lệ chi phí 1:50**

| Dữ liệu | Mô hình | PR-AUC | F1@0.5 | Chi phí@0.5 | thr* | Recall@thr* | Precision@thr* | FP | FN | Chi phí@thr* | Giảm |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| clean | Logistic Regression | 0.8819 | 0.8211 | 1,368,612 | 0.317 | 0.9543 | 0.6475 | 214,645 | 18,857 | 1,157,495 | 15.4% |
| clean | Decision Tree | 0.9764 | 0.9506 | 881,768 | 0.090 | 0.9758 | 0.6908 | 180,460 | 9,990 | 679,960 | 22.9% |
| clean | Random Forest | 0.9835 | 0.9454 | 955,865 | 0.086 | 0.9777 | 0.6893 | 182,075 | 9,194 | 641,775 | 32.9% |
| clean | Gradient-Boosted Trees | 0.9815 | 0.9566 | 978,991 | 0.090 | 0.9767 | 0.6616 | 206,365 | 9,633 | 688,015 | 29.7% |
| dedup | Logistic Regression | 0.8385 | 0.7220 | 1,000,895 | 0.133 | 0.9609 | 0.2760 | 503,743 | 7,809 | 894,193 | 10.7% |
| dedup | Decision Tree | 0.8886 | 0.8870 | 661,215 | 0.129 | 0.9716 | 0.4464 | 240,825 | 5,668 | 524,225 | 20.7% |
| dedup | Random Forest | 0.9678 | 0.9157 | 745,628 | 0.130 | 0.9729 | 0.4699 | 219,339 | 5,409 | 489,789 | 34.3% |
| dedup | Gradient-Boosted Trees | 0.9666 | 0.9272 | 761,750 | 0.113 | 0.9754 | 0.4184 | 270,898 | 4,924 | 517,098 | 32.1% |

**Tỷ lệ chi phí 1:100**

| Dữ liệu | Mô hình | PR-AUC | F1@0.5 | Chi phí@0.5 | thr* | Recall@thr* | Precision@thr* | FP | FN | Chi phí@thr* | Giảm |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| clean | Logistic Regression | 0.8819 | 0.8211 | 2,592,412 | 0.020 | 0.9929 | 0.2033 | 1,607,602 | 2,930 | 1,900,602 | 26.7% |
| clean | Decision Tree | 0.9764 | 0.9506 | 1,739,568 | 0.048 | 0.9948 | 0.3406 | 795,496 | 2,154 | 1,010,896 | 41.9% |
| clean | Random Forest | 0.9835 | 0.9454 | 1,884,765 | 0.053 | 0.9937 | 0.3806 | 668,020 | 2,619 | 929,920 | 50.7% |
| clean | Gradient-Boosted Trees | 0.9815 | 0.9566 | 1,941,541 | 0.055 | 0.9931 | 0.3555 | 743,672 | 2,837 | 1,027,372 | 47.1% |
| dedup | Logistic Regression | 0.8385 | 0.7220 | 1,878,995 | 0.096 | 0.9746 | 0.2160 | 706,892 | 5,067 | 1,213,592 | 35.4% |
| dedup | Decision Tree | 0.8886 | 0.8870 | 1,287,215 | 0.060 | 0.9958 | 0.2443 | 615,409 | 849 | 700,309 | 45.6% |
| dedup | Random Forest | 0.9678 | 0.9157 | 1,471,678 | 0.080 | 0.9910 | 0.2880 | 489,707 | 1,793 | 669,007 | 54.5% |
| dedup | Gradient-Boosted Trees | 0.9666 | 0.9272 | 1,509,400 | 0.080 | 0.9905 | 0.2713 | 531,666 | 1,907 | 722,366 | 52.1% |

## 3. Kịch bản 2 — leave-one-day-out (tỷ lệ 1:50)

Ngưỡng của mỗi fold chọn trên validation (9 ngày còn lại). Recall cao chỉ có ý nghĩa khi FPR thấp: FPR gần 1 nghĩa là mô hình báo động gần như mọi luồng bình thường. Chi phí /1k luồng = 1000·(FP + 50·FN)/số luồng của ngày, để so sánh các ngày có kích thước khác nhau (ngày 20/02 lớn gấp ~7 lần các ngày khác nên chi phối tổng chi phí).

| Ngày test | Tấn công chưa thấy khi train | Logistic Regression recall / FPR / chi phí/1k | Decision Tree recall / FPR / chi phí/1k | Random Forest recall / FPR / chi phí/1k | Gradient-Boosted Trees recall / FPR / chi phí/1k |
|---|---|---:|---:|---:|---:|
| 2018-02-14 | **họ BruteForce** | 0.003 / 0.369 / 7,887 | 0.001 / 0.230 / 7,783 | 0.003 / 0.247 / 7,783 | 1.000 / 0.199 / 169 |
| 2018-02-15 | nhãn DoS attacks-GoldenEye, DoS attacks-Slowloris | 0.746 / 0.394 / 1,246 | 0.348 / 0.202 / 2,444 | 0.893 / 0.221 / 575 | 0.609 / 0.165 / 1,509 |
| 2018-02-16 | nhãn DoS attacks-Hulk, DoS attacks-SlowHTTPTest | 0.987 / 0.968 / 890 | 0.153 / 0.974 / 11,129 | 1.000 / 0.984 / 743 | 0.979 / 1.000 / 1,011 |
| 2018-02-20 | nhãn DDoS attacks-LOIC-HTTP | 0.720 / 0.428 / 1,864 | 0.530 / 0.519 / 2,952 | 0.688 / 0.586 / 2,175 | 0.515 / 0.603 / 3,107 |
| 2018-02-21 | nhãn DDOS attack-HOIC, DDOS attack-LOIC-UDP | 0.025 / 0.001 / 17,421 | 0.157 / 0.001 / 15,070 | 1.000 / 0.995 / 640 | 1.000 / 0.995 / 640 |
| 2018-02-22 | – | 0.551 / 0.513 / 523 | 0.985 / 0.164 / 164 | 0.977 / 0.137 / 138 | 0.853 / 0.115 / 118 |
| 2018-02-23 | – | 0.376 / 0.527 / 549 | 0.709 / 0.106 / 116 | 0.707 / 0.116 / 127 | 0.696 / 0.172 / 183 |
| 2018-02-28 | – | 0.181 / 0.200 / 5,760 | 0.137 / 0.101 / 5,976 | 0.276 / 0.178 / 5,094 | 0.054 / 0.043 / 6,494 |
| 2018-03-01 | – | 0.170 / 0.159 / 10,491 | 0.258 / 0.189 / 9,415 | 0.331 / 0.229 / 8,536 | 0.263 / 0.190 / 9,354 |
| 2018-03-02 | **họ Bot** | 0.968 / 0.167 / 441 | 0.964 / 0.341 / 622 | 0.998 / 0.373 / 320 | 0.009 / 0.382 / 9,942 |
| **Trung bình chi phí/1k (10 ngày)** | | **4,707** | **5,567** | **2,613** | **3,253** |
| **Tổng chi phí** | | **32,156,394** | **43,023,382** | **22,364,878** | **31,508,267** |

## 4. Random Forest đa lớp

| Lớp | Support | Precision | Recall | F1 |
|---|---:|---:|---:|---:|
| Benign | 1,424,104 | 0.9900 | 0.9921 | 0.9911 |
| DoS | 29,438 | 0.9880 | 0.9994 | 0.9937 |
| DDoS | 116,999 | 0.9895 | 0.9984 | 0.9940 |
| BruteForce | 14,241 | 0.9985 | 0.9999 | 0.9992 |
| WebAttack | 139 | 0.1262 | 0.7338 | 0.2154 |
| Bot | 22,035 | 0.9997 | 0.9943 | 0.9970 |
| Infiltration | 16,982 | 0.2564 | 0.1814 | 0.2125 |

Macro-F1 = 0.7718, weighted-F1 = 0.9833

## 5. Khả năng mở rộng

| Engine | Tác vụ | Dữ liệu | Core | Trạng thái | Tổng (s) | Fit (s) | RAM đỉnh (MB) |
|---|---|---:|---:|---|---:|---:|---:|
| spark | etl | 25% | 1 | ok | 662.8 | nan | 6257.8 |
| spark | etl | 25% | 2 | ok | 395.3 | nan | 11906.0 |
| spark | etl | 25% | 4 | ok | 255.5 | nan | 10947.4 |
| spark | etl | 25% | 8 | ok | 209.6 | nan | 16078.8 |
| spark | etl | 50% | 1 | ok | 1245.9 | nan | 11299.2 |
| spark | etl | 50% | 2 | ok | 733.8 | nan | 8688.4 |
| spark | etl | 50% | 4 | ok | 417.4 | nan | 11576.0 |
| spark | etl | 50% | 8 | ok | 365.9 | nan | 12362.5 |
| spark | etl | 100% | 1 | ok | 2465.9 | nan | 10653.8 |
| spark | etl | 100% | 2 | ok | 1364.4 | nan | 9902.0 |
| spark | etl | 100% | 4 | ok | 806.2 | nan | 15840.7 |
| spark | etl | 100% | 8 | ok | 680.8 | nan | 13693.5 |
| pandas | etl | 25% | 1 | ok | 139.1 | nan | 5587.9 |
| pandas | etl | 50% | 1 | ok | 300.5 | nan | 11012.3 |
| pandas | etl | 100% | 1 | ok | 778.0 | nan | 21875.4 |
| spark | train | 25% | 1 | ok | 238.2 | 181.6 | 5191.5 |
| spark | train | 25% | 2 | ok | 138.4 | 97.4 | 6947.4 |
| spark | train | 25% | 4 | ok | 112.2 | 72.5 | 14570.3 |
| spark | train | 25% | 8 | ok | 116.7 | 75.8 | 11694.1 |
| spark | train | 50% | 1 | ok | 439.2 | 355.4 | 8449.1 |
| spark | train | 50% | 2 | ok | 254.2 | 194.8 | 7907.6 |
| spark | train | 50% | 4 | ok | 162.1 | 106.1 | 10810.3 |
| spark | train | 50% | 8 | ok | 174.7 | 107.8 | 15187.7 |
| spark | train | 100% | 1 | ok | 837.8 | 703.0 | 14494.8 |
| spark | train | 100% | 2 | ok | 503.8 | 397.9 | 17786.5 |
| spark | train | 100% | 4 | ok | 349.8 | 222.0 | 16598.7 |
| spark | train | 100% | 8 | ok | 299.4 | 208.7 | 24241.7 |
| sklearn | train | 25% | 1 | ok | 245.8 | 239.6 | 5284.0 |
| sklearn | train | 25% | 2 | ok | 127.4 | 122.0 | 5332.5 |
| sklearn | train | 25% | 4 | ok | 70.5 | 65.2 | 5291.3 |
| sklearn | train | 25% | 8 | ok | 54.1 | 48.9 | 5319.6 |
| sklearn | train | 50% | 1 | ok | 532.8 | 522.4 | 10392.4 |
| sklearn | train | 50% | 2 | ok | 264.7 | 253.6 | 10345.5 |
| sklearn | train | 50% | 4 | ok | 140.6 | 131.2 | 10326.4 |
| sklearn | train | 50% | 8 | ok | 107.9 | 98.4 | 10406.4 |
| sklearn | train | 100% | 1 | ok | 1101.3 | 1078.9 | 20409.0 |
| sklearn | train | 100% | 2 | ok | 569.9 | 548.0 | 20585.2 |
| sklearn | train | 100% | 4 | ok | 301.8 | 284.0 | 20585.5 |
| sklearn | train | 100% | 8 | ok | 232.7 | 215.0 | 20599.1 |
## 6. Ngày giữ lại: đánh giá độc lập cho speed layer

Random Forest (cấu hình `full`) huấn luyện trên 9 ngày còn lại, nên ngày giữ lại hoàn toàn chưa thấy. Cùng một mô hình, ngưỡng được chọn trên validation theo hai cách: **theo vector** (mỗi vector đặc trưng khác nhau tính một lần, như kịch bản 1 và 2) và **theo tần suất** (mỗi vector tính bằng số lần nó xuất hiện trong dữ liệu thô). Kết quả đo trên **toàn bộ dòng thô** của ngày giữ lại, đúng như khi phát lại vào Kafka; cột FPR (vector) đo trên các vector khác nhau của ngày đó. Dòng cuối là mô hình đang triển khai, **không độc lập** vì đã thấy khoảng 70% dữ liệu của ngày này khi huấn luyện.

**2018-02-14** — 1,044,751 dòng thô / 619,346 vector khác nhau; 20.8% dòng thô có vector trùng với 9 ngày huấn luyện; nhãn: Benign 663,808, FTP-BruteForce 193,354, SSH-Bruteforce 187,589

| Ngưỡng chọn theo | Tỷ lệ | thr | Recall | FPR (thô) | FPR (vector) | FPR trên validation | Cảnh báo/1k luồng | Chi phí (thô) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| vector | 1:10 | 0.361 | 0.508 | 0.119 | 0.032 | 0.024 | 260 | 1,954,233 |
| vector | 1:50 | 0.124 | 0.754 | 0.350 | 0.193 | 0.164 | 498 | 4,909,342 |
| vector | 1:100 | 0.083 | 0.883 | 0.446 | 0.309 | 0.320 | 605 | 4,769,116 |
| tần suất | 1:10 | 0.479 | 0.508 | 0.054 | 0.021 | 0.033 | 219 | 1,911,460 |
| tần suất | 1:50 | 0.376 | 0.508 | 0.072 | 0.027 | 0.056 | 231 | 9,425,732 |
| tần suất | 1:100 | 0.083 | 0.883 | 0.446 | 0.309 | 0.496 | 605 | 4,769,116 |
| *mô hình triển khai (đã thấy ngày này)* | 1:50 | 0.130 | 1.000 | 0.349 | 0.189 | – | 586 | 231,640 |

**2018-02-28** — 606,902 dòng thô / 458,133 vector khác nhau; 30.6% dòng thô có vector trùng với 9 ngày huấn luyện; nhãn: Benign 538,666, Infilteration 68,236

| Ngưỡng chọn theo | Tỷ lệ | thr | Recall | FPR (thô) | FPR (vector) | FPR trên validation | Cảnh báo/1k luồng | Chi phí (thô) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| vector | 1:10 | 0.475 | 0.165 | 0.138 | 0.043 | 0.011 | 141 | 644,176 |
| vector | 1:50 | 0.116 | 0.505 | 0.446 | 0.280 | 0.072 | 453 | 1,928,440 |
| vector | 1:100 | 0.069 | 0.672 | 0.609 | 0.482 | 0.166 | 616 | 2,568,683 |
| tần suất | 1:10 | 0.573 | 0.122 | 0.100 | 0.031 | 0.006 | 103 | 653,106 |
| tần suất | 1:50 | 0.408 | 0.182 | 0.153 | 0.050 | 0.046 | 156 | 2,872,624 |
| tần suất | 1:100 | 0.263 | 0.248 | 0.210 | 0.090 | 0.086 | 214 | 5,243,961 |
| *mô hình triển khai (đã thấy ngày này)* | 1:50 | 0.130 | 0.755 | 0.644 | 0.526 | – | 656 | 1,183,218 |

**2018-03-02** — 1,044,525 dòng thô / 771,587 vector khác nhau; 11.0% dòng thô có vector trùng với 9 ngày huấn luyện; nhãn: Benign 758,334, Bot 286,191

| Ngưỡng chọn theo | Tỷ lệ | thr | Recall | FPR (thô) | FPR (vector) | FPR trên validation | Cảnh báo/1k luồng | Chi phí (thô) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| vector | 1:10 | 0.367 | 0.396 | 0.255 | 0.212 | 0.020 | 294 | 1,922,539 |
| vector | 1:50 | 0.134 | 0.984 | 0.480 | 0.377 | 0.155 | 618 | 592,207 |
| vector | 1:100 | 0.081 | 0.990 | 0.584 | 0.500 | 0.357 | 696 | 722,664 |
| tần suất | 1:10 | 0.429 | 0.059 | 0.210 | 0.203 | 0.035 | 169 | 2,853,127 |
| tần suất | 1:50 | 0.386 | 0.202 | 0.219 | 0.207 | 0.039 | 214 | 11,591,637 |
| tần suất | 1:100 | 0.081 | 0.990 | 0.584 | 0.500 | 0.538 | 696 | 722,664 |
| *mô hình triển khai (đã thấy ngày này)* | 1:50 | 0.130 | 1.000 | 0.440 | 0.328 | – | 594 | 333,883 |

**Đo trực tiếp trên speed layer** (Kafka → Spark Structured Streaming → MongoDB, mô hình ngày giữ lại; độ trễ = từ lúc gửi vào Kafka đến khi batch đã chấm điểm và ghi xong cảnh báo):

| Lần chạy | Luồng | Tốc độ gửi | thr | Recall | FPR | Độ trễ TB (s) | Chờ trong Kafka (s) | Xử lý batch (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 02/03, 400 luồng/s | 40,000 | 400/s | 0.134 | 0.965 | 0.726 | 10.9 | 4.7 | 6.2 |
| 02/03, 1000 luồng/s | 40,000 | 1000/s | 0.134 | 0.965 | 0.726 | 9.8 | 3.8 | 6.0 |
