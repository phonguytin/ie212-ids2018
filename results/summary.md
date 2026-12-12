# Tóm tắt kết quả thực nghiệm

Cách viết số trong file này: dấu chấm ngăn phần thập phân, dấu phẩy ngăn hàng nghìn (1,364.4 là một nghìn ba trăm sáu mươi bốn phẩy bốn). Ý nghĩa các từ viết tắt xem tại [README.md](README.md).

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

### 1b. Kiểm chứng file CSV gốc

Timestamp trong CSV ghi theo kiểu 12 giờ nhưng mất AM/PM (giá trị chỉ từ 01:00 đến 12:59), nên giờ 01–07 được hiểu là buổi chiều (13–19 giờ). Các dòng không sắp theo thời gian, nên không thể kết luận file bị cắt chỉ từ timestamp cuối; thay vào đó so độ phủ theo giờ và khoảng thời gian của từng tấn công với lịch chính thức của CIC.

| Ngày | Số dòng | = giới hạn Excel | Giờ có dữ liệu (≥100 dòng) | Tấn công: trong dữ liệu / theo lịch |
|---|---:|:---:|---|---|
| 2018-02-14 | 1,048,575 | có | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 | FTP-BruteForce 10:33–12:10 (193,360); SSH-Bruteforce 14:01–15:32 (187,589) / FTP-BruteForce 10:32–12:09; SSH-Bruteforce 14:01–15:31 |
| 2018-02-15 | 1,048,575 | có | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 | DoS attacks-GoldenEye 09:27–10:02 (41,508); DoS attacks-Slowloris 11:00–11:42 (10,990) / DoS-GoldenEye 09:26–10:09; DoS-Slowloris 10:59–11:40 |
| 2018-02-16 | 1,048,575 | có | 9, 10, 13 | DoS attacks-Hulk 13:45–13:48 (461,912); DoS attacks-SlowHTTPTest 10:12–10:58 (139,890) / DoS-SlowHTTPTest 10:12–11:08; DoS-Hulk 13:45–14:19 |
| 2018-02-20 | 7,948,748 |  | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19 | DDoS attacks-LOIC-HTTP giờ 10, 11, 13 (576,191) / DDoS-LOIC-HTTP 10:12–11:17; DDoS-LOIC-UDP 13:13–13:32 |
| 2018-02-21 | 1,048,575 | có | 8, 9, 10, 14 | DDOS attack-HOIC 14:11–14:33 (686,012); DDOS attack-LOIC-UDP 10:08–10:43 (1,730) / DDoS-LOIC-UDP 10:09–10:43; DDoS-HOIC 14:05–15:05 |
| 2018-02-22 | 1,048,575 | có | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 | Brute Force -Web 10:13–11:23 (249); Brute Force -XSS 13:51–14:28 (79); SQL Injection giờ 11, 13, 16 (34) / BruteForce-Web 10:17–11:24; BruteForce-XSS 13:50–14:29; SQL-Injection 16:15–16:29 |
| 2018-02-23 | 1,048,575 | có | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 | Brute Force -Web 09:17–11:02 (362); Brute Force -XSS 13:01–14:10 (151); SQL Injection giờ 10, 15 (53) / BruteForce-Web 10:03–11:03; BruteForce-XSS 13:00–14:10; SQL-Injection 15:05–15:18 |
| 2018-02-28 | 613,104 |  | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 | Infilteration giờ 10, 11, 12, 13, 14 (68,871) / Infiltration 10:50–12:05; Infiltration 13:42–14:40 |
| 2018-03-01 | 331,125 |  | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 | Infilteration giờ 9, 10, 14, 15 (93,063) / Infiltration 09:57–10:55; Infiltration 14:00–15:37 |
| 2018-03-02 | 1,048,575 | có | 8, 9, 10, 11, 12, 13, 14, 15, 16, 17 | Bot giờ 10, 11, 12, 13, 14, 15 (286,191) / Bot 10:11–11:34; Bot 14:24–15:55 |

| Nhãn | Số dòng | <1 ms | 1 ms–0,1 s | 0,1–10 s | 10–119 s | 119–120 s |
|---|---:|---:|---:|---:|---:|---:|
| Benign | 13,484,708 | 33.6% | 21.3% | 29.4% | 15.2% | 0.5% |
| DDOS attack-HOIC | 686,012 | 4.9% | 95.1% | 0.0% | 0.0% | 0.0% |
| DDoS attacks-LOIC-HTTP | 576,191 | 0.0% | 0.3% | 61.7% | 37.9% | 0.1% |
| DoS attacks-Hulk | 461,912 | 14.4% | 82.0% | 3.3% | 0.3% | 0.0% |
| Bot | 286,191 | 49.9% | 50.0% | 0.1% | 0.1% | 0.0% |
| FTP-BruteForce | 193,360 | 100.0% | 0.0% | 0.0% | 0.0% | 0.0% |
| SSH-Bruteforce | 187,589 | 50.0% | 0.0% | 50.0% | 0.0% | 0.0% |
| Infilteration | 161,934 | 47.9% | 18.5% | 20.3% | 12.8% | 0.5% |
| DoS attacks-SlowHTTPTest | 139,890 | 100.0% | 0.0% | 0.0% | 0.0% | 0.0% |
| DoS attacks-GoldenEye | 41,508 | 0.0% | 2.3% | 64.2% | 33.5% | 0.0% |
| DoS attacks-Slowloris | 10,990 | 9.6% | 0.6% | 21.1% | 68.8% | 0.0% |
| DDOS attack-LOIC-UDP | 1,730 | 0.0% | 0.1% | 1.3% | 5.6% | 93.1% |
| Brute Force -Web | 611 | 29.3% | 2.5% | 22.7% | 45.5% | 0.0% |
| Brute Force -XSS | 230 | 46.5% | 2.6% | 1.7% | 49.1% | 0.0% |
| SQL Injection | 87 | 36.8% | 2.3% | 59.8% | 1.1% | 0.0% |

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

Mốc so sánh tầm thường (trung bình 10 ngày, tỷ lệ 1:50): **luôn cảnh báo** = 849/1k luồng (recall 1.000, FPR 1.000); **không bao giờ cảnh báo** = 7,559/1k luồng (recall 0.000, FPR 0.000).

### 3b. Độ ổn định theo seed (3 seed: 7, 42, 2024)

Seed thay đổi cách chia 9 ngày huấn luyện thành train/validation và nửa tập train được lấy mẫu; ngày test và tham số mô hình giữ nguyên. Ô ghi trung bình ± độ lệch chuẩn; **in đậm** khi recall giữa các seed chênh nhau hơn 0,3.

| Ngày test | Logistic Regression recall / FPR | Decision Tree recall / FPR | Random Forest recall / FPR | Gradient-Boosted Trees recall / FPR |
|---|---:|---:|---:|---:|
| 2018-02-14 | 0.00 ± 0.00 / 0.33 ± 0.02 | **0.33 ± 0.47 / 0.23 ± 0.01** | 0.00 ± 0.00 / 0.24 ± 0.01 | 1.00 ± 0.00 / 0.26 ± 0.04 |
| 2018-02-15 | 0.77 ± 0.02 / 0.37 ± 0.02 | **0.40 ± 0.14 / 0.22 ± 0.02** | 0.89 ± 0.01 / 0.23 ± 0.01 | 0.62 ± 0.03 / 0.23 ± 0.07 |
| 2018-02-16 | 0.96 ± 0.02 / 0.96 ± 0.00 | **0.30 ± 0.19 / 0.98 ± 0.00** | 1.00 ± 0.00 / 0.99 ± 0.01 | 0.98 ± 0.01 / 1.00 ± 0.00 |
| 2018-02-20 | 0.80 ± 0.12 / 0.49 ± 0.09 | 0.53 ± 0.00 / 0.57 ± 0.04 | 0.79 ± 0.13 / 0.58 ± 0.01 | 0.51 ± 0.00 / 0.60 ± 0.06 |
| 2018-02-21 | 0.14 ± 0.08 / 0.00 ± 0.00 | **0.44 ± 0.38 / 0.00 ± 0.00** | 1.00 ± 0.00 / 0.76 ± 0.33 | 0.99 ± 0.01 / 0.99 ± 0.00 |
| 2018-02-22 | 0.55 ± 0.00 / 0.50 ± 0.02 | 0.99 ± 0.01 / 0.14 ± 0.02 | 0.99 ± 0.01 / 0.15 ± 0.01 | 0.86 ± 0.01 / 0.13 ± 0.01 |
| 2018-02-23 | 0.37 ± 0.00 / 0.51 ± 0.01 | 0.62 ± 0.06 / 0.11 ± 0.00 | 0.70 ± 0.00 / 0.12 ± 0.01 | 0.68 ± 0.01 / 0.11 ± 0.04 |
| 2018-02-28 | 0.18 ± 0.00 / 0.19 ± 0.01 | 0.21 ± 0.05 / 0.12 ± 0.02 | 0.26 ± 0.08 / 0.17 ± 0.04 | 0.07 ± 0.01 / 0.05 ± 0.00 |
| 2018-03-01 | 0.18 ± 0.01 / 0.17 ± 0.01 | 0.24 ± 0.02 / 0.16 ± 0.02 | 0.28 ± 0.04 / 0.18 ± 0.04 | 0.25 ± 0.04 / 0.18 ± 0.02 |
| 2018-03-02 | 0.97 ± 0.00 / 0.17 ± 0.01 | **0.65 ± 0.45 / 0.30 ± 0.04** | 0.99 ± 0.01 / 0.34 ± 0.02 | 0.01 ± 0.00 / 0.35 ± 0.03 |

| Chi phí trung bình /1k luồng | seed 7 | seed 42 | seed 2024 | Trung bình ± độ lệch |
|---|---:|---:|---:|---:|
| Logistic Regression, 10 ngày | 4,426 | 4,707 | 4,233 | 4,455 ± 195 |
| Decision Tree, 10 ngày | 5,515 | 5,567 | 3,599 | 4,894 ± 916 |
| Random Forest, 10 ngày | 2,670 | 2,613 | 2,571 | 2,618 ± 41 |
| Gradient-Boosted Trees, 10 ngày | 3,347 | 3,253 | 3,191 | 3,263 ± 64 |
| *Mốc tầm thường: luôn cảnh báo*, 10 ngày | 849 | 849 | 849 | 849 ± 0 |
| Logistic Regression, bỏ 16/02 và 21/02 (file thiếu dữ liệu) | 3,546 | 3,595 | 3,365 | 3,502 ± 99 |
| Decision Tree, bỏ 16/02 và 21/02 (file thiếu dữ liệu) | 3,726 | 3,684 | 3,685 | 3,698 ± 19 |
| Random Forest, bỏ 16/02 và 21/02 (file thiếu dữ liệu) | 3,220 | 3,094 | 3,039 | 3,118 ± 76 |
| Gradient-Boosted Trees, bỏ 16/02 và 21/02 (file thiếu dữ liệu) | 3,926 | 3,859 | 3,799 | 3,861 ± 52 |
| *Mốc tầm thường: luôn cảnh báo*, bỏ 16/02 và 21/02 (file thiếu dữ liệu) | 886 | 886 | 886 | 886 ± 0 |

So sánh chi phí trung bình/1k luồng (10 ngày) qua cả 3 tỷ lệ chi phí (mốc *luôn cảnh báo* = 849):

| Tỷ lệ | Mô hình | seed 7 | seed 42 | seed 2024 | Trung bình ± độ lệch |
|---|---|---:|---:|---:|---:|
| 1:10 | Logistic Regression | 1,287 | 1,286 | 1,282 | 1,285 ± 2 |
| 1:10 | Decision Tree | 1,319 | 1,488 | 1,102 | 1,303 ± 158 |
| 1:10 | Random Forest | 928 | 964 | 1,017 | 970 ± 36 |
| 1:10 | Gradient-Boosted Trees | 1,260 | 1,150 | 1,228 | 1,213 ± 46 |
| 1:50 | Logistic Regression | 4,426 | 4,707 | 4,233 | 4,455 ± 195 |
| 1:50 | Decision Tree | 5,515 | 5,567 | 3,599 | 4,894 ± 916 |
| 1:50 | Random Forest | 2,670 | 2,613 | 2,571 | 2,618 ± 41 |
| 1:50 | Gradient-Boosted Trees | 3,347 | 3,253 | 3,191 | 3,263 ± 64 |
| 1:100 | Logistic Regression | 4,906 | 5,171 | 4,965 | 5,014 ± 114 |
| 1:100 | Decision Tree | 5,870 | 7,282 | 4,756 | 5,969 ± 1,034 |
| 1:100 | Random Forest | 3,939 | 4,155 | 3,971 | 4,022 ± 95 |
| 1:100 | Gradient-Boosted Trees | 3,514 | 2,818 | 3,444 | 3,259 ± 313 |

### 3c. Giải thích kết quả kịch bản 2

**Vector trùng hệt vector Benign** (trên dữ liệu sạch, chưa khử trùng lặp): với mỗi nhãn tấn công, tỷ lệ vector / dòng có cùng 69 đặc trưng với ít nhất một dòng Benign; cột cuối là số dòng mà vector đó xuất hiện dưới nhãn Benign nhiều hơn.

| Nhãn | Vector | Dòng | Vector trùng Benign | Dòng trùng Benign | Dòng mà Benign chiếm đa số |
|---|---:|---:|---:|---:|---:|
| Infilteration | 113,819 | 160,639 | 18.7% | 40.9% | 47,664 |
| Bot | 144,535 | 286,191 | 0.1% | 2.6% | 33 |
| Brute Force -XSS | 228 | 230 | 1.3% | 1.3% | 3 |
| SQL Injection | 84 | 87 | 1.2% | 1.1% | 1 |
| DoS attacks-Slowloris | 9,908 | 10,990 | 0.5% | 1.1% | 105 |
| Brute Force -Web | 555 | 611 | 0.5% | 0.5% | 3 |
| DDOS attack-HOIC | 198,861 | 686,012 | 0.0% | 0.0% | 0 |
| DDOS attack-LOIC-UDP | 1,730 | 1,730 | 0.0% | 0.0% | 0 |
| DDoS attacks-LOIC-HTTP | 575,364 | 576,191 | 0.0% | 0.0% | 0 |
| DoS attacks-GoldenEye | 41,406 | 41,508 | 0.0% | 0.0% | 0 |
| DoS attacks-Hulk | 145,199 | 461,912 | 0.0% | 0.0% | 0 |
| DoS attacks-SlowHTTPTest | 55 | 139,890 | 0.0% | 0.0% | 0 |
| FTP-BruteForce | 53 | 193,354 | 0.0% | 0.0% | 0 |
| SSH-Bruteforce | 94,048 | 187,589 | 0.0% | 0.0% | 0 |

**Ngày test 2018-02-14** (nhãn chưa thấy khi train: FTP-BruteForce, SSH-Bruteforce)

| Mô hình | Ngưỡng 1:50 | 5 đặc trưng quan trọng nhất | Tỷ lệ cảnh báo theo nhãn (xác suất trung vị) |
|---|---:|---|---|
| Random Forest | 0.146 | fwd_pkt_len_max (0.08), init_bwd_win_byts (0.07), tot_fwd_pkts (0.06), fwd_pkt_len_mean (0.05), init_fwd_win_byts (0.05) | Benign 0.210 (0.05); FTP-BruteForce 1.000 (0.55); SSH-Bruteforce 0.004 (0.05) |
| Gradient-Boosted Trees | 0.154 | tot_fwd_pkts (0.21), init_fwd_win_byts (0.16), init_bwd_win_byts (0.10), fwd_header_len (0.05), fwd_seg_size_min (0.05) | Benign 0.177 (0.09); FTP-BruteForce 1.000 (0.48); SSH-Bruteforce 1.000 (0.89) |

Trung vị đặc trưng (giá trị gốc) theo nhóm:

| Nhóm | fwd_pkt_len_max | init_bwd_win_byts | tot_fwd_pkts | fwd_pkt_len_mean | init_fwd_win_byts | flow_pkts_s | fwd_header_len | fwd_seg_size_min | bwd_header_len |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| test:Benign | 53 | 55 | 3 | 42 | 8192 | 17.4769 | 72 | 20 | 32 |
| test:FTP-BruteForce | 0 | 0 | 1 | 0 | 26883 | 74074.1 | 40 | 40 | 20 |
| test:SSH-Bruteforce | 640 | 230 | 22 | 87.6364 | 26883 | 117.775 | 712 | 32 | 712 |
| train:Benign | 140 | 149 | 5 | 49.3333 | 8192 | 9.08262 | 96 | 20 | 92 |
| train:Bot | 326 | 219 | 3 | 108.667 | 8192 | 641.672 | 72 | 20 | 92 |
| train:DDoS | 20 | 211 | 3 | 6.66667 | 8192 | 4.95197 | 72 | 20 | 92 |
| train:DoS | 0 | -1 | 3 | 0 | 225 | 34.9142 | 96 | 32 | 0 |
| train:Infiltration | 44 | -1 | 2 | 39 | 255 | 63.9636 | 40 | 20 | 16 |
| train:WebAttack | 500 | 219 | 5 | 161.5 | 2053 | 4.56043 | 60 | 20 | 20 |

**Ngày test 2018-03-02** (nhãn chưa thấy khi train: Bot)

| Mô hình | Ngưỡng 1:50 | 5 đặc trưng quan trọng nhất | Tỷ lệ cảnh báo theo nhãn (xác suất trung vị) |
|---|---:|---|---|
| Random Forest | 0.119 | fwd_pkt_len_max (0.11), init_bwd_win_byts (0.09), init_fwd_win_byts (0.06), fwd_pkt_len_mean (0.05), flow_iat_min (0.04) | Benign 0.395 (0.09); Bot 0.969 (0.34) |
| Gradient-Boosted Trees | 0.126 | init_fwd_win_byts (0.24), bwd_pkt_len_max (0.10), fwd_iat_std (0.10), totlen_fwd_pkts (0.09), init_bwd_win_byts (0.07) | Benign 0.317 (0.09); Bot 0.021 (0.11) |

Trung vị đặc trưng (giá trị gốc) theo nhóm:

| Nhóm | fwd_pkt_len_max | init_bwd_win_byts | init_fwd_win_byts | fwd_pkt_len_mean | flow_iat_min | fwd_iat_std | bwd_pkt_len_max | totlen_fwd_pkts | fwd_seg_size_min |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| test:Benign | 103 | 141 | 8192 | 48 | 46 | 35591.6 | 231 | 161 | 20 |
| test:Bot | 326 | 219 | 8192 | 108.667 | 15 | 311.127 | 112 | 326 | 20 |
| train:Benign | 140 | 149 | 8192 | 49.3333 | 30 | 35477.6 | 231 | 161 | 20 |
| train:BruteForce | 640 | 230 | 26883 | 87.6364 | 4 | 28102.8 | 976 | 1928 | 32 |
| train:DDoS | 20 | 211 | 8192 | 6.66667 | 6 | 200.111 | 935 | 20 | 20 |
| train:DoS | 0 | -1 | 225 | 0 | 10526 | 9039.65 | 0 | 0 | 32 |
| train:Infiltration | 44 | -1 | 255 | 39 | 53 | 0 | 102 | 51 | 20 |
| train:WebAttack | 500 | 219 | 2053 | 161.5 | 20 | 415726 | 0 | 646 | 20 |

**Ngày test 2018-02-28** (nhãn chưa thấy khi train: không)

| Mô hình | Ngưỡng 1:50 | 5 đặc trưng quan trọng nhất | Tỷ lệ cảnh báo theo nhãn (xác suất trung vị) |
|---|---:|---|---|
| Random Forest | 0.097 | init_bwd_win_byts (0.13), fwd_pkt_len_max (0.10), init_fwd_win_byts (0.06), fwd_pkt_len_mean (0.05), flow_iat_mean (0.04) | Benign 0.206 (0.05); Infilteration 0.332 (0.07) |
| Gradient-Boosted Trees | 0.155 | init_bwd_win_byts (0.24), init_fwd_win_byts (0.15), fwd_iat_std (0.12), pkt_len_mean (0.08), bwd_pkt_len_max (0.05) | Benign 0.153 (0.07); Infilteration 0.214 (0.09) |

Trung vị đặc trưng (giá trị gốc) theo nhóm:

| Nhóm | init_bwd_win_byts | fwd_pkt_len_max | init_fwd_win_byts | fwd_pkt_len_mean | flow_iat_mean | fwd_seg_size_avg | fwd_iat_std | pkt_len_mean | bwd_pkt_len_max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| test:Benign | 0 | 46 | 1024 | 41 | 48103.7 | 41 | 1013.28 | 65.4 | 131 |
| test:Infilteration | -1 | 43 | 253 | 39 | 13508.7 | 39 | 0 | 56.6 | 100 |
| train:Benign | 149 | 140 | 8192 | 49.3333 | 119450 | 49.3333 | 35553.3 | 79.3333 | 232 |
| train:Bot | 219 | 326 | 8192 | 108.667 | 1817.83 | 108.667 | 311.127 | 56.875 | 112 |
| train:BruteForce | 230 | 640 | 26883 | 87.6364 | 8684.44 | 87.6364 | 28100.4 | 102.422 | 976 |
| train:DDoS | 211 | 20 | 8192 | 6.66667 | 235596 | 6.66667 | 200.818 | 123 | 935 |
| train:DoS | -1 | 0 | 225 | 0 | 48753 | 0 | 9039.65 | 0 | 0 |
| train:Infiltration | 0 | 44 | 258 | 39 | 37436 | 39 | 41.0122 | 58 | 104 |
| train:WebAttack | 219 | 500 | 2053 | 161.5 | 220129 | 161.5 | 415726 | 112.222 | 0 |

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
| spark | etl | 25% | 1 | ok | 662.8 | – | 6257.8 |
| spark | etl | 25% | 2 | ok | 395.3 | – | 11906.0 |
| spark | etl | 25% | 4 | ok | 255.5 | – | 10947.4 |
| spark | etl | 25% | 8 | ok | 209.6 | – | 16078.8 |
| spark | etl | 50% | 1 | ok | 1245.9 | – | 11299.2 |
| spark | etl | 50% | 2 | ok | 733.8 | – | 8688.4 |
| spark | etl | 50% | 4 | ok | 417.4 | – | 11576.0 |
| spark | etl | 50% | 8 | ok | 365.9 | – | 12362.5 |
| spark | etl | 100% | 1 | ok | 2465.9 | – | 10653.8 |
| spark | etl | 100% | 2 | ok | 1364.4 | – | 9902.0 |
| spark | etl | 100% | 4 | ok | 806.2 | – | 15840.7 |
| spark | etl | 100% | 8 | ok | 680.8 | – | 13693.5 |
| pandas | etl | 25% | 1 | ok | 139.1 | – | 5587.9 |
| pandas | etl | 50% | 1 | ok | 300.5 | – | 11012.3 |
| pandas | etl | 100% | 1 | ok | 778.0 | – | 21875.4 |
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

### 5a. Mức tăng tốc khi thêm core (100% dữ liệu, tính theo tổng thời gian)

| Tác vụ | 1 core | 2 core | 4 core | 8 core |
|---|---:|---:|---:|---:|
| Spark: CSV → Parquet | 2,466 s (×1.00) | 1,364 s (×1.81) | 806 s (×3.06) | 681 s (×3.62) |
| Spark: huấn luyện RF | 838 s (×1.00) | 504 s (×1.66) | 350 s (×2.40) | 299 s (×2.80) |
| scikit-learn: huấn luyện RF | 1,101 s (×1.00) | 570 s (×1.93) | 302 s (×3.65) | 233 s (×4.73) |

### 5b. Khi giới hạn bộ nhớ

Cùng benchmark, chạy trong một container giới hạn bộ nhớ (Docker container -m 8g (no swap), Spark driver 5g), 4 core. Mỗi lần đo là một tiến trình riêng; `oom` là tiến trình bị hệ điều hành kill vì hết bộ nhớ.

| Tác vụ | Dữ liệu | Spark: trạng thái / giây / RAM đỉnh (MB) | pandas, scikit-learn: trạng thái / giây / RAM đỉnh (MB) |
|---|---:|---|---|
| CSV → Parquet | 25% | ok / 183 / 5,457 | ok / 99 / 5,608 |
| CSV → Parquet | 50% | ok / 315 / 5,578 | OOM / 49 / 8,171 |
| CSV → Parquet | 100% | ok / 588 / 6,167 | OOM / 98 / 8,196 |
| Huấn luyện RF | 25% | ok / 67 / 5,981 (PR-AUC 0.957) | ok / 47 / 6,352 (PR-AUC 0.959) |
| Huấn luyện RF | 50% | ok / 124 / 6,169 (PR-AUC 0.958) | OOM / 6 / 8,171 |
| Huấn luyện RF | 100% | ok / 218 / 6,210 (PR-AUC 0.957) | OOM / 6 / 8,013 |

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
| *mốc tầm thường: luôn cảnh báo* | mọi tỷ lệ | 0.000 | 1.000 | 1.000 | 1.000 | – | 1,000 | 663,808 |
| *mốc tầm thường: không cảnh báo* | 1:50 | 1.000 | 0.000 | 0.000 | 0.000 | – | 0 | 19,047,150 |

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
| *mốc tầm thường: luôn cảnh báo* | mọi tỷ lệ | 0.000 | 1.000 | 1.000 | 1.000 | – | 1,000 | 538,666 |
| *mốc tầm thường: không cảnh báo* | 1:50 | 1.000 | 0.000 | 0.000 | 0.000 | – | 0 | 3,411,800 |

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
| *mốc tầm thường: luôn cảnh báo* | mọi tỷ lệ | 0.000 | 1.000 | 1.000 | 1.000 | – | 1,000 | 758,334 |
| *mốc tầm thường: không cảnh báo* | 1:50 | 1.000 | 0.000 | 0.000 | 0.000 | – | 0 | 14,309,550 |

**Đo trực tiếp trên speed layer** (Kafka → Spark Structured Streaming → MongoDB, độ trễ = từ lúc gửi vào Kafka đến khi batch đã chấm điểm và ghi xong cảnh báo; khi có thêm mô hình đa lớp, mỗi batch chấm hai mô hình nên thời gian xử lý tăng):

| Lần chạy | Mô hình | Luồng | Tốc độ gửi | thr | Recall | FPR | Độ trễ TB (s) | Chờ trong Kafka (s) | Xử lý batch (s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 02/03, 400 luồng/s, trước tối ưu | RF ngày giữ lại 02/03, chỉ nhị phân | 40,000 | 400/s | 0.134 | 0.965 | 0.726 | 10.9 | 4.7 | 6.2 |
| 02/03, 1000 luồng/s, trước tối ưu | RF ngày giữ lại 02/03, chỉ nhị phân | 40,000 | 1000/s | 0.134 | 0.965 | 0.726 | 9.8 | 3.8 | 6.0 |
| 02/03, 400 luồng/s, sau tối ưu | RF ngày giữ lại 02/03, chỉ nhị phân | 40,000 | 400/s | 0.134 | 0.965 | 0.726 | 5.4 | 2.1 | 3.3 |
| 02/03, 1000 luồng/s, sau tối ưu | RF ngày giữ lại 02/03, chỉ nhị phân | 40,000 | 1000/s | 0.134 | 0.965 | 0.726 | 5.5 | 2.1 | 3.4 |
| 02/03, 400 luồng/s, trước tối ưu | RF triển khai (Colab, đã thấy 70% ngày này) + RF đa lớp | 20,000 | 400/s | 0.130 | 1.000 | 0.404 | 18.7 | 7.0 | 11.6 |
| 02/03, 1000 luồng/s, trước tối ưu | RF triển khai (Colab, đã thấy 70% ngày này) + RF đa lớp | 20,000 | 1000/s | 0.130 | 1.000 | 0.404 | 20.6 | 8.4 | 12.2 |
| 02/03, 400 luồng/s, sau tối ưu | RF triển khai (Colab, đã thấy 70% ngày này) + RF đa lớp | 20,000 | 400/s | 0.130 | 1.000 | 0.404 | 9.8 | 3.6 | 6.2 |
| 02/03, 1000 luồng/s, sau tối ưu | RF triển khai (Colab, đã thấy 70% ngày này) + RF đa lớp | 20,000 | 1000/s | 0.130 | 1.000 | 0.404 | 11.1 | 4.0 | 7.1 |
