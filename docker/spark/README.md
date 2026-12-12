# `docker/spark/`: môi trường Spark

Công thức dựng container Spark. Cùng một container được dùng cho máy chủ Spark, 2 máy xử lý, phần chấm điểm thời gian thực và các lệnh huấn luyện chạy trên máy cá nhân.

| File | Vai trò |
|---|---|
| `Dockerfile` | Bắt đầu từ Spark 4.0.1, cài thêm thư viện Python và bộ kết nối Kafka |
| `requirements.txt` | Danh sách thư viện Python kèm phiên bản |

Không cần chạy riêng thư mục này: [docker-compose.yml](../../docker-compose.yml) tự dùng nó khi chạy `docker compose up -d --build`. Container của trang web được khai báo riêng ở [web/Dockerfile](../../web/Dockerfile).
