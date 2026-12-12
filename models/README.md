# `models/`: mô hình đã huấn luyện

Hai mô hình Random Forest được hệ thống thời gian thực sử dụng. Spark tự nạp từ thư mục này khi khởi động, không cần huấn luyện lại.

| Đường dẫn | Vai trò |
|---|---|
| `binary/` | Trả lời: luồng mạng này có phải tấn công không? |
| `multiclass_rf/` | Trả lời: nếu bị cảnh báo thì là loại tấn công nào? |
| `deploy.json` | Thông tin triển khai: mô hình đang dùng, 69 đặc trưng đầu vào, ngưỡng cảnh báo cho các tỷ lệ chi phí 1:10, 1:50, 1:100 (mặc định 0,130 ở tỷ lệ 1:50) |

## Bên trong mỗi mô hình

Thư mục `stages/` chứa 3 bước, chạy lần lượt:

| Bước | Vai trò |
|---|---|
| `0_SQLTransformer_…` | Điền 0 cho giá trị lỗi và thu nhỏ các số quá lớn bằng hàm log |
| `1_VectorAssembler_…` | Gộp 69 đặc trưng thành một vector |
| `2_RandomForestClassifier_…` | Rừng cây quyết định (`data/` chứa các cây, `treesMetadata/` chứa thông tin của từng cây) |

Các file `part-…`, `_SUCCESS` và `.crc` do Spark tự sinh. **Không sửa, đổi tên hoặc xoá**, vì Spark kiểm tra các file này khi nạp mô hình.

## Cập nhật mô hình

Chép `colab_out/models/` từ Google Drive đè lên thư mục này, rồi chạy:

```powershell
docker compose restart scorer
```

Mô hình được tạo bởi [train.py](../src/ids/train.py).
