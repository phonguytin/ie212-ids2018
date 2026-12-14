"""Các bước biến đổi đặc trưng nằm trực tiếp *bên trong* Spark PipelineModel.

Đặt bước xử lý giá trị lỗi và biến đổi log trong SQLTransformer giúp job streaming
và nhánh phân tích file chỉ cần truyền vào các cột số thô đã chuẩn hoá tên: mô hình
tự xử lý phần còn lại, loại bỏ hoàn toàn nguy cơ sai lệch giữa train và serve.
"""
from __future__ import annotations


def _clean(col_name: str) -> str:
    """Thay thế NULL, NaN và +-Infinity bằng 0.0 trong biểu thức Spark SQL."""
    x = f"`{col_name}`"
    return (
        f"(CASE WHEN {x} IS NULL OR isnan({x}) OR abs({x}) = double('Infinity') "
        f"THEN 0D ELSE {x} END)"
    )


def _slog(col_name: str) -> str:
    """Biến đổi log có dấu: sign(x) * ln(1 + |x|).

    Phép biến đổi đơn điệu (không làm thay đổi phép tách của mô hình cây), giúp nén các
    đặc trưng có biên độ 1e9 (như flow_byts_s) cho Logistic Regression mà vẫn giữ phân biệt
    được giá trị âm hợp lệ (VD: -1 ở init_fwd_win_byts).
    """
    x = _clean(col_name)
    return f"SIGN({x}) * LN(1D + ABS({x}))"


def feature_stages(feature_cols: list[str], prefix: str, scale: bool):
    """Tạo chuỗi stage biến đổi cột số thô thành vector `{prefix}vec` (hoặc `{prefix}scaled`)."""
    from pyspark.ml.feature import SQLTransformer, StandardScaler, VectorAssembler

    select = ", ".join(f"{_slog(c)} AS `{prefix}{c}`" for c in feature_cols)
    stages = [
        SQLTransformer(statement=f"SELECT *, {select} FROM __THIS__"),
        VectorAssembler(
            inputCols=[f"{prefix}{c}" for c in feature_cols],
            outputCol=f"{prefix}vec",
            handleInvalid="keep",
        ),
    ]
    out_col = f"{prefix}vec"
    if scale:
        # StandardScaler chỉ được fit trên tập train thông qua Pipeline.fit(train).
        stages.append(
            StandardScaler(
                inputCol=out_col,
                outputCol=f"{prefix}scaled",
                withMean=True,
                withStd=True,
            )
        )
        out_col = f"{prefix}scaled"
    return stages, out_col
