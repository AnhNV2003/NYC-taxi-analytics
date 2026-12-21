# TV1-08 · Khử trùng và đối chiếu cặp huỷ

B1 gọi [dedupe_historical](../src/taxi/dedupe.py) riêng cho từng tháng trước khi
áp dụng rulebook. Có thể kiểm tra lại bằng PySpark trong môi trường của ứng dụng
với `src` trên `PYTHONPATH`.

```sh
python -m pytest -q tests/test_dc3.py
python scripts/verify_dc3.py dataset/parquet
```

Lệnh thứ hai tìm đệ quy các file `yellow_tripdata_YYYY-MM.parquet` trên đĩa cục bộ.
Chỉ trỏ đến thư mục chứa dữ liệu gốc. Chương trình từ chối hai file cùng tháng.

## Cách đếm

- Cùng hãng, giờ đón và trả, hai zone, quãng đường, fare và total thì giữ dòng
  có `trip_uid` nhỏ nhất. Các bản thừa vẫn ở Silver với cờ `duplicate` và bị loại
  khỏi cả bốn nhóm thống kê.
- Trong số dòng còn lại, ghép từng dòng âm với tối đa một dòng dương cùng hãng,
  giờ đón và trả, hai zone và trị tuyệt đối của fare. Thứ tự ghép theo `trip_uid`.
  Một cặp tương ứng **hai** dòng `voided`. Đối chiếu EDA bằng số dòng âm đã ghép.
- Dòng âm còn lại mang cờ `negative_amount`, giữ số tiền gốc ở Silver và bị loại
  khỏi mô hình giá. Chỉ số `revenue` hiện có của B3 lọc theo `is_valid_fare`,
  nên không bao gồm các khoản điều chỉnh này khi tính doanh thu thuần.
- Với crawl, B1 dùng `latest_version` theo từng `trip_uid`, ưu tiên phiên bản
  lớn nhất rồi đến `updated_at` mới nhất. Kiểm tra nhánh này bằng pytest.

## Kết quả trên bốn file tháng đầy đủ

| Tháng | Dòng gốc | Bản thừa | Fare âm | Cặp huỷ | Âm chưa ghép |
|---|---:|---:|---:|---:|---:|
| 2023-06 | 3.307.234 | 0 | 31.437 | 27.573 | 3.864 |
| 2023-07 | 2.907.108 | 0 | 31.161 | 27.242 | 3.919 |
| 2023-08 | 2.824.209 | 0 | 31.308 | 27.189 | 4.119 |
| 2023-09 | 2.846.722 | 0 | 29.566 | 25.929 | 3.637 |
| **Tổng** | **11.885.273** | **0** | **123.472** | **107.933** | **15.539** |

Đã kiểm tra 215.866 dòng huỷ và không có cờ xung đột. Các ca trùng trong
[test DC3](../tests/test_dc3.py) dùng dữ liệu tạo riêng.

Chỉ kết luận sai số khi đủ 129 tháng từ 01/2016 đến 09/2026, 689.093.408 dòng
và 4.967.499 dòng fare âm theo [EDA v1](DATA_INSIGHTS.md). Khi đó chương trình
báo lỗi nếu số bản thừa lệch quá 1% so với 124.491 hoặc số cặp huỷ lệch quá
1% so với 2.497.015. Kết quả bốn tháng chưa xác nhận được tiêu chí này.
