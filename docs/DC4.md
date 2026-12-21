# TV1-09 · Kiểm tra giá trị bất hợp lý

## Phạm vi

[Rulebook 1.2.1](../conf/cleaning_rules.yaml) dùng ngưỡng ban đầu của
[DC4](REQUIREMENTS.md). B1 chạy lại các tháng xử lý bằng phiên bản cũ.
Chờ E2 xác nhận ngưỡng và TV3 cung cấp E3 theo giai đoạn cước và mã giá.
Hiện chỉ kiểm tra phần dư cho RatecodeID 1 từ 19/12/2022, theo EDA v1.
Giá kỳ vọng bằng 2,41 + 2,60 × dặm + 0,50 × phút, σ bằng 1,33 USD.
Phần dư tuyệt đối trên 5σ chỉ tạo cờ, không tự loại chuyến khỏi doanh thu.

- Làm tròn chênh lệch đến 8 chữ số thập phân trước khi so với 0,05 USD
  hoặc 5σ để tránh sai lệch do số thực. Giữ ngoại lệ phí gộp trong extra
  và nhóm thiếu dữ liệu đồng hồ theo DC2.
- Giờ đón phải thuộc khoảng từ 01/01/2016 đến hết 30/09/2026 theo giờ
  New York. Lệch tháng nguồn trong khoảng này chỉ tạo cờ `out_of_period`.
- Khi B1 đọc Parquet với `with_time_flags=True`, giá trị khác null mà
  `try_cast` trả null nhận cờ `cast_error` và lý do cách ly `invalid_cast`.
  Thiếu giờ hoặc zone đón/trả nhận `missing_required`.
- Silver giữ số khách gốc. Khi tạo tập ML có dùng số khách, gọi
  `taxi.cleaning.for_ml(silver)` trước khi chọn cột để chuyển số khách
  bị gắn `bad_passenger_count` thành null.

## Tỷ lệ hợp lệ từ bốn tháng Parquet đầy đủ

Mẫu số là tổng số dòng gốc, kể cả bản trùng, chuyến huỷ và dòng cách ly.
Mỗi cột tính độc lập theo `is_valid_*` sau khi chạy `prepare` của B1.
Tổng tỷ lệ tính từ tổng số dòng hợp lệ chia cho 11.885.273.

| Tháng | Dòng gốc | Cách ly | Nhu cầu | Giá | Thời lượng | Tip |
|---|---:|---:|---:|---:|---:|---:|
| 06/2023 | 3.307.234 | 6 | 98,332% | 96,447% | 96,733% | 95,063% |
| 07/2023 | 2.907.108 | 4 | 98,126% | 95,911% | 96,245% | 94,921% |
| 08/2023 | 2.824.209 | 7 | 98,074% | 95,532% | 95,876% | 94,681% |
| 09/2023 | 2.846.722 | 6 | 98,178% | 94,158% | 94,569% | 92,988% |
| **Tổng** | **11.885.273** | **23** | **98,184%** | **95,550%** | **95,892%** | **94,441%** |

Để tái lập, dùng môi trường PySpark của ứng dụng với `src` trên `PYTHONPATH`.
Thư mục đầu vào chỉ chứa một file Parquet gốc cho mỗi tháng. Chương trình
đọc đệ quy và cảnh báo khi phạm vi khác 129 tháng của EDA v1.

```sh
python -m pytest -q tests/test_dc4.py
python scripts/verify_dc4.py dataset/parquet
```
