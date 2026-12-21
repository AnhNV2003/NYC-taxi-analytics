# TV1-12 · Cổng chất lượng dữ liệu

Trong [DAG lambda_recompute](../airflow/dags/o2.py), task `dc6_dq_gates`
chạy sau B1. Khi có lỗi, task ném ngoại lệ. Nếu các lần thử lại vẫn thất bại,
Airflow không chạy B3 và bước đổi alias O3. DC6 không sửa alias hoặc xoá
Silver. Các view đã công bố tiếp tục dùng index cũ.

## Cách đọc kết quả

- Elasticsearch lưu một document trong `dq-checks` với ID `tv1-<run_id>`. Xem
  `status`, số lỗi `errors`, số cảnh báo `warnings` và danh sách `issues`.
  Khi không đọc được dữ liệu, xem `message`.
- Parquet ở `gold/tv1_dq_report/run_key=<SHA-256 của run_id>/` lưu từng phép
  kiểm tra gồm `run_id`, `batch_cutoff`, `period`, `metric`, `value`, `limit`,
  `status`. Chạy lại cùng mã chỉ thay báo cáo của lần đó.
- `success` cho phép chạy tiếp. `warn` ghi cảnh báo và cho phép chạy tiếp.
  `error` chặn công bố. Khi đọc được đầu vào, báo cáo được ghi trước khi
  trả lỗi. Nếu chính Spark hoặc kho lưu trữ gặp sự cố, xem thêm log Airflow.

## Phép kiểm tra

| Nhóm | Điều kiện đạt | Mức khi vi phạm |
|---|---|---|
| Lịch sử | Footer từng tháng khớp manifest, Bronze bằng Silver cộng quarantine và số dòng chờ cutoff | error |
| Crawl | Số dòng của lần chạy khớp số bản mới nhất, Silver và quarantine B1 báo trong `batch-runs` | error |
| C5 | Không thiếu chuyến đến hạn hoặc sai phiên bản, trạng thái cuối | error |
| Trường bắt buộc | Không có null trên các cột Silver khai báo trong YAML | error |
| Cờ | Số dòng có cờ chia tổng dòng Silver tháng đó không vượt mức tối đa | warn |
| PSI | Nhỏ hơn 0,2 cho từng biến và từng tháng | warn |

[Cấu hình DC6](../conf/dq_expectations.yaml) bao phủ cả cờ từ DC2 và DC3.
Khi thêm cờ vào rulebook phải bổ sung ngưỡng tương ứng. Giới hạn 30% cho
`missing_meter_data` theo REQUIREMENTS. Các giới hạn khác là lựa chọn ban đầu,
cần hiệu chỉnh trên dữ liệu đầy đủ. Có thể nâng riêng `flag_rate` hoặc `psi`
lên `error` trong `levels`.

Phân phối gốc lấy từ 9.038.551 dòng Bronze tháng 06–08/2023. Dùng các mốc
chia khoảng của E6 cho quãng đường, giá cước và tổng tiền. Trên Silver,
bỏ qua null khi chia khoảng, báo lỗi nếu cả tháng thiếu toàn bộ giá trị
của một biến. Với mỗi khoảng có dữ liệu ở ít nhất một phía, cộng 0,5
vào hai số đếm rồi chuẩn hoá thành tỷ lệ p và q. PSI là tổng
`(q - p) × ln(q / p)`. Thay đổi biểu giá và thành phần mẫu có thể làm PSI tăng.

## Kiểm chứng cục bộ

Trong môi trường PySpark của dự án, chạy
`python -m pytest -q tests/test_dq_gates.py`. Test tạo file tạm, xoá một dòng
Silver, thay mã chuyến bằng null và thử file Bronze không đọc được. Client
Elasticsearch được mô phỏng để không thay đổi dịch vụ của nhóm.

Chạy B1 và DC6 trên 14 file mẫu lịch sử, mỗi file 1.000 dòng, thu được
462 kết quả, 0 lỗi và 42 cảnh báo. Trong đó 26 cảnh báo PSI giá cước và
tổng tiền, 13 cảnh báo lệch tháng, một cảnh báo cho mỗi chỉ số PSI quãng
đường, `bad_distance` và `dst_overlap`. Đây là kết quả kiểm tra trên mẫu,
chưa dùng để kết luận chất lượng của toàn bộ từng tháng.
