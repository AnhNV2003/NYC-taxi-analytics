# TV1-10 · Lưu Silver và cách ly dòng lỗi

## Quy ước ghi

- Bronze chỉ ghi thêm. B1 đọc đúng một file TLC cho mỗi tháng lịch sử.
  Nếu phát hiện hai file cùng tháng, job dừng trước khi ghi. Khi chạy tăng dần,
  manifest phải khớp đường dẫn nguồn, phiên bản quy tắc và số dòng thực tế.
- `silver/trips_clean/year=YYYY/month=M/` và `silver/trips_quarantine/year=YYYY/month=M/`
  dùng số tháng nguyên. Với lịch sử, lấy tháng của file để chuyến lệch tháng
  không ghi đè partition bên cạnh. Với crawl, đầu vào phải có đủ các phiên bản
  của những tháng cần tính lại, sau đó B1 giữ bản mới nhất theo `trip_uid`.
- Cả hai đầu ra dùng Parquet ZSTD và sắp xếp trong từng file theo
  `pickup_datetime`. Mục tiêu 128–256 MB phụ thuộc tỷ lệ nén thực tế.
  Tháng nhỏ chỉ ghi một file cho mỗi đầu ra có dữ liệu.
- Giữ `source_file`, `source_row`, `trip_uid`, `dq_rule_version`, `batch_run_id`.
  Quarantine có thêm `reject_reason`. Dòng bị gắn cờ nhưng chưa bị cách ly
  vẫn ở Silver và được lọc bằng `is_valid_*` khi phân tích.

## Chạy lại và đối soát

1. Trước khi ghi, đối chiếu số dòng đầu vào từng tháng với tổng số dòng
   hợp lệ về cấu trúc và số dòng cách ly. Với crawl dùng số phiên bản mới nhất.
2. Writer bật dynamic partition overwrite. Nếu một đầu ra về 0 dòng,
   B1 dọn dữ liệu cũ của đúng tháng đó ở đầu ra tương ứng.
3. Đọc footer Parquet và so riêng từng số đếm với dự kiến. Chỉ cập nhật
   manifest lịch sử sau khi cả hai đầu ra khớp. Hai thao tác ghi không phải
   giao dịch nguyên tử. Nếu job bị gián đoạn giữa hai lần ghi, chạy lại
   tháng đó với `--force` sau khi xử lý nguyên nhân.

Kiểm thử trong môi trường Spark của dự án với `src` trên `PYTHONPATH`.

```sh
python -m pytest -q tests/test_dc5.py tests/test_b1_silver.py
```

Các test ghi vào thư mục tạm, kiểm tra codec, thứ tự, lineage, dữ liệu khi
ghi lặp, thay đổi đầu ra rỗng và khả năng giữ nguyên tháng khác.

## Kết quả chạy hai lượt với rulebook 1.2.0

Spark đọc Parquet gốc ở chế độ chỉ đọc, ghi hai lượt vào cùng thư mục tạm
trong Docker. Mỗi bộ dữ liệu được kiểm tra riêng, không ghi vào Silo.

| Đầu vào | Dòng nguồn | Silver mỗi lượt | Quarantine mỗi lượt |
|---|---:|---:|---:|
| 16 mẫu schema | 16.000 | 16.000 | 0 |
| Tháng 08/2023 đầy đủ | 2.824.209 | 2.824.202 | 7 |

Hai lượt khớp số dòng và tổng checksum xxHash64 theo file nguồn ở mỗi đầu ra.
Phép so sánh bỏ qua `ingested_at` và `batch_run_id` vì thay đổi theo lượt.
Kiểm tra trực tiếp Parquet xác nhận ZSTD và giờ đón tăng dần. Một file
Silver chứa toàn bộ tháng 08/2023 chỉ đạt 68,1 MB sau nén, dưới mục tiêu
128–256 MB. Không ghép tháng để tăng kích thước file.
