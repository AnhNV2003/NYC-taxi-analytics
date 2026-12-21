# TV1 · Kiểm chứng dữ liệu lịch sử NYC Yellow Taxi

Spark đã xử lý **552.536.398 dòng trong 92 tháng** từ tháng 01/2016 đến hết
tháng 08/2023. Cả 92 tháng đều khớp số dòng. Hai bộ kiểm tra chất lượng
ghi nhận 168 cảnh báo trên 83 tháng và không có lỗi chặn ghi Gold.

Lần chạy trên Ubuntu dùng mã nguồn `12afcce`, [rulebook 1.2.1](../conf/cleaning_rules.yaml)
và mốc chốt 00 giờ ngày 01/09/2023 tại New York (04 giờ UTC). Silver, Gold
và dữ liệu tham chiếu được ghi vào vùng riêng trên Silo. Lần chạy giữ nguyên
đường dẫn mặc định của DAG và các alias đang phục vụ.

## Đối soát Bronze và Silver

| Phân loại | Số dòng |
|---|---:|
| Bronze đầu vào | 552.536.398 |
| Silver đã làm sạch | 552.533.737 |
| Cách ly | 2.642 |
| Chờ xử lý do mốc chốt | 19 |

Trong [bảng đối soát theo tháng](results/tv1_monthly_summary.csv), mỗi tháng
nguồn phải thỏa mãn `rows_bronze = rows_silver + rows_quarantine + rows_deferred`.
Cột `changed_counts` bằng 0 ở cả 92 tháng khi so với manifest của phiên bản
1.2.0. Phép so sánh này chỉ xét số dòng từng nhóm. Giá trị và cờ chất lượng
của từng chuyến vẫn có thể thay đổi. Cột `seconds` ghi thời gian B1 xử lý
từng tháng, chưa bao gồm kiểm tra chất lượng và tạo Gold.

## Cảnh báo chất lượng

| Bộ kiểm tra | Số phép kiểm tra | Cảnh báo | Lỗi chặn |
|---|---:|---:|---:|
| [TV1](../conf/dq_expectations.yaml) | 3.036 | 167 | 0 |
| [DC6 của nhóm](../conf/dq_gates.yaml) | 2.107 | 1 | 0 |

[Danh sách cảnh báo](results/tv1_quality_warnings.csv) sắp xếp theo tháng.
Mỗi dòng ghi một chỉ số, giá trị đo được (`value`) và ngưỡng cảnh báo
(`limit`). Một tháng có thể xuất hiện nhiều lần.

| Chỉ số | Ngưỡng cảnh báo | Số tháng |
|---|---:|---:|
| PSI tổng tiền | 0,2 | 83 |
| PSI giá cước | 0,2 | 76 |
| Tỷ lệ dòng gắn cờ trùng | 0,5% | 8 |
| PSI thời lượng chuyến đi | 0,1 | 1 |

PSI đo mức thay đổi phân phối. TV1 dùng phân phối tham chiếu từ tháng
06–08/2023 cho tổng tiền và giá cước. Khi xem các tháng có cảnh báo, cần
đối chiếu biểu giá và cơ cấu chuyến đi trước khi kết luận dữ liệu sai.
Cảnh báo duy nhất của DC6 thuộc tháng 04/2020, khi PSI thời lượng chuyến
đi đạt 0,175823, dưới ngưỡng lỗi 0,25.

## Kiểm chứng Gold và K0

Spark đã đọc lại cả 9 bảng và đối chiếu số dòng với manifest Gold.

| Bảng Gold | Số dòng |
|---|---:|
| `zone_hourly_demand` | 12.305.804 |
| `od_daily` | 24.422.138 |
| `daily_kpi` | 2.800 |
| `monthly_trend` | 92 |
| `dq_monthly` | 1.024 |
| `zone_hour_baseline` | 44.184 |
| `zone_profile_168h` | 44.184 |
| `zone_net_flow` | 12.624 |
| `earnings_zone_hour` | 9.108 |

B5 đã nạp 263 vùng taxi, 96 bản ghi ngày lễ và 67.192 mốc thời tiết theo giờ.
Hai bảng `daily_kpi` và `zone_hourly_demand` đều có giá trị nhiệt độ.
Lần kiểm chứng này chưa đo tỷ lệ thiếu của từng trường sau khi ghép.

Qua API, bản K0 thử nghiệm có 13 panel và 1.024 tài liệu chất lượng cho
92 tháng lịch sử. Nguồn EDA của K0 bao gồm cả giai đoạn giả lập nên có
129 tháng và 16 giai đoạn schema. Chưa kiểm tra giao diện bằng trình duyệt
hoặc chuyển các bảng Gold mới sang dịch vụ dùng chung.
