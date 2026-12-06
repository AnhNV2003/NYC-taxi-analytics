# Contract các nguồn giả lập (G1–G4)

Spec cho người viết crawler (C1–C4) và adapter (S1). Payload mẫu sinh từ chính simulator:
`tests/fixtures/sources/` (tạo lại bằng `scripts/make_source_fixtures.py`).

Quy ước chung:

- Mỗi chuyến có `trip_id` (= `trip_uid`, ổn định, truy ngược về file gốc) và `version` (1, 2, 3…).
  Bản ghi version cao hơn thay thế bản cũ; `status = voided` nghĩa là chuyến bị huỷ.
- Giờ là **giờ ảo** (`GET /clock`). Nguồn chỉ trả bản ghi đã công bố (`available_at ≤ giờ ảo`) và
  còn trong hạn lưu.
- Lỗi giao thức có thể gặp ở mọi endpoint: `429` kèm `Retry-After` (giây), `500/502/503`.
- ~1% bản ghi bị lặp, ~2% công bố trễ vài giờ, ~0.1% bị hỏng (xem từng nguồn).

## G1 Curb REST API (VendorID 2)

`GET /curb/{v2|v3}/trips` · header `X-API-Key` (thiếu/sai → `401`)

| Tham số | Ý nghĩa |
|---|---|
| `cursor` | cursor mờ từ `next_cursor` của trang trước; không có = bản ghi cũ nhất còn hạn |
| `limit` | 1–500, mặc định 200 |
| `from`, `to` | lọc theo thời điểm công bố (ISO, giờ New York), dùng cho backfill (C6) |
| `updated_since` | chỉ trả bản sửa/huỷ (`version > 1`) có `updated_at ≥` mốc (C7) |

Phản hồi: `{api_version, request_id, server_host, latency_ms, data[], next_cursor, has_more, _links}`.
Hạn lưu **72 giờ ảo**.

| Trường | v2 | v3 (từ 2025-01-05 ảo; v2 trả `410`) |
|---|---|---|
| giờ đón/trả | `pickup.time`, `dropoff.time` (ISO có offset `-04:00/-05:00`) | `pickup.at`, `dropoff.at` |
| zone | `pickup.location.zone_id` | như v2 |
| tiền | `fare.{base_cents, extra_cents, mta_tax_cents, tip_cents, tolls_cents, improvement_cents, congestion_cents, airport_cents, total_cents}` (cent) | `charges.{fare_cents, …, cbd_fee_cents}` |
| quãng đường | `distance.value` (dặm; có thể là chuỗi, `"N/A"`) | như v2 |
| số khách | `passengers` (số, chuỗi, `"N/A"` hoặc null) | như v2 |
| `store_and_forward` | `"Y"/"N"`, `true/false` hoặc `1/0` | như v2 |
| `payment.type_code` | mã TLC 0–6 | như v2 |

Trường rác: `fare_amt_legacy`, `reserved_1`, `reserved_2`, `_links`, `experiment_flags`, `promotions[]`.
Bản ghi hỏng: `pickup` thiếu giờ, `zone_id = "??"` → adapter đưa vào DLQ.

## G2 CMT file drop (VendorID 1)

- `GET /cmt/files` → `[{name, revision, modified}]`; mỗi 15 phút ảo một file
  `cmt_trips_YYYYMMDD_HHMM.csv.gz` (giờ kết thúc cửa sổ). File đang ghi có đuôi `.tmp`: **bỏ qua**.
- ~2% file được **nộp lại** sau 1 giờ ảo: cùng tên, `revision = 2`, header `X-Revision: 2`; nội dung
  lặp lại file cũ (khử trùng theo `TripID` + `Rev`).
- `GET /cmt/files/{name}` → CSV gzip. Hạn lưu **7 ngày ảo** (quá hạn → `404`).
- Cột: `TripID, Rev, Status (COMPLETED/VOIDED), UpdatedAt, PickupTime, DropoffTime, PU_Zone, DO_Zone,
  Pax, Dist_km, RateCode, StoreFwd, PayType, Fare, Extra, MTA, Tip, Tolls, ImpSurch, Congestion,
  AirportFee, CBDFee, Total, internal_code, reserved_1` + một cột trống cuối.
- Ngày giờ dạng `MM/DD/YYYY hh:mm:ss AM` (giờ New York); quãng đường **km**; tiền dollar.
- ~5% file có BOM, ~5% mã hoá **latin-1**; dòng hỏng chỉ có 9 cột.

## G3 Myle / Helix push (VendorID 6, 7)

`GET /push/stream` (Server-Sent Events). Gửi header `Last-Event-ID` để nối tiếp; chỉ replay được
**1 giờ ảo** (quá hạn: event `system_notice` "replay window exceeded" rồi phát từ mốc còn giữ).
Server chủ động ngắt kết nối sau vài trăm đến vài nghìn event.

| event | data |
|---|---|
| `trip` (Myle) | XML `<trip id version status updated><pickup at zone/><dropoff at zone/><riders/><miles/><rate/><payment code/><fare/>…<total/><trace/></trip>` |
| `trip` (Helix) | JSON một dòng: `tripId, rev, state, updatedMs, pickupMs, dropoffMs` (epoch ms), `puZone, doZone, pax, miles, rateCode, payCode, amounts{fare, extra, mta, tip, tolls, improvement, congestion, airport, cbd, total}` |
| `heartbeat`, `driver_status`, `system_notice` | không phải chuyến đi: bỏ qua |

Bản ghi hỏng: XML/JSON bị cắt cụt.

## G4 TLC public portal (tổng hợp mọi nguồn)

`GET /portal/?page=N&hour=YYYY-MM-DDTHH:00` → HTML. Mặc định là giờ đón **vừa kết thúc**; xem lại được
72 giờ ảo. Bảng zone × giờ (50 zone/trang, phân trang `a.page`): số chuyến (`1.2k`), doanh thu và giá
trung bình (`$1,234.50`) của các chuyến không bị huỷ. Kèm menu, quảng cáo, `<script>`, bảng "Recent
trips".

| Layout | Từ | Cấu trúc |
|---|---|---|
| 1 | đầu | `table.summary` → cột Zone, Trips, Revenue, Avg fare, Avg tip |
| 2 | 2025-01-05 ảo | `div.stats-grid > div.stat-row[data-location]` → `span.rev, span.cnt, span.fare, span.tip` |

## Ground truth (cho C5)

`dataset/sim_store/truth/<YYYY-MM>.parquet`: mỗi `trip_uid` một dòng với `source`, `final_version`,
`final_status`, `first_available_at`, `any_corrupt` và các trường chính. `portal/<YYYY-MM>.parquet`
là đáp án của G4. `manifest.json` ghi tổng số chuyến theo tháng và nguồn.
