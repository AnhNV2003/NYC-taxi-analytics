# Data insights: EDA v1

Khảo sát nhanh **toàn bộ 689,093,408 dòng** yellow taxi 2016-01 → 2026-09 (129 file), để làm căn cứ cho
quy tắc làm sạch (nhóm DC), batch view, dashboard và ML trong `docs/REQUIREMENTS.md`.

- Công cụ: DuckDB, quét trực tiếp các file parquet. Đây là bản khảo sát nhanh; nhóm E (`REQUIREMENTS.md`
  mục 4.0.1) sẽ làm lại bằng PySpark để tái lập được và đào sâu thêm.
- "Hợp lệ" trong tài liệu này dùng bộ lọc tạm: quãng đường 0–100 dặm, fare $0–1,000, total > 0, thời lượng
  1–240 phút, zone đón khác 264/265, pickup nằm trong tháng của file. Còn lại **664,594,187 dòng (96.4%)**.
- Mỗi mục ghi theo mẫu: **quan sát → số liệu → hệ quả**.

---

## Đối soát dữ liệu batch

Khi nạp Bronze, file mới được kiểm tra kích thước và SHA-256. File đã có chỉ
được kiểm tra kích thước, trừ khi chạy `python -m taxi.jobs.upload_bronze --verify-all`.
B1 từ chối hai file cùng tháng và đối soát từng phân vùng sau khi ghi.
DC6 so sánh manifest với số dòng trong footer Parquet trước khi dùng lại
profile Silver. PSI dùng ba tháng trước cùng nguồn theo [cấu hình DC6](../conf/dq_gates.yaml).
C5 chặn công bố khi thiếu chuyến và cảnh báo nếu đã nhận sai phiên bản cuối.

Bảng `dq_monthly` tính tỷ lệ theo tháng nguồn và nhà cung cấp, kể cả các
dòng cách ly trong mẫu số. Một chuyến có thể mang nhiều cờ. B3 vẫn chạy
khi không có dòng cách ly hoặc báo cáo kiểm tra riêng. Đọc số dòng của
mỗi cờ qua alias `batch-dq_monthly` theo khóa `month × source × flag`.
Khi đối chiếu với K0, chọn đúng khoảng tháng và nguồn. Tổng số lượt gắn
cờ có thể lớn hơn số chuyến.

B1 ghi đè theo tháng, sắp xếp theo giờ đón trong từng file Parquet và
dùng nén ZSTD. Nếu một đầu ra trở thành rỗng, B1 dọn dữ liệu cũ của
riêng phân vùng đó. Dùng `pytest tests/test_dc5.py tests/test_b2_report.py`
để kiểm tra ghi lặp và cách tính báo cáo.

## 1. Profiling cột (E1)

**Null có lý do** (tỷ lệ null theo năm):

| Năm | `passenger_count` | `RatecodeID` | `congestion_surcharge` | `airport_fee` | `cbd_congestion_fee` |
|---|---|---|---|---|---|
| 2016–2017 | 0% | 0% | 100% | 100% | 100% |
| 2018 | 0.06% | 0.06% | 100% | 100% | 100% |
| 2019 | 0.53% | 0.53% | 6.27% | 100% | 100% |
| 2020 | 3.29% | 3.29% | 3.29% | 100% | 100% |
| 2021 | 4.78% | 4.78% | 4.78% | 18.25% | 100% |
| 2022 | 3.45% | 3.45% | 3.45% | 3.45% | 100% |
| 2023 | 3.42% | 3.42% | 3.42% | 3.42% | 100% |
| 2024 | 9.94% | 9.94% | 9.94% | 9.94% | 100% |
| 2025 | 23.83% | 23.83% | 23.83% | 23.83% | 0% |
| 2026 | 26.53% | 26.53% | 26.53% | 26.53% | 0% |

- Null 100% ở cột phí = phí **chưa có hiệu lực**: congestion từ 2019-02, airport fee từ 2021, CBD từ 2025-01.
- Phần null còn lại trùng đúng với nhóm `payment_type = 0` (30,079,375 dòng). Nhóm này null đồng thời
  `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, và tăng mạnh từ 2024.
- **Hệ quả** (DC2): phí chưa hiệu lực thì điền 0; nhóm `payment_type = 0` giữ null, không impute, gắn cờ
  `missing_meter_data`.

**Mã:**

| Cột | Giá trị (số dòng) |
|---|---|
| `RatecodeID` | 1: 632,953,142 · null: 30,079,375 · 2 (JFK): 17,637,758 · 5: 3,562,045 · **99**: 2,520,451 · 3: 1,607,037 · 4: 728,980 · 6: 4,620 |
| `store_and_fwd_flag` | N: 654,885,560 · null: 30,079,375 · Y: 4,128,473 |
| `VendorID` (2023 →) | 2 (Curb): ~78% · 1 (CMT): ~21% · 7 (Helix): 0.95M dòng từ 2025 · 6 (Myle): rất ít · 3/4/5 chỉ có ở các năm trước |

- **Hệ quả**: `RatecodeID = 99` → `unknown`; VendorID 3/4/5 → `UNDOCUMENTED_<n>`.

## 2. Phân phối & outlier (E2)

Percentile trên **toàn bộ** dòng (chưa lọc):

| Biến | min | p0.1 | p1 | p25 | p50 | p75 | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|---|---|
| Quãng đường (dặm) | −37,264.5 | 0 | 0 | 1.0 | 1.7 | 3.2 | 19.3 | 27.9 | 19,072,628.8 |
| fare ($) | −133,391,414 | −23.0 | 2.5 | 7.0 | 10.5 | 17.0 | 70.0 | 112.0 | 998,310 |
| tip ($) | −493.2 | 0 | 0 | 0 | 1.7 | 3.0 | 14.9 | 24.2 | 133,391,363.5 |
| tolls ($) | −148.2 | 0 | 0 | 0 | 0 | 0 | 6.9 | 17.5 | 5,743.5 |
| total ($) | −2,567.8 | −27.3 | 4.3 | 10.3 | 14.8 | 22.6 | 90.7 | 140.8 | 1,084,772 |
| Thời lượng (phút) | −48.5 triệu | 0 | 0.7 | 7.0 | 11.7 | 19.1 | 64.4 | 1,410.9 | 10.3 triệu |
| Số khách | 0 | 0 | 1 | 1 | 1 | 2 | 6 | 6 | 192 |

- Đuôi phân phối cực dài, và có những lỗi nhập liệu rõ ràng. Ví dụ: một chuyến có fare −133,391,414 và tip
  +133,391,363.
- Tốc độ > 80 mph: 0.08% số dòng. Tip > fare (thanh toán thẻ): 0.10%.
- **Hệ quả** (DC4): ngưỡng đề xuất là quãng đường 0–100 dặm, thời lượng 1 phút – 4 giờ, tốc độ ≤ 80 mph,
  fare ≤ $1,000, tip ≤ fare và ≤ $500, số khách 1–6.

## 3. Hai biến & mô hình giá (E3)

- **Giá gần như tất định**: với `RatecodeID = 1` năm 2024 (33.7M chuyến), hồi quy cho ra
  `fare ≈ 2.41 + 2.60 × dặm + 0.50 × phút`.
  - Chỉ riêng quãng đường đã giải thích 90.6% biến thiên (R² = 0.906); tương quan giữa fare và thời lượng
    là 0.896.
  - Độ lệch chuẩn phần dư chỉ **$1.33**.
- Tỷ lệ chuyến có giá cao hơn kỳ vọng quá 3σ: 0.35% (hãng 1), 0.64% (hãng 2).
- **Hệ quả**:
  - Cờ `fare_residual_outlier` (DC4).
  - A3 phát hiện gian lận bằng phần dư so với giá kỳ vọng.
  - Phải ước lượng mô hình giá riêng cho từng giai đoạn cước, vì cước tăng từ 12/2022.

## 4. Thời gian (E4)

**Xu hướng theo năm** (chuyến hợp lệ):

| Năm | Chuyến (triệu) | Doanh thu ($ tỷ) | Fare TB | Total TB | Dặm TB | Phút TB | mph | Thẻ % | Tip % (thẻ) |
|---|---|---|---|---|---|---|---|---|---|
| 2016 | 127.9 | 2.08 | 13.01 | 16.25 | 3.00 | 14.4 | 11.7 | 66.0 | 20.2 |
| 2017 | 110.5 | 1.79 | 12.92 | 16.21 | 2.95 | 14.5 | 11.3 | 67.5 | 20.4 |
| 2018 | 100.0 | 1.63 | 12.96 | 16.31 | 2.96 | 14.5 | 11.3 | 69.8 | 20.1 |
| 2019 | 82.4 | 1.57 | 13.24 | 19.05 | 3.05 | 14.7 | 11.3 | 72.1 | 22.8 |
| 2020 | 23.9 | 0.43 | 12.42 | 18.20 | 2.92 | 13.0 | 12.2 | 71.5 | 23.8 |
| 2021 | 29.9 | 0.58 | 13.30 | 19.55 | 3.21 | 14.1 | 12.4 | 73.7 | 23.9 |
| 2022 | 38.2 | 0.82 | 14.62 | 21.51 | 3.53 | 15.8 | 12.0 | 76.9 | 23.5 |
| 2023 | 36.7 | 1.06 | 19.72 | 28.87 | 3.53 | 16.5 | 11.4 | 79.7 | 22.4 |
| 2024 | 39.4 | 1.13 | 19.75 | 28.58 | 3.43 | 17.0 | 10.9 | 76.1 | 22.1 |
| 2025 | 43.9 | 1.26 | 19.96 | 28.78 | 3.50 | 17.3 | 11.0 | 68.7 | 22.0 |
| 2026 (9 tháng) | 31.8 | 0.96 | 21.42 | 30.39 | 3.54 | 17.9 | 10.9 | 65.0 | 21.7 |

- Số chuyến giảm đều từ 2016. COVID làm giảm 71% (2020). Năm 2025 mới hồi về khoảng 53% mức 2019.
- Giá mỗi chuyến tăng mạnh nhất sau đợt tăng cước 12/2022.
- Tỷ lệ thanh toán thẻ "giảm" từ 2024 là **giả tạo**: do nhóm `payment_type = 0` tăng lên.

**Theo giờ và thứ** (2024–2025):
- Ngày thường: đỉnh lúc 18h (7.2% số chuyến cả ngày); tốc độ thấp nhất 8.7 mph lúc 15–17h, cao nhất
  20 mph lúc 4h sáng.
- Cuối tuần: cao điểm đêm, 0h chiếm 5.7% và 1h chiếm 4.5% số chuyến cả ngày (ngày thường chỉ 2.0% và 1.0%).
- Thứ Năm đông nhất (123.7 nghìn chuyến/ngày), thứ Hai ít nhất (97.8 nghìn).

**Theo tháng** (2022–2025, chuyến/ngày): tháng 1 khoảng 92 nghìn, tháng 5 khoảng 117 nghìn, tháng 7–8 khoảng
95–99 nghìn, tháng 10 khoảng 116 nghìn.

**Ngày bất thường** (z-score so với cùng thứ trong 8 tuần trước, 2024–2025):

| Ngày | Chuyến | z | Ghi chú |
|---|---|---|---|
| 2025-07-02 | 100,780 | −13.0 | **Chưa giải thích được**; buổi tối chỉ còn khoảng 55% so với tuần trước |
| 2024-07-04, 2025-07-04 | 58,937 / 78,122 | −8.2 / −4.8 | Quốc khánh |
| 2025-11-27 → 29 | 76–94 nghìn | −6.6 → −8.2 | Lễ Tạ ơn |
| 2024-12-25 | 51,846 | −6.2 | Giáng sinh (ngày thấp nhất 2024–25) |
| 2024-11-05 | 94,023 | −5.4 | Bầu cử tổng thống |
| 2024-02-13, 2024-01-07 | 66.7 nghìn / 64.6 nghìn | | Thấp bất thường; nghi do bão tuyết, cần đối chiếu thời tiết |
| 2024-09-06 → 08 | | +4.6 → +5.0 | Cao bất thường (cần đối chiếu sự kiện) |

**Khả năng dự báo** (zone × giờ, 60 zone lớn nhất, 2024-02 → 2024-12, trung bình 73.7 chuyến/giờ/zone):

| Baseline | WAPE |
|---|---|
| Cùng giờ hôm qua | 28.5% |
| Cùng giờ tuần trước | 22.6% |
| Trung bình cùng khung giờ 4 tuần trước | **19.3%** |
| Toàn thành phố, cùng giờ tuần trước | 13.5% |

**Hệ quả**:
- A2 phải thắng mốc 19.3%.
- Bắt buộc có thời tiết, ngày lễ và sự kiện (X1); ngày 2025-07-02 là ví dụ không có thì không giải thích được.
- Dữ liệu có các điểm gãy cấu trúc: phụ phí 2019-02, COVID 2020-03, tăng cước 2022-12, phí CBD 2025-01.

**Tác động chính sách:**
- Phí CBD (từ 2025-01-05), ngày thường 7–19h, nửa đầu năm, chuyến trong nội vùng CBD (19 zone):
  - Tốc độ **không đổi**: 7.10 mph cả năm 2024 lẫn 2025.
  - Số chuyến tăng từ 2.39 triệu lên 2.53 triệu.
  - Chuyến đi vào CBD từ bên ngoài tăng 10% (3.58 triệu lên 3.95 triệu).
- Phụ phí congestion 2019-02 (tháng 3–12, so với cùng kỳ): chuyến nội Manhattan giảm 18.5%, nhóm còn lại
  giảm 16.2%. Xu hướng giảm chung lấn át tác động riêng của phụ phí, nên cần phương pháp
  difference-in-differences để tách.

## 5. Không gian (E5)

- **Tập trung**: 20 zone chiếm 60.8% số chuyến đón, 50 zone chiếm 93.2%; 31 zone có dưới 1,000 chuyến
  trong 2 năm (2024–2025).
- **Theo khu vực** (tỷ trọng chuyến đón):

| Năm | Manhattan | Sân bay (JFK + LGA) | Ngoại ô (không tính sân bay) |
|---|---|---|---|
| 2016 | 92.4% | 4.8% | 2.9% |
| 2019 | 91.8% | 5.8% | 2.5% |
| 2022 | 90.7% | 7.6% | 1.7% |
| 2024 | 89.2% | 7.9% | 3.0% |
| 2025 | 86.5% | 7.0% | **6.5%** |

- **Sân bay** chiếm 7.4% số chuyến nhưng **19.9% doanh thu** (trung bình $77 mỗi chuyến, 39 phút).
- **Top zone đón** (2024–25): Upper East Side South (3.86M), Midtown Center (3.80M), JFK (3.70M),
  Upper East Side North (3.43M).
- **Top cặp OD**: các chuyến ngắn trong Upper East Side (UES South ↔ North, 0.5M chuyến mỗi chiều).
- **Dòng xe ròng** (dropoff − pickup, trung bình mỗi ngày thường):

| Zone | 7–10h | 17–20h |
|---|---|---|
| Midtown Center | +649 | −724 |
| Midtown East | +226 | −477 |
| Penn Station | −409 | −140 |
| UES North / Yorkville East | −310 / −311 | +116 / +131 |
| JFK Airport | −271 | −787 |

  Buổi sáng xe dồn về khu văn phòng, buổi tối khu văn phòng thiếu xe. JFK luôn có nhiều chuyến đón hơn trả.
- **Thu nhập** (fare + tip mỗi phút có khách):
  - Theo giờ: đêm 23–4h $1.5–1.8/phút, ban ngày khoảng $1.2/phút.
  - Theo zone: LaGuardia $1.71, JFK $1.67; thấp nhất là Harlem $1.16–1.21.
  - Con số này chưa tính thời gian chờ khách hay xếp hàng ở sân bay.
- **Hệ quả**:
  - Proxy "cung sắp có" của một zone = số chuyến trả khách gần đây tại zone đó (dùng cho A4).
  - Cần các view `zone_net_flow`, `earnings_zone_hour`.
  - Phân cụm zone theo nhịp hoạt động (A6).

## 6. Chất lượng dữ liệu, hãng, thanh toán (E6)

| Vấn đề | Số liệu | Hệ quả |
|---|---|---|
| Helix (VendorID 7) | Dropoff = pickup ở **100%** của 951,144 dòng | Không dùng cho thời lượng và tốc độ (`no_dropoff_time`) |
| `payment_type = 0` | 9.9% (2024) → 23.8% (2025) → 26.5% (2026); số khách null 100%; hãng 2 có 20.5% fare ≤ 0 | Không impute; loại khỏi thống kê thanh toán, tip, số khách |
| Fare âm | 4,967,499 dòng, chủ yếu hãng 2 (`payment_type` 0/4/3/2); 2,497,015 dòng khớp với một dòng dương | Ghép cặp → `voided`; phần còn lại là `negative_amount` |
| Dòng trùng chính xác | 124,491 | Cờ `duplicate` |
| Pickup ngoài tháng của file | 19,520 dòng (từ 2001-01-01 đến 2098-09-11) | Lệch nhẹ → `out_of_period`; ngoài khoảng dữ liệu → quarantine |
| Tip tiền mặt | 99.99% bằng 0 | Phân tích tip chỉ dùng chuyến thanh toán thẻ |
| Tip thẻ theo loại chuyến (2024–25) | Nội Manhattan 24.1% (4.5% không tip); từ sân bay 20.4%; đón ngoài Manhattan **9.7% (60.7% không tip)** | Hiện tượng cần giải thích khi phân tích tip |

**Lệch 80/20**: chưa đo (cần PSI/KS ở E6). Có thể đoán trước vài điểm lệch: giá sau 12/2022, tỷ lệ
`payment_type = 0`, tỷ trọng ngoại ô 2025. Phải kiểm tra trước khi chốt cách chia tập ML (DC7).

## 7. Tổng hợp EDA v2 (E7)

Chạy lại bằng PySpark trên đủ 689,093,408 dòng 2016-01 → 2026-09, mỗi file qua đúng bước làm sạch của
B1 (`make eda` = `taxi.eda.scan` + `taxi.eda.summarize --publish`). Kết quả lưu ở `gold/eda/<view>` và
alias ES `eda`. Mỗi dòng: **phát hiện → số liệu → dùng ở đâu**.

### 7.1 Ngưỡng làm sạch (E2 → DC)

| Đo | p99 | p99.9 | Quy tắc | Tỉ lệ bị cờ | Nếu dùng IQR |
|---|---|---|---|---|---|
| trip_distance (dặm) | 19.3 | 27.8 | `bad_distance`: 0–100 | 1.21% | 11.6% |
| trip_duration_min | 64.4 | 1,413 | `bad_duration`: 1–240 | 1.17% | 5.5% |
| avg_speed_mph | 34.9 | 54.3 | `implausible_speed`: > 80 | 0.08% | 5.8% |
| fare_amount ($) | 70 | 111.6 | `bad_amount`: 0–1,000 | 0.76% | 8.8% |
| passenger_count | 6 | 6 | `bad_passenger_count`: 0 hoặc > 6 | 0.90% | 7.8% |

Ngưỡng nghiệp vụ chỉ gắn cờ khoảng 1% mỗi đo, còn IQR sẽ loại 5–12% dữ liệu (đuôi phải dài nhưng thật:
chuyến sân bay, chuyến dài). Đây là lý do `conf/cleaning_rules.yaml` dùng ngưỡng cố định thay vì IQR.

### 7.2 Mô hình giá (E3 → DC, A9)

- Ratecode 1 (giá thường): fare ≈ $2.40 + $2.61/dặm + $0.50/phút sau tăng cước 2022-12, R² = 0.989
  (trước đó $2.11 + $1.88/dặm + $0.36/phút, R² = 0.991). Chỉ dùng quãng đường thì R² còn 0.91.
- Ratecode 2 (JFK) là giá khoán: $52 → $70, không phụ thuộc quãng đường.
- Phần dư > 3σ chỉ 0.36% (vendor 1) và 0.64% (vendor 2) → cờ `fare_residual_outlier` dùng hệ số này.

### 7.3 Thời gian (E4 → ML A2, K2)

- Autocorrelation theo giờ: lag 1h = 0.93, lag 24h = 0.88, lag 168h = 0.92 (toàn thành phố); trung bình
  zone thấp hơn (0.84 / 0.75 / 0.82). Chu kỳ tuần mạnh hơn chu kỳ ngày → feature lag 168h và trung bình
  4 tuần cùng giờ.
- Baseline WAPE zone×giờ trên tập validation A2 (2023-06 → 2023-08, 263 zone): lag 24h 28.0%, lag 168h
  22.1%, trung bình 4 tuần cùng giờ **18.6%**. LightGBM A2 đạt 13.96% (h+1), tức giảm 25% so với baseline
  tốt nhất. Năm 2020 trung bình 4 tuần tệ nhất (36.7%) vì nhu cầu đổi quá nhanh.
- 274 ngày bất thường (|z| ≥ 3 so với cùng thứ của 8 tuần trước), đối chiếu với lễ và thời tiết X1:
  47 ngày lễ, 35 ngày mưa ≥ 20 mm hoặc có tuyết, 192 ngày chưa giải thích → feature ngày lễ, mưa/tuyết
  của B5 và chú thích sự kiện trên K4.

### 7.4 Gãy cấu trúc (E4 → A7, ML)

| Sự kiện | Ngày | Thay đổi đã trừ mùa (so với cùng kỳ năm trước) |
|---|---|---|
| Phụ phí tắc nghẽn | 2019-02-01 | total +18.1%, chuyến/ngày −4.3% |
| COVID | 2020-03-22 | chuyến/ngày −95.0%, tốc độ +51.9% |
| Tăng cước | 2022-12-19 | fare +33.4%, total +32.7% |
| Phí CBD | 2025-01-05 | chuyến/ngày +9.6%, tốc độ +4.7% |

Hệ quả: ML chỉ học từ sau 2022-12 (cùng chế độ giá), A7 đo tác động bằng DiD thay vì so trước/sau.

### 7.5 Không gian (E5 → K5, A4)

- Tập trung cao: Gini 0.82–0.86; 10 zone đông nhất chiếm 33–39% số chuyến; 50 zone đông nhất chiếm khoảng 90–97%.
  Từ 2025 nhu cầu dàn đều hơn (Gini 0.86 → 0.82).
- Manhattan chiếm khoảng 90% lượt đón nhưng chỉ 80% doanh thu; sân bay chiếm 5–8% lượt đón nhưng 15–20% doanh thu
  (khoảng $50/chuyến so với $14–17).
- Phân cụm 231 zone đủ chuyến theo profile 168 giờ ra 5 cụm (50/66/27/16/72 zone), dùng trên bản đồ K5.

### 7.6 Lệch giữa 80% lịch sử và 20% mô phỏng (E6 → DC7, O6)

PSI cao ở các cột tiền: `improvement_surcharge` 9.75, `cbd_congestion_fee` 5.91, `extra` 3.27,
`congestion_surcharge` 1.82, `total_amount` 1.22, `fare_amount` 0.66. Cột hành vi gần như không lệch:
`trip_distance` 0.05, `trip_duration_min` 0.07, `avg_speed_mph` 0.06. Hệ quả: model nhu cầu (dựa trên
số chuyến) chuyển được sang 20%, còn mọi model dùng tiền phải chia theo giai đoạn giá; O6 theo dõi WAPE
thay vì phân phối tiền.

### 7.7 Chất lượng theo năm (E6)

- `payment_type = 0` (thiếu dữ liệu đồng hồ) tăng từ 0.5% (2019) lên 24.6% (2025) và 26.6% (2026).
  Ngưỡng `missing_meter_data` trong DC6 vì thế là warn 30% / error 40%.
- Vendor 6 (Myle) luôn thiếu meter, zone đón 265, phút = 09. DC6 đặt ngưỡng riêng cho nguồn `mh`.

## Kiểm chứng pipeline trên host

- Profiling EDA bằng PySpark trên file tháng 8/2023 cho 2.824.209 dòng và 19 cột. Bảng null
  và các phân vị được ghi ở `gold/eda/column_profile`. Bảng phân phối dùng nhóm theo dấu
  và log₂ độ lớn để giữ cả phần đuôi của phân phối.
- Một lượt phát lại tách biệt ở 60× dùng chuyến có giờ đón từ 00:00 đến 04:00 ngày 01/09/2023.
  C5 đối soát đến 04:20 và ghi nhận 4.562 chuyến Curb, 1.267 CMT, 1 Myle/Helix và 316 ô
  zone–giờ của portal. Có 4 chuyến Curb vào DLQ như dự kiến. Mỗi nguồn có 0 bản ghi thiếu và
  0 bản ghi thừa theo C5. Bộ số liệu này là một cửa sổ đã kiểm chứng của simulator.
- Cùng lượt phát lại, độ trễ đo từ bản ghi mới nhất trong micro-batch tới Elasticsearch có P50
  2,6 giây và P95 5,1 giây. `stream-metrics.lag_s` dùng giờ thật.
- Vòng forecast trên mẫu có 789 dự báo mỗi giờ phát hành. Lần đánh giá giờ 11:00 ảo ngày
  02/09/2023 cho WAPE 17,38% ở h+1 và precision@10 bằng 0,9. Đây là một giờ đã chấm điểm.

- Các lần recompute trên stack kiểm thử dùng cùng tập lịch sử 3 tháng và lần lượt đặt cutoff
  00:00, 01:00, 02:00 ngày 01/09/2023. Airflow hoàn tất cả ba lần. Sau cutoff cuối, API và alias
  đối chiếu khớp 313 ô zone–giờ quanh mốc.
- Bản thử lỗi chỉnh số dòng kỳ vọng ở view cuối cùng. B4 dừng đúng ở bước kiểm đếm và giữ 10
  alias cùng document `lambda-state` trỏ về lần xuất bản trước.

## Kiểm chứng Spark Standalone

- Cụm thử gồm master và worker dự phòng trên `host`, cùng worker trên
  `server03`. Worker dự phòng cấp 2 CPU và 3 GiB RAM cho Spark. Worker phụ
  cấp 4 CPU và 6 GiB RAM cho Spark, với trần container 10 GiB.
- Ba job thử đều đang chạy khi đổi thành viên. Thêm worker vào cụm đã cấp
  executor mới cho cùng app. Rút có kiểm soát dùng tín hiệu decommission rồi
  dừng container sau khi worker hết công việc. Khi dừng đột ngột container
  thử trên máy phụ, job hoàn tất trên phần năng lực còn lại. Cả ba job trả
  đủ 72 partition và checksum 2556. Worker phụ sau đó tham gia lại.
- Một lần đọc Parquet tháng 08/2023 từ Bronze trên Silo cho **2.824.209 dòng**
  và **259 nhóm zone** ở cả hai cấu hình, cùng checksum. Phần truy vấn mất
  **4,91 giây** với worker dự phòng và **5,27 giây** với hai worker. Đây là một
  phép kiểm tra trên một file, chưa xác lập cải thiện hiệu năng trên toàn bộ dữ liệu.
- `make test-lambda` vẫn khớp **1.048 ô zone–giờ** tại cutoff sau khi dựng
  Spark Standalone. Các phép thử này dùng driver tách riêng khỏi streaming hiện có.

### Batch và Airflow trên hai máy

- Tháng 08/2023 có **2.824.209** dòng Bronze, **2.824.202** dòng Silver và
  **7** dòng quarantine. So từng dòng của **9** view Gold giữa local và
  Airflow chạy Spark Standalone. Dùng số thập phân khi tính giá vé trung bình
  để ổn định kết quả ở nửa cent khi Spark đổi thứ tự cộng.
- DAG thử nghiệm hoàn tất **7 bước**. Elasticsearch riêng nhận **443.387**
  document qua **9** alias batch. Alias hợp nhất áp cutoff
  `2023-09-01T00:00:00-04:00` cho cả batch và realtime.
- Một lượt B3 trên toàn bộ Silver lịch sử cho cùng số dòng trên từng view,
  tổng **36.841.949**. Local với 4 core mất **208 giây**. Spark Standalone
  với 2+4 core mất **366 giây** khi truy cập Silo qua tunnel. Lượt Standalone
  mất một executor vì heap 1 GiB, Spark thử lại task và hoàn tất. Giữ B3 ở
  local mặc định và chỉ chuyển khi cần dành CPU trên master cho luồng khác.

## E7 · Kết quả kiểm chứng từ tháng 06 đến 09/2023

[Notebook trình bày E1–E6](../notebooks/eda/E7.ipynb) dùng 11.885.273 dòng
trong bốn file TLC đầy đủ. Tháng 09 là dữ liệu gốc dùng làm đại diện cho
giai đoạn giả lập. Các thống kê này chưa đo độ bao phủ của crawler.

**Ba kết quả ảnh hưởng trực tiếp đến phân tích.** Tỷ lệ thiếu số khách tăng
từ 3,02% trong ba tháng đầu lên 4,93% trong tháng 09. Cả bốn tháng đều có
nhiều lượt đón nhất trong khoảng 18:00–18:59 giờ New York. Zone 132 đứng đầu
về lượt đón trong từng tháng, nhưng 10 zone lớn nhất cộng lại chỉ chiếm khoảng
39% lượt sau lọc. Mô hình dự báo cần được đánh giá cả ở những zone ít chuyến.

| Tháng nguồn | Dòng gốc | Pearson fare × dặm | Lượt đón sau lọc | Lượt lúc 18h | Zone 132 | Tỷ trọng 10 zone dẫn đầu |
|---|---:|---:|---:|---:|---:|---:|
| 06/2023 | 3.307.234 | 0,9504 | 3.208.005 | 226.542 | 172.475 | 39,28% |
| 07/2023 | 2.907.108 | 0,9525 | 2.814.414 | 195.574 | 168.356 | 39,35% |
| 08/2023 | 2.824.209 | 0,9550 | 2.735.317 | 187.558 | 164.644 | 39,30% |
| 09/2023 | 2.846.722 | 0,9392 | 2.759.524 | 194.401 | 151.512 | 38,70% |

E3 dùng các dòng có fare 0–1.000 USD và quãng đường 0,1–100 dặm theo
[`correlations_by_month`](../src/taxi/eda/profile.py). E4–E5 dùng
[`demand`](../src/taxi/eda/report.py) trên 11.517.260 lượt trước khử trùng.
Điều kiện gồm giờ đón trong tháng nguồn, zone đón 1–263, quãng đường 0–100
dặm, fare 0–1.000 USD, tổng tiền dương và thời lượng 1–240 phút. Tỷ trọng
top 10 dùng mẫu số là lượt sau lọc của từng tháng.

| Phân tích | Bằng chứng và quyết định áp dụng |
|---|---|
| E1 · Cột | Số khách thiếu trùng với nhóm thanh toán mã 0. DC2 giữ null, K0 theo dõi theo tháng. |
| E2 · Ngoại lệ | IQR phát hiện quá nhiều ngoại lệ khi phần lớn phí bằng 0. DC4 dùng ngưỡng nghiệp vụ ở mục 2. |
| E3 · Tương quan | Quãng đường có quan hệ tuyến tính mạnh với fare. Đưa vào A3 và kiểm tra phần dư theo giai đoạn cước. |
| E4 · Thời gian | Đỉnh 18h lặp lại trong mẫu. A2 cần kiểm tra giờ địa phương và lag 24h, 168h bằng dữ liệu ngoài tập huấn luyện. |
| E5 · Không gian | Tách sai số A2 theo zone và mức cầu. K0 có thể theo dõi tỷ trọng zone dẫn đầu. |
| E6 · Chất lượng | 107.933 cặp hoàn tiền cần xử lý ở DC3. DC6 theo dõi PSI và tỷ lệ thiếu theo tháng. |

### Tái lập E7

Từ thư mục gốc trên Linux hoặc WSL, dùng môi trường PySpark của dự án.
Lệnh mặc định ưu tiên Bronze, đọc các tháng thiếu từ `dataset/parquet/YYYY/MM/`,
ghi các bảng vào `gold/eda` trên Silo và cập nhật index `eda-column-profile`.
Chế độ cục bộ chỉ đọc file Parquet trên đĩa và ghi vào `dataset/TV1-E7/gold/eda/`.

```bash
make eda-report START=2023-06 SPLIT=2023-09 END=2023-09
make eda-report EDA_LOCAL=1 START=2023-06 SPLIT=2023-09 END=2023-09
```

Hai cách đều tạo bản JSON ở `dataset/TV1-E7/gold/eda/report/2023-06_2023-09_2023-09.json`
để notebook đọc. Khi đổi kỳ, đổi tên file trong ô đầu. Nếu chỉ có dữ liệu
ở một phía của SPLIT, báo cáo vẫn tổng hợp chất lượng từng hãng và để trống
PSI/KS. Khi đủ dữ liệu, dùng `START=2016-01 SPLIT=2023-09 END=2026-09`.

Trên PowerShell có Docker Desktop và image của nhóm, có thể chạy ngoại tuyến
với các file đã đặt đúng cấu trúc thư mục.

```powershell
docker run --rm --network none -e SPARK_LOCAL_IP=127.0.0.1 -e SPARK_DRIVER_MEMORY=2g `
  -e PYTHONPATH=/opt/project/src -v "${PWD}/src:/opt/project/src:ro" `
  -v "${PWD}/dataset/parquet:/opt/project/dataset/parquet:ro" `
  -v "${PWD}/dataset/TV1-E7:/opt/project/dataset/TV1-E7" `
  nyc-taxi-app:dev python -m taxi.eda.report --local
```
