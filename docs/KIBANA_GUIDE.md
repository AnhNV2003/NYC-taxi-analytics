# Hướng dẫn đọc dashboard Kibana (K0–K8)

Xem được toàn bộ dashboard ngay trong file này, không cần chạy hệ thống. Mỗi biểu đồ có ảnh chụp từ Kibana, cách đọc
và điều rút ra. Ảnh chụp ngày 27/12/2026, lúc đồng hồ giả lập ở giữa tháng 10/2023; số liệu live khi bạn tự chạy sẽ hơi khác.

| Dashboard | Trả lời câu hỏi |
|---|---|
| [K0](#2-k0-data-overview-3v) | Dữ liệu lớn cỡ nào, từ đâu, sạch tới mức nào? |
| [K1](#3-k1-market--policy) | COVID và các chính sách giá làm nhu cầu thay đổi ra sao? |
| [K2](#4-k2-real-time-demand) | Khách đang ở đâu ngay lúc này? |
| [K3](#5-k3-forecast--dispatch) | Giờ tới nên điều xe tới đâu? |
| [K4](#6-k4-crawlers--data-sources) | Các nguồn dữ liệu có chạy ổn không? |
| [K5](#7-k5-lambda--pipeline) | Batch và speed layer ghép với nhau thế nào? |
| [K6](#8-k6-driver-earnings--tips) | Tài xế nên chạy lúc nào, ở đâu? |
| [K7](#9-k7-suspicious-trips--anomalies) | Chuyến nào đáng ngờ, ngày nào bất thường? |
| [K8](#10-k8-dashboard-guide--drill-down) | Tra cứu quy ước và từng chuyến |

Nếu đang chạy hệ thống, mở dashboard bằng lệnh `scripts/demo.sh links`. Thứ tự xem khi demo:
**K0 → K4 → K2 → K5 → K3 → K1 → K6 → K7 → K8**.

## 1. Cần biết trước khi xem

**Thời gian.** Mọi mốc thời gian trên biểu đồ là giờ của dataset, theo múi giờ New York ("Simulated time").
Dữ liệu 20% cuối được phát lại nhanh gấp 40 lần:

| Thời gian thật | Thời gian trong dataset |
|---|---|
| 1,5 phút | 1 giờ |
| 15 phút (bộ lọc mặc định của K2) | 10 giờ |
| 36 phút | 1 ngày |
| 3 giờ (bộ lọc mặc định của K4) | 5 ngày |

Chỉ có hai chỗ vẫn tính bằng thời gian thật: ô chọn khoảng thời gian ở góc phải (lọc theo lúc hệ thống xử lý chuyến)
và các số đo hiệu năng (trips/s, độ trễ tính bằng giây, số phút chạy batch).

**Đồng hồ giả lập.** Dải trên cùng của K0, K2, K3, K4, K5, K7 cho biết trong dataset đang là lúc nào. Xem giờ này trước rồi
mới đọc biểu đồ: 5 giờ sáng mà ít khách là bình thường, 18 giờ mà ít khách mới đáng lo. Các bảng này tự làm mới mỗi
10 giây. Khi simulator dừng, dải hiện "Replay paused" màu đỏ và giờ đứng yên.

<img src="figures/dashboards/panels/clock.png" width="720" alt="Simulated clock">

**Màu và ký hiệu.**

- Nguồn: `curb` xanh dương, `cmt` cam, `mh` xanh lá. Tầng: batch xanh dương, realtime đỏ.
- Trục tháng có 2 hàng: tháng ở trên (01, 04, 07, 10), năm nằm dưới tháng 01.
- Vạch đứt dọc là sự kiện: phụ phí tắc đường (02/2019), COVID-19 (03/2020), tăng cước (12/2022),
  bắt đầu phát lại (09/2023). Vạch đứt ngang là ngưỡng hoặc mức so sánh.
- Rê chuột vào điểm, cột hoặc ô để xem số chính xác.
- Ô "Borough" ở K2, K3, K6 lọc theo quận.

**Bốn nguồn dữ liệu.** `curb` là JSON API, `cmt` là file CSV, `mh` là luồng đẩy XML/JSON, `portal` là trang HTML tổng hợp.
`portal` chỉ có số tổng, không có từng chuyến, nên không xuất hiện ở biểu đồ đếm chuyến.

## 2. K0: Data Overview (3V)

Dữ liệu lớn cỡ nào, đến từ đâu, sạch tới mức nào. Tự làm mới mỗi 10 giây.

Toàn cảnh:

![K0](figures/dashboards/k0.png)

### Trips per month by serving layer

<img src="figures/dashboards/panels/k0-1.png" width="720" alt="Trips per month by serving layer">

- **Cách đọc:** Mỗi cột là một tháng. Xanh do batch phục vụ, đỏ do speed layer phục vụ.
- **Điều rút ra:** Giảm từ khoảng 12 triệu xuống 0,24 triệu chuyến/tháng vì COVID, rồi quanh 3 triệu. Phần đỏ chỉ có ở tháng mới nhất.

### Trips per day by source, last 14 simulated days

<img src="figures/dashboards/panels/k0-2.png" width="720" alt="Trips per day by source, last 14 simulated days">

- **Cách đọc:** Mỗi cột là một ngày đón khách trong dataset, màu là nguồn. Cột nhạt cuối cùng là ngày đang chạy, chưa đủ chuyến. Mỗi chuyến chỉ thuộc một nguồn; chuyến đã huỷ không tính.
- **Điều rút ra:** Khoảng 85–127 nghìn chuyến mỗi ngày, `curb` gần gấp 3 lần `cmt`. `mh` chỉ vài chục chuyến mỗi ngày nên không thấy trên cột, rê chuột để xem số.

### Speed layer throughput, last 40 simulated hours (trips/s)

<img src="figures/dashboards/panels/k0-3.png" width="720" alt="Speed layer throughput, last 40 simulated hours (trips/s)">

- **Cách đọc:** Trục ngang là giờ đón khách của chuyến mới nhất, trục dọc là số chuyến xử lý mỗi giây thật.
- **Điều rút ra:** Lên xuống theo nhịp ngày đêm của thành phố. Đáy lúc gần sáng là bình thường, không phải hệ thống chậm.

### Flagged trips by source, last 24 simulated hours (%)

<img src="figures/dashboards/panels/k0-4.png" width="720" alt="Flagged trips by source, last 24 simulated hours (%)">

- **Cách đọc:** Số trong ô là % chuyến của nguồn đó vi phạm luật, tính trên 24 giờ dataset gần nhất. Tiêu đề cột ghi số chuyến. Ô trống là không vi phạm. Ý nghĩa từng luật ở [mục 11](#11-các-luật-chất-lượng).
- **Điều rút ra:** `cmt` hay thiếu dữ liệu đồng hồ và sai quãng đường hơn `curb`. `mh` luôn thiếu cả đồng hồ lẫn zone, và quá ít chuyến nên tỉ lệ dao động mạnh. Thiếu đồng hồ trên 30% là mức cổng chất lượng cảnh báo.

### Rows flagged by quality rule, 2016–2023 (%, blank = none)

<img src="figures/dashboards/panels/k0-5.png" width="720" alt="Rows flagged by quality rule, 2016–2023 (%, blank = none)">

- **Cách đọc:** Hàng là luật, cột là tháng, màu đậm là tỉ lệ vi phạm cao, ô trống là không có.
- **Điều rút ra:** `missing meter data` tăng mạnh từ 2020. Ý nghĩa từng luật ở [mục 11](#11-các-luật-chất-lượng).

## 3. K1: Market & Policy

Nhu cầu taxi thay đổi thế nào sau COVID và sau các chính sách giá. Dữ liệu từ batch.

Toàn cảnh:

![K1](figures/dashboards/k1.png)

### Trips compared with the same month of 2019 (%)

<img src="figures/dashboards/panels/k1-1.png" width="720" alt="Trips compared with the same month of 2019 (%)">

- **Cách đọc:** 100% là bằng đúng tháng đó của năm 2019. So cùng tháng để loại yếu tố mùa.
- **Điều rút ra:** Đáy 3% (04/2020). Từ đó chưa tháng nào vượt 52%; 08/2023 là 46%.

### Revenue per month ($ millions)

<img src="figures/dashboards/panels/k1-2.png" width="720" alt="Revenue per month ($ millions)">

- **Cách đọc:** Doanh thu, triệu USD.
- **Điều rút ra:** Hồi phục tốt hơn số chuyến vì giá mỗi chuyến tăng.

### Average fare per trip ($)

<img src="figures/dashboards/panels/k1-3.png" width="720" alt="Average fare per trip ($)">

- **Cách đọc:** Cước trung bình một chuyến.
- **Điều rút ra:** Tăng rõ sau đợt tăng cước 12/2022.

### Trips by hour and weekday, 2016–2023 (millions)

<img src="figures/dashboards/panels/k1-4.png" width="720" alt="Trips by hour and weekday, 2016–2023 (millions)">

- **Cách đọc:** Màu đậm là nhiều chuyến.
- **Điều rút ra:** Đông nhất 17–19 giờ ngày thường; đêm thứ Sáu, thứ Bảy kéo dài qua nửa đêm.

### Average trips by calendar month (millions)

<img src="figures/dashboards/panels/k1-5.png" width="720" alt="Average trips by calendar month (millions)">

- **Cách đọc:** Trung bình 2016–2022 theo từng tháng trong năm.
- **Điều rút ra:** Tháng 3 cao nhất, tháng 8 thấp nhất.

### Vendor share, 2016–2023 (%)

<img src="figures/dashboards/panels/k1-6.png" width="720" alt="Vendor share, 2016–2023 (%)">

- **Cách đọc:** Thị phần theo hãng thiết bị.
- **Điều rút ra:** Curb khoảng 60%, CMT khoảng 40%.

### Pickup map, 2016–2023 (millions of trips)

<img src="figures/dashboards/panels/k1-7.png" width="720" alt="Pickup map, 2016–2023 (millions of trips)">

- **Cách đọc:** Mỗi chấm đặt ở tâm một zone; to và đậm là nhiều lượt đón. Ẩn zone dưới 0,1 triệu chuyến
  (171 zone, cộng lại 0,65% số chuyến). Bấm `+`/`−` để phóng to, thu nhỏ.
- **Điều rút ra:** Tập trung ở Manhattan, JFK và LaGuardia; 50 zone đông nhất chiếm 95% số chuyến.
- **Lưu ý:** Nền là Elastic Maps Service (dữ liệu OpenStreetMap), trình duyệt cần internet. Mất mạng thì
  ba bản đồ (K1, K2, K3) báo "Failed to fetch", các biểu đồ khác vẫn chạy.

### Demand concentration (Lorenz curve)

<img src="figures/dashboards/panels/k1-8.png" width="720" alt="Demand concentration (Lorenz curve)">

- **Cách đọc:** Càng cong xa đường chéo càng tập trung.
- **Điều rút ra:** 10% số zone chiếm 72% số chuyến.

### Trips starting outside Manhattan (% of all trips)

<img src="figures/dashboards/panels/k1-9.png" width="720" alt="Trips starting outside Manhattan (% of all trips)">

- **Cách đọc:** % chuyến bắt đầu ngoài Manhattan, theo năm.
- **Điều rút ra:** Tăng từ khoảng 8% lên 11%, chủ yếu ở Queens.

### 2019 surcharge: weekly trips (average before the surcharge = 100)

<img src="figures/dashboards/panels/k1-10.png" width="720" alt="2019 surcharge: weekly trips (average before the surcharge = 100)">

- **Cách đọc:** Hai đường đưa về mốc 100 trước khi thu phí. Cam là vùng bị thu phí, xanh là vùng đối chứng.
- **Điều rút ra:** Sau vạch đứt, đường cam tụt xuống dưới đường xanh.

### Policy impact (difference-in-differences)

<img src="figures/dashboards/panels/k1-11.png" width="720" alt="Policy impact (difference-in-differences)">

- **Cách đọc:** "Effect" là mức thay đổi so với vùng đối chứng. p-value dưới 0,05 là đáng tin.
- **Điều rút ra:** Chuyến giảm 10,8%, có ý nghĩa thống kê. Tốc độ +4,1% thì chưa chắc chắn (p = 0,219). Phí CBD 2025 chưa đủ dữ liệu.

## 4. K2: Real-Time Demand

Khách đang ở đâu ngay lúc này. Mặc định 10 giờ dataset gần nhất, tự làm mới 10 giây.

Toàn cảnh:

![K2](figures/dashboards/k2.png)

### Live pickup map (trips)

<img src="figures/dashboards/panels/k2-1.png" width="720" alt="Live pickup map (trips)">

- **Cách đọc:** Chấm to và đậm là đang có nhiều khách. Chấm xám là không có chuyến.
- **Điều rút ra:** Điểm nóng đổi theo giờ trong ngày.

### Pickups by zone (trips)

<img src="figures/dashboards/panels/k2-2.png" width="720" alt="Pickups by zone (trips)">

- **Cách đọc:** 12 zone nhiều lượt đón nhất.
- **Điều rút ra:** Nơi đang có nhu cầu cao.

### Dropoffs by zone: taxis becoming free (trips)

<img src="figures/dashboards/panels/k2-3.png" width="720" alt="Dropoffs by zone: taxis becoming free (trips)">

- **Cách đọc:** 12 zone nhiều lượt trả nhất.
- **Điều rút ra:** Nơi sắp có xe trống.

### Speed layer latency (s)

<img src="figures/dashboards/panels/k2-4.png" width="720" alt="Speed layer latency (s)">

- **Cách đọc:** Giây từ lúc nhận chuyến tới lúc lên dashboard. "median" là mức thường gặp, "slowest batch" là lần chậm nhất.
- **Điều rút ra:** Thường 4–5 giây khi không có batch chạy.

### Latest demand alerts

<img src="figures/dashboards/panels/k2-5.png" width="720" alt="Latest demand alerts">

- **Cách đọc:** Zone có số chuyến lệch xa mức quen thuộc.
- **Điều rút ra:** z-score là khoảng cách tới trung bình 8 tuần cùng thứ, cùng giờ; từ 3 trở lên mới cảnh báo. Zone nhỏ dễ có z cao dù chỉ vài chuyến, nên nhìn thêm cột "Actual trips".

## 5. K3: Forecast & Dispatch

Giờ tới nên điều xe tới đâu, và dự báo đáng tin tới mức nào.

Toàn cảnh:

![K3](figures/dashboards/k3.png)

### Expected shortage next hour (trips)

<img src="figures/dashboards/panels/k3-1.png" width="720" alt="Expected shortage next hour (trips)">

- **Cách đọc:** Thiếu hụt = số chuyến dự báo − số xe vừa trả khách trong 30 phút qua.
- **Điều rút ra:** Chấm đỏ đậm là nơi thiếu xe nhất.

### Top 10 zones to send taxis to

<img src="figures/dashboards/panels/k3-2.png" width="720" alt="Top 10 zones to send taxis to">

- **Cách đọc:** Danh sách điều xe, kèm lý do ở cột cuối.
- **Điều rút ra:** Đây là đầu ra chính của hệ thống.

### Forecast vs actual, last 3 simulated days (trips/hour)

<img src="figures/dashboards/panels/k3-3.png" width="720" alt="Forecast vs actual, last 3 simulated days (trips/hour)">

- **Cách đọc:** Đỏ là dự báo, xám là thực tế. Phần đỏ dài hơn ở cuối là giờ chưa xảy ra.
- **Điều rút ra:** Hai đường bám sát nhau; giờ cao điểm dự báo thường hơi thấp.

### Forecast error per hour, last 3 simulated days (WAPE %)

<img src="figures/dashboards/panels/k3-4.png" width="720" alt="Forecast error per hour, last 3 simulated days (WAPE %)">

- **Cách đọc:** Sai số tính theo % tổng số chuyến, càng thấp càng tốt.
- **Điều rút ra:** Cao vào gần sáng vì ít chuyến, lệch vài chuyến đã thành % lớn.

### Precision@10, last 3 simulated days (%)

<img src="figures/dashboards/panels/k3-5.png" width="720" alt="Precision@10, last 3 simulated days (%)">

- **Cách đọc:** Trong 10 zone được đề xuất, bao nhiêu % thật sự nằm trong top 10.
- **Điều rút ra:** Thường 70–100%.

### Model drift: 24-hour WAPE, last 7 simulated days (%)

<img src="figures/dashboards/panels/k3-6.png" width="720" alt="Model drift: 24-hour WAPE, last 7 simulated days (%)">

- **Cách đọc:** Sai số gộp 24 giờ. Vạch đứt 20,9% là ngưỡng train lại, bằng 1,5 lần sai số lúc train.
- **Điều rút ra:** Đang nằm dưới ngưỡng, chưa cần train lại.

## 6. K4: Crawlers & Data Sources

Các crawler có lấy đủ dữ liệu không, và nguồn nào hay lỗi.

Toàn cảnh:

![K4](figures/dashboards/k4.png)

### Trips per hour by source

<img src="figures/dashboards/panels/k4-1.png" width="720" alt="Trips per hour by source">

- **Cách đọc:** Số chuyến theo giờ đón khách, 5 ngày gần nhất.
- **Điều rút ra:** Mỗi ngày một đỉnh vào chiều tối. Đường nào đột ngột về 0 là nguồn đó mất dữ liệu.

### HTTP errors by source

<img src="figures/dashboards/panels/k4-2.png" width="720" alt="HTTP errors by source">

- **Cách đọc:** 429 là bị giới hạn tốc độ, 5xx là lỗi máy chủ, network là lỗi mạng.
- **Điều rút ra:** Lỗi được cài sẵn để thử độ bền; crawler tự thử lại.

### Curb API crawl lag (simulated minutes)

<img src="figures/dashboards/panels/k4-3.png" width="720" alt="Curb API crawl lag (simulated minutes)">

- **Cách đọc:** Crawler đang chậm hơn nguồn bao nhiêu phút dataset.
- **Điều rút ra:** Thường 2–4 phút. Đỉnh nhọn là lúc API gián đoạn, sau đó tự về mức cũ.

### Rejected records by source and reason

<img src="figures/dashboards/panels/k4-4.png" width="720" alt="Rejected records by source and reason">

- **Cách đọc:** Bản ghi hỏng bị chuyển vào hàng đợi lỗi (DLQ).
- **Điều rút ra:** `curb` sai giá trị, `cmt` sai số cột.

### Corrected and cancelled trips by source

<img src="figures/dashboards/panels/k4-5.png" width="720" alt="Corrected and cancelled trips by source">

- **Cách đọc:** Chuyến được nguồn sửa hoặc huỷ sau khi đã gửi.
- **Điều rút ra:** Bản mới thay bản cũ, không bị đếm hai lần.

### Reconciliation with the source, first replay week (records)

<img src="figures/dashboards/panels/k4-6.png" width="720" alt="Reconciliation with the source, first replay week (records)">

- **Cách đọc:** So với đáp án của nguồn trong tuần đầu. Missing và Extra phải bằng 0.
- **Điều rút ra:** Không thiếu, không thừa ở cả 4 nguồn. `mh` có 1 bản ghi sai phiên bản.

### Catch-up after Curb API outages (whole replay)

<img src="figures/dashboards/panels/k4-7.png" width="720" alt="Catch-up after Curb API outages (whole replay)">

- **Cách đọc:** Số lần lấy bù đã xong trên tổng số.
- **Điều rút ra:** Đã lấy bù đủ.

### Unrecoverable data gaps (whole replay)

<img src="figures/dashboards/panels/k4-8.png" width="720" alt="Unrecoverable data gaps (whole replay)">

- **Cách đọc:** Khoảng dữ liệu nguồn không còn giữ nên không lấy lại được.
- **Điều rút ra:** Chủ yếu là `mh`, vì luồng đẩy chỉ giữ lịch sử ngắn.

## 7. K5: Lambda & Pipeline

Batch và speed layer ghép với nhau ra sao.

Toàn cảnh:

![K5](figures/dashboards/k5.png)

### Batch runs

<img src="figures/dashboards/panels/k5-1.png" width="720" alt="Batch runs">

- **Cách đọc:** Các lần chạy, mới nhất ở trên. "Cutoff" là mốc batch đã tính tới.
- **Điều rút ra:** Lần `failed` không được đưa ra phục vụ; người xem vẫn đọc kết quả của lần `success` trước đó.

### Current cutoff and serving indices

<img src="figures/dashboards/panels/k5-2.png" width="720" alt="Current cutoff and serving indices">

- **Cách đọc:** Mỗi tầng đang phục vụ từ index nào.
- **Điều rút ra:** Trước cutoff đọc batch, từ cutoff trở đi đọc realtime.

### Trips per hour around the batch cutoff

<img src="figures/dashboards/panels/k5-3.png" width="720" alt="Trips per hour around the batch cutoff">

- **Cách đọc:** 48 giờ trước và sau cutoff.
- **Điều rút ra:** Màu đổi đúng tại vạch, nhịp ngày đêm liền mạch: không hụt, không trùng.

### Quality gate: warnings and errors

<img src="figures/dashboards/panels/k5-4.png" width="720" alt="Quality gate: warnings and errors">

- **Cách đọc:** Các chỉ số vượt ngưỡng `warn`. Mức `error` sẽ chặn batch.
- **Điều rút ra:** Chỉ có `warn`. Nặng nhất với lịch sử là 04/2020 (COVID).

### Quality gate runs (all time)

<img src="figures/dashboards/panels/k5-5.png" width="720" alt="Quality gate runs (all time)">

- **Cách đọc:** Số lần qua cổng trên tổng số lần kiểm tra.
- **Điều rút ra:** Tất cả đều qua.

## 8. K6: Driver Earnings & Tips

Tài xế nên chạy lúc nào, ở đâu. Thu nhập = (cước + tip) ÷ số phút có khách, chưa tính thời gian chờ.

Toàn cảnh:

![K6](figures/dashboards/k6.png)

### Earnings by borough and hour, cells with 100+ trips ($/occupied min)

<img src="figures/dashboards/panels/k6-1.png" width="720" alt="Earnings by borough and hour, cells with 100+ trips ($/occupied min)">

- **Cách đọc:** Đậm là kiếm được nhiều. Ô trống là dưới 100 chuyến.
- **Điều rút ra:** Queens (có hai sân bay) lúc 0–5 giờ là cao nhất.

### Airport vs other trips ($/occupied min)

<img src="figures/dashboards/panels/k6-2.png" width="720" alt="Airport vs other trips ($/occupied min)">

- **Cách đọc:** USD mỗi phút có khách.
- **Điều rút ra:** Chuyến sân bay luôn cao hơn, cách biệt nhất lúc đêm.

### Best-paying zones, 100+ trips: estimate and 95% interval ($/min)

<img src="figures/dashboards/panels/k6-3.png" width="720" alt="Best-paying zones, 100+ trips: estimate and 95% interval ($/min)">

- **Cách đọc:** Chấm là ước lượng, thanh ngang là khoảng tin cậy 95%.
- **Điều rút ra:** Thanh càng ngắn càng chắc chắn. JFK đứng đầu.

### Average speed by pickup hour (mph)

<img src="figures/dashboards/panels/k6-4.png" width="720" alt="Average speed by pickup hour (mph)">

- **Cách đọc:** Tốc độ trung bình, mph.
- **Điều rút ra:** Nhanh nhất 4–5 giờ sáng, chậm suốt 8–18 giờ.

### Tip rate by pickup hour, card trips (% of fare)

<img src="figures/dashboards/panels/k6-5.png" width="720" alt="Tip rate by pickup hour, card trips (% of fare)">

- **Cách đọc:** Tip chia cho cước, chỉ tính trả thẻ.
- **Điều rút ra:** Cao nhất khoảng 18 giờ. Trục không bắt đầu từ 0 nên chênh lệch nhìn lớn hơn thực tế.

### Card trips without a tip by borough (%)

<img src="figures/dashboards/panels/k6-6.png" width="720" alt="Card trips without a tip by borough (%)">

- **Cách đọc:** % chuyến trả thẻ không có tip.
- **Điều rút ra:** Bronx cao nhất, nhưng ít chuyến (số chuyến ghi cạnh tên).

### Tip rate over time (% of fare)

<img src="figures/dashboards/panels/k6-7.png" width="720" alt="Tip rate over time (% of fare)">

- **Cách đọc:** Tỉ lệ tip theo tháng.
- **Điều rút ra:** Tăng bậc từ 02/2019, giảm dần từ 2022.

## 9. K7: Suspicious Trips & Anomalies

Chuyến nào đáng ngờ và ngày nào bất thường.

Toàn cảnh:

![K7](figures/dashboards/k7.png)

### Most suspicious trips (score = rules broken)

<img src="figures/dashboards/panels/k7-1.png" width="720" alt="Most suspicious trips (score = rules broken)">

- **Cách đọc:** Score là số luật bị vi phạm, càng cao càng cần kiểm tra trước.
- **Điều rút ra:** Đây là danh sách ứng viên để kiểm tra, chưa kết luận là gian lận.

### Suspicious trips per hour, last 7 simulated days

<img src="figures/dashboards/panels/k7-2.png" width="720" alt="Suspicious trips per hour, last 7 simulated days">

- **Cách đọc:** Số chuyến đáng ngờ mỗi giờ.
- **Điều rút ra:** Đi theo nhịp nhu cầu. Đỉnh lệch hẳn nhịp đó mới đáng xem.

### Suspicious trips by pickup zone, top 12

<img src="figures/dashboards/panels/k7-3.png" width="720" alt="Suspicious trips by pickup zone, top 12">

- **Cách đọc:** 12 zone nhiều chuyến đáng ngờ nhất.
- **Điều rút ra:** JFK đứng đầu, một phần vì có rất nhiều chuyến.

### Unusual days, city-wide (z-score: distance from normal)

<img src="figures/dashboards/panels/k7-4.png" width="720" alt="Unusual days, city-wide (z-score: distance from normal)">

- **Cách đọc:** Mỗi chấm là một ngày bất thường. Trên 0 là đông hơn, dưới 0 là vắng hơn. Màu là nguyên nhân.
- **Điều rút ra:** Phần lớn là ngày vắng, do lễ hoặc thời tiết xấu.

### Largest anomalies without a known cause

<img src="figures/dashboards/panels/k7-5.png" width="720" alt="Largest anomalies without a known cause">

- **Cách đọc:** Ngày lệch mạnh nhưng chưa gán được nguyên nhân.
- **Điều rút ra:** 17–18/09/2022 là do file TLC thiếu dữ liệu; 03/2020 là COVID; 23/11/2018 và 25/11/2016 là ngày sau Thanksgiving.

### Demand alerts per day, last 7 full simulated days

<img src="figures/dashboards/panels/k7-6.png" width="720" alt="Demand alerts per day, last 7 full simulated days">

- **Cách đọc:** Trên trục là đông hơn thường lệ, dưới trục là vắng hơn.
- **Điều rút ra:** Đa số cảnh báo là đông hơn.

## 10. K8: Dashboard Guide & Drill-Down

Quy ước chung và chỗ xem từng chuyến.

Toàn cảnh:

![K8](figures/dashboards/k8.png)

### Events marked on charts

<img src="figures/dashboards/panels/k8-1.png" width="720" alt="Events marked on charts">

- **Cách đọc:** Ý nghĩa các vạch đứt trên biểu đồ theo tháng.

### Causes of unusual demand

<img src="figures/dashboards/panels/k8-2.png" width="720" alt="Causes of unusual demand">

- **Cách đọc:** Tỉ lệ từng nguyên nhân, tính trên mọi zone và giờ. Đa số là `unexplained` vì biến động ở từng zone nhỏ khó gán lý do.

### Flagged trips (drill-down)

<img src="figures/dashboards/panels/k8-3.png" width="720" alt="Flagged trips (drill-down)">

- **Cách đọc:** Danh sách chuyến bị gắn cờ, mới nhất ở trên. Bấm mũi tên đầu dòng để xem đủ trường. Lọc bằng ô KQL phía trên, ví dụ `source: "cmt" and dq_flags: "bad_distance"`.

## 11. Các luật chất lượng

Bản ghi vi phạm được gắn cờ chứ không bị xoá. Định nghĩa đầy đủ: [`conf/cleaning_rules.yaml`](../conf/cleaning_rules.yaml).

| Cờ | Ý nghĩa |
|---|---|
| missing meter data | Thiếu số khách và mã giá cước, hoặc `payment_type = 0` |
| missing fee | Phụ phí đã có hiệu lực nhưng bị trống |
| unknown zone | Điểm đón hoặc trả là zone 264/265 (không rõ hoặc ngoài NYC) |
| bad distance | Quãng đường trống, ≤ 0 hoặc > 100 dặm |
| bad duration | Chuyến dài ≤ 1 phút hoặc > 240 phút |
| implausible speed | Tốc độ trung bình > 80 mph |
| bad amount | Tiền cước ≤ 0 hoặc quá lớn, tip âm hoặc lớn hơn cước, phí cầu đường > 200 USD |
| fare residual outlier | Cước lệch xa công thức theo dặm và phút (từ 12/2022) |
| inconsistent total | Tổng tiền không bằng các khoản cộng lại |
| bad passenger count | 0 khách hoặc hơn 6 khách |
| duplicate, negative amount | Bản ghi trùng; bản ghi tiền âm (dòng hoàn/huỷ) |
| out of period, pickup out of range | Giờ đón nằm ngoài tháng của file; nằm ngoài 2016–2026 |

## 12. Câu hỏi hay gặp

- **Biểu đồ live bị trống?** Simulator đang dừng, hoặc K2 đang lọc 15 phút gần nhất mà chưa có dữ liệu mới.
  Chạy `scripts/demo.sh check` để xem đồng hồ giả lập có tăng không.
- **Điểm cuối đường bị tụt?** Đa số biểu đồ đã bỏ khoảng chưa đủ dữ liệu. Nếu vẫn thấp, so với cùng giờ hôm trước
  trước khi kết luận.
- **Vì sao batch lên tới 10/2023 mà dataset có tới 09/2026?** Từ 09/2023 trở đi là phần để phát lại, và đồng hồ giả lập mới tới giữa 10/2023.
- **Sao không thấy phí CBD 2025?** Cùng lý do trên: đồng hồ giả lập chưa tới 2025.
