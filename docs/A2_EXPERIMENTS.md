# Nhật ký thực nghiệm A2

Mục tiêu là WAPE tối đa 10% trên validation theo từng khu vực và giờ đích.
Điểm WAPE giảm nghĩa là dự báo chính xác hơn. MAE tính bằng số chuyến sai
lệch trung bình trên mỗi khu vực–giờ.

## Phạm vi đánh giá

- Train từ 01/12/2021 tới trước 01/12/2022.
- Chọn mô hình và cấu hình trên dữ liệu 01/12/2022 tới trước 01/06/2023.
  Các lượt dưới đây chấm cùng 1.144.050 cặp khu vực–giờ với 18.998.108 chuyến.
- Phần validation 06–08/2023 dùng để kiểm tra sau khi khóa cấu hình. Tập test
  replay bắt đầu 01/09/2023. Hai phần này nằm ngoài các lượt thử dưới đây.
- Báo cáo JSON ghi số cây, mức phối hợp với dự báo trước, điểm tổng và nhóm
  sai số theo tháng, khung giờ và lưu lượng. `delta_points` là thay đổi
  WAPE theo điểm phần trăm so với phương án đối chiếu của lượt đó. Số âm
  là giảm sai số.

## Lượt thử trên phần dùng để chọn cấu hình

| Lượt | Thay đổi | WAPE | MAE | Giảm WAPE | So với |
|---|---|---:|---:|---:|---|
| 0 | Trung bình cùng giờ 4 tuần | 19,32% | 3,208 | — | — |
| 1 | Trung vị 8 tuần, hiệu chỉnh 25% phần chênh theo GBT | 18,02% | 2,993 | 1,29 điểm | Lượt 0 |
| 2 | LightGBM với mùa vụ, phối hợp 50% dự báo trung vị | 17,74% | 2,945 | 0,28 điểm | Lượt 1 |
| 3 | Thêm ngày lễ, ngày gần lễ và lịch trả lương | 16,70% | 2,773 | 1,04 điểm | Lượt 2 |
| 4 | Thêm nhu cầu các ngày trước của khu vực, quận và toàn thành phố | 15,56% | 2,584 | 1,14 điểm | Lượt 3 |
| 5.1 | Thêm số chuyến ước lượng đã công bố tại giờ phát, dự báo giờ thứ nhất | 14,41% | 2,392 | 1,16 điểm | Lượt 4 |
| 5.2 | Cùng cách làm cho giờ thứ hai | 14,82% | 2,461 | 0,74 điểm | Lượt 4 |
| 5.3 | Cùng cách làm cho giờ thứ ba | 15,26% | 2,534 | 0,30 điểm | Lượt 4 |
| 6.1 | Thêm bản tin thời tiết đã quan sát, giờ thứ nhất | 14,27% | 2,371 | 0,13 điểm | Lượt 5.1 |
| 6.2 | So tác động thời tiết với cùng 295 cây | 14,31% | 2,376 | 0,10 điểm | Lượt 5.1 |
| 7.1 | Thêm số chuyến đã ghi nhận ở 5 khu vực lân cận | 14,10% | 2,342 | 0,17 điểm | Lượt 6.1 |
| 7.2 | Thêm số chuyến trả khách đã ghi nhận | 14,26% | 2,368 | 0,02 điểm | Lượt 6.1 |
| 8.1 | Mô hình riêng cho 42 khu vực đông khách, chấm đủ 263 khu vực | 13,58% | 2,256 | 0,52 điểm | Lượt 7.1 |
| 8.2 | Mô hình riêng cho khu vực đông khách ở giờ thứ hai, thêm lịch thời tiết và lân cận cho nhóm này | 14,22% | 2,361 | 0,60 điểm | Lượt 5.2 |
| 8.3 | Cùng cấu hình cho giờ thứ ba | 14,57% | 2,419 | 0,69 điểm | Lượt 5.3 |

## Sai số còn lại và thay đổi kế tiếp

- **Lượt 1.** Khu vực có trung bình ít nhất 30 chuyến/giờ đóng góp 84,3% tổng
  sai số. Tháng 12/2022 có WAPE 23,90%. Ưu tiên lịch và tín hiệu nhu cầu của
  các khu vực đông khách. [Điểm và phân tích sai số](experiments/a2/weekly-median-tune.json) ·
  [Chi tiết theo nhóm](experiments/a2/weekly-error-slices.json)
- **Lượt 2.** Đổi bộ học giảm sai số chung. Tháng 12 vẫn ở 23,90%, nên kiểm tra
  riêng tác động của ngày lễ và các ngày lân cận. [Báo cáo](experiments/a2/weekly.json)
- **Lượt 3.** Tháng 12 giảm khoảng 5,15 điểm phần trăm so với lượt 2. Tháng 2
  tăng 0,82 điểm. Lượt sau thêm số chuyến các ngày đã qua để bám thay đổi nhu
  cầu theo khu vực. [Báo cáo](experiments/a2/calendar.json)
- **Lượt 4.** Sáu tháng cùng cải thiện. Nhóm khu vực đông khách còn chiếm
  83,1% sai số. Lượt sau thử số chuyến gần mốc dự báo với kiểm tra thời điểm
  công bố. [Báo cáo](experiments/a2/mature.json)
- **Lượt 5.** Cả ba giờ dự báo cải thiện ở cả sáu tháng. Sai số tuyệt
  đối của giờ thứ nhất tập trung ở JFK, LaGuardia và một số khu vực Midtown.
  Chỉ để chẩn đoán, hiệu chỉnh bằng tổng số chuyến thực tế của toàn thành
  phố cho WAPE 13,45%. Thử báo thời tiết có trước mốc phát để bổ sung tín hiệu
  theo khu vực. [Giờ thứ nhất](experiments/a2/arrival-h1.json) ·
  [Giờ thứ hai](experiments/a2/arrival-h2.json) ·
  [Giờ thứ ba](experiments/a2/arrival-h3.json) ·
  [Phạm vi dữ liệu](experiments/a2/arrival-data.json)

- **Lượt 6.** Dùng báo thời tiết của Central Park, JFK và LaGuardia có mốc
  quan sát ít nhất 45 phút trước giờ phát. WAPE giảm 0,13 điểm ở giờ thứ
  nhất, với phần giảm rõ nhất vào tháng 1 và ban đêm. Lượt 5.1 và 6.1 dùng
  cùng quy tắc dừng nhưng lần lượt chọn 295 và 400 cây. Khi giữ cả hai ở
  295 cây và dùng cùng tỷ lệ phối hợp, thời tiết vẫn giảm 0,10 điểm.
  [Báo cáo lượt 6.1](experiments/a2/arrival-weather-h1.json) ·
  [Đối chiếu 295 cây](experiments/a2/arrival-weather-fixed-h1.json) ·
  [Nguồn dữ liệu METAR](https://mesonet.agron.iastate.edu/request/download.phtml?network=NY_ASOS)
- **Lượt 7.** Tín hiệu lân cận giảm mạnh nhất ở tháng 12 và khung 00–02 giờ.
  Thêm số chuyến trả khách chỉ giảm 0,02 điểm, còn tăng sai số ở tháng 1
  và đầu đêm. Chọn tín hiệu lân cận làm mốc để kiểm tra mô hình riêng theo
  lưu lượng. [Lân cận](experiments/a2/arrival-weather-neighbors-h1.json) ·
  [Trả khách](experiments/a2/arrival-weather-dropoffs-h1.json) ·
  [Phạm vi nguồn trả khách](experiments/a2/dropoff-data.json)
- **Lượt 8.** Chọn 42 khu vực từ trung bình trên train, lấy ngưỡng 30 chuyến
  mỗi giờ. WAPE nhóm này giảm từ 12,39% xuống 11,83% và điểm chung giảm
  0,52 điểm. Vẫn chấm toàn bộ 263 khu vực. Điểm nhóm còn lại là 38,27% và
  nhóm đông khách vẫn tạo ra 81,3% sai số. Ở giờ thứ hai và thứ ba, nhánh
  chuyên khu vực đông khách còn được bổ sung thời tiết và tín hiệu lân cận
  so với lượt 5. Vì vậy mức giảm của hai mốc này là kết quả của cả nhóm
  thay đổi. [Giờ thứ nhất](experiments/a2/arrival-weather-busy-h1.json) ·
  [Giờ thứ hai](experiments/a2/arrival-weather-busy-h2.json) ·
  [Giờ thứ ba](experiments/a2/arrival-weather-busy-h3.json)

Thời điểm ghi nhận chuyến trong lượt 5 được ước lượng từ giờ trả khách
và độ trễ công bố mô phỏng trên dữ liệu TLC lịch sử. Kết quả đo hiệu quả
của tín hiệu ước lượng. Cần kiểm tra riêng bằng thời điểm ghi nhận của
crawler để đánh giá khi phục vụ.

## Validation của cấu hình đã khóa trước đó

Cấu hình lượt 1 đạt WAPE **18,27%** trên 580.178 cặp khu vực–giờ từ tháng
06 đến 08/2023, so với **18,59%** của trung bình 4 tuần. [Báo cáo](experiments/a2/weekly-median-validation.json)

## Lượt GBT ban đầu

Với toàn bộ validation 12/2022–08/2023, ở giờ đầu tiên trung bình 4 tuần
đạt 19,11%, GBT dự báo trực tiếp đạt 20,17% và GBT dự báo phần chênh đạt
19,81%. Lượt này dẫn đến việc thử trung vị và giảm trọng số phần hiệu
chỉnh trước khi thêm tín hiệu theo thời gian.
[Báo cáo cả ba giờ dự báo](experiments/a2/initial-gbt-validation.json)

## Sự cố khi chạy

- Lượt đầu dựng tín hiệu công bố gặp lỗi khi đọc đơn vị thời gian từ dtype
  NumPy. Chuyển mốc dự báo sang số giờ UTC và chạy lại cho cả ba mốc.
- Lượt lấy thời tiết từng trạm gặp phản hồi 429. Lượt sau gộp hai trạm
  sân bay vào một yêu cầu và đã lấy được dữ liệu đến hết tháng 05/2023.
