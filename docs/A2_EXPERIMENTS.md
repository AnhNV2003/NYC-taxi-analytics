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
  cùng quy tắc dừng nhưng lần lượt chọn 295 và 400 cây. Chưa có phép so giữ
  cố định số cây. [Báo cáo](experiments/a2/arrival-weather-h1.json)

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
