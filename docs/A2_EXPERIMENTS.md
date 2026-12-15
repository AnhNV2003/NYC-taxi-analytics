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
| 9.1 | Thêm số chuyến đã công bố theo khoảng 15 phút, giờ thứ nhất | 13,51% | 2,244 | 0,07 điểm | Lượt 8.1 |
| 9.2 | Cùng thay đổi cho giờ thứ hai | 14,16% | 2,351 | 0,06 điểm | Lượt 8.2 |
| 9.3 | Cùng thay đổi cho giờ thứ ba | 14,50% | 2,408 | 0,06 điểm | Lượt 8.3 |
| 10 | Hiệu chỉnh dự báo khu vực ít khách bằng kết quả các tháng trước | 13,56% | 2,252 | 0,02 điểm | Lượt 8.1 |
| 11 | Tiếp tục huấn luyện mô hình 15 phút đến 1.144 cây, giờ thứ nhất | 13,47% | 2,237 | 0,05 điểm | Lượt 9.1 |
| 12 | Mô hình riêng cho JFK và LaGuardia, thêm số chuyến trả khách đã công bố | 13,49% | 2,240 | 0,02 điểm | Lượt 9.1 |
| 13 | Thêm số chuyến từ bốn khu vực có nhu cầu biến động tương quan | 13,41% | 2,227 | 0,06 điểm | Lượt 11 |

| 14.1 | Học phần chênh đã chuẩn hóa so với mức mùa vụ, giờ thứ nhất | 13,40% | 2,225 | 0,072 điểm | Lượt 11 |
| 14.2 | Cùng cách học phần chênh, giờ thứ hai | 14,09% | 2,339 | 0,069 điểm | Lượt 9.2 |
| 14.3 | Cùng cách học phần chênh, giờ thứ ba | 14,42% | 2,395 | 0,080 điểm | Lượt 9.3 |
| 15 | Phối hợp dự báo phần chênh với cấu hình tương quan khu vực | 13,36% | 2,218 | 0,049 điểm | Lượt 13 |
| 16.1 | Làm tròn ở khu vực ít khách trên cấu hình lượt 15 | 13,33% | 2,214 | 0,025 điểm | Lượt 15 |
| 17.1 | Phối hợp mạng nơ-ron nhỏ với mô hình cây | 13,25% | 2,200 | 0,111 điểm | Lượt 15 |
| 17.2 | Phối hợp mạng nơ-ron nhỏ, giờ thứ hai | 13,97% | 2,320 | 0,116 điểm | Lượt 14.2 |
| 17.3 | Phối hợp mạng nơ-ron nhỏ, giờ thứ ba | 14,30% | 2,375 | 0,122 điểm | Lượt 14.3 |
| 18 | Làm tròn nhóm ít khách sau khi phối hợp mạng nơ-ron | 13,22% | 2,196 | 0,025 điểm | Lượt 17.1 |
| 19.1 | Thêm xu thế và nhịp nhu cầu quanh cùng giờ các tuần trước | 13,19% | 2,190 | 0,033 điểm | Lượt 18 |
| 19.2 | Hiệu chỉnh theo sai lệch 28 ngày đã chốt ít nhất 72 giờ | 13,20% | 2,192 | 0,023 điểm | Lượt 18 |
| 20 | Kết hợp nhịp nhu cầu với hiệu chỉnh sai lệch đã chốt | 13,17% | 2,187 | 0,018 điểm | Lượt 19.1 |

| 21.1 | Làm tròn nhóm ít khách, giờ thứ hai | 13,94% | 2,315 | 0,027 điểm | Lượt 17.2 |
| 21.2 | Làm tròn nhóm ít khách, giờ thứ ba | 14,27% | 2,370 | 0,029 điểm | Lượt 17.3 |
| 22 | Mạng nơ-ron dùng cùng lúc nhu cầu đã công bố ở 42 khu vực đông khách | 13,13% | 2,180 | 0,043 điểm | Lượt 20 |
| 23.1 | Thêm hình dạng nhu cầu theo tuần, giờ thứ hai | 13,90% | 2,308 | 0,045 điểm | Lượt 21.1 |
| 23.2 | Thêm hình dạng nhu cầu theo tuần, giờ thứ ba | 14,22% | 2,362 | 0,051 điểm | Lượt 21.2 |

| 24 | Thêm sáu tháng train, giảm trọng số dữ liệu cũ | 13,11% | 2,176 | 0,023 điểm | Lượt 22 |
| 25.1 | Học sai số tuyệt đối riêng cho 40 vùng có 1 đến dưới 30 chuyến/giờ | 13,06% | 2,169 | 0,044 điểm | Lượt 24 |
| 25.2 | Dùng mô hình đếm Poisson và xấp xỉ trung vị cho nhóm 40 vùng | 13,03% | 2,163 | 0,079 điểm | Lượt 24 |
| 26 | Thêm lịch nghỉ học NYC đã công bố trước giờ phát | 13,11% | 2,176 | 0,000 điểm | Lượt 24 |
| 27 | Tách xác suất có chuyến và số chuyến ở 181 vùng rất ít khách | 13,02% | 2,162 | 0,009 điểm | Lượt 25.2 |
| 28.1 | Mô hình đếm riêng cho nhóm 40 vùng ở giờ thứ hai | 13,81% | 2,294 | 0,086 điểm | Lượt 23.1 |
| 28.2 | Mô hình đếm riêng cho nhóm 40 vùng ở giờ thứ ba | 14,12% | 2,345 | 0,101 điểm | Lượt 23.2 |
| 29 | Thêm luồng trả khách theo nhóm nơi đón trước giờ phát | 12,99% | 2,156 | 0,033 điểm | Lượt 27 |
| 30.1 | Dự báo riêng tổng chuyến sân bay và nhóm đông khách khác, giờ thứ nhất | 13,02% | 2,162 | 0,000 điểm | Lượt 27 |
| 30.2 | Dự báo riêng tổng chuyến theo nhóm, giờ thứ hai | 13,81% | 2,294 | 0,000 điểm | Lượt 28.1 |
| 30.3 | Dự báo riêng tổng chuyến theo nhóm, giờ thứ ba | 14,12% | 2,345 | 0,000 điểm | Lượt 28.2 |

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

- **Lượt 9.** Tách lượt đón khách đã công bố thành các khoảng 15 phút. Giờ
  thứ nhất cải thiện cả sáu tháng, nhưng nhóm đông khách vẫn đóng góp khoảng
  81,3% tổng sai số. [Giờ thứ nhất](experiments/a2/busy-quarters-h1.json) ·
  [Giờ thứ hai](experiments/a2/busy-quarters-h2.json) ·
  [Giờ thứ ba](experiments/a2/busy-quarters-h3.json) ·
  [Phạm vi nguồn](experiments/a2/quarter-publication-data.json)
- **Lượt 10.** Chỉ sửa nhóm ít khách. Mức giảm chung khoảng 0,02 điểm.
  Làm tròn đơn thuần cũng đạt 13,56%. Hiệu chỉnh theo tháng có độ lệch
  dự báo thiếu lớn hơn trong nhóm ít khách. [Báo cáo](experiments/a2/sparse-calibration-h1.json)
- **Lượt 11.** Lỗi validation của lượt 9.1 còn giảm sát giới hạn 400 cây.
  Huấn luyện tiếp giảm 0,05 điểm, rõ nhất vào tháng 1 và tháng 12.
  [Báo cáo](experiments/a2/busy-deeper-h1.json)
- **Lượt 12.** Hai sân bay chiếm khoảng 9,5% tổng sai số tuyệt đối trước thử
  nghiệm. Mô hình riêng giảm WAPE của JFK từ 14,19% xuống 13,94% và
  LaGuardia từ 17,36% xuống 17,02%. WAPE toàn bộ vẫn cao hơn lượt 11.
  [Báo cáo](experiments/a2/airports-h1.json)
- **Lượt 13.** Chọn khu vực có biến động nhu cầu liên quan từ tập train.
  Ở giờ phát chỉ đọc số chuyến đã công bố của các khu vực đó. So trực tiếp
  với lượt 9.1 ở cùng 398 cây và cùng trọng số 50%, WAPE giảm từ 13,51% xuống
  13,48%. Phối hợp với lượt 11 cho điểm cuối 13,41%, cải thiện cả sáu tháng.
  [Báo cáo](experiments/a2/demand-links-h1.json)

- **Lượt 14.** Cho mô hình dự báo độ lệch tương đối so với mức cùng giờ
  các tuần trước. Trọng số lúc train quy sai số về số chuyến. Ở giờ đầu,
  riêng mô hình phần chênh đạt 13,72%. Phối hợp 25% giảm WAPE xuống 13,40%.
  Giờ thứ hai cải thiện 0,069 điểm. Tháng 2 tăng khoảng 0,025 điểm.
  [Giờ thứ nhất](experiments/a2/busy-residual-h1.json) ·
  [Giờ thứ hai](experiments/a2/busy-residual-h2.json) ·
  [Giờ thứ ba](experiments/a2/busy-residual-h3.json)
- **Lượt 15.** Phối hợp cùng mô hình phần chênh với cấu hình tốt nhất của
  lượt 13 giúp giảm 0,049 điểm. Mức giảm rõ nhất ở 00–02 giờ. Tháng 1 và
  12–14 giờ tăng nhẹ. [Báo cáo](experiments/a2/residual-vs-champion-h1.json)
- **Lượt 14.3.** Giảm 0,080 điểm ở giờ thứ ba. Giảm mạnh nhất vào tháng
  12 và vẫn có tăng nhẹ ở tháng 2. [Điểm theo tháng](experiments/a2/busy-residual-h3.json)
- **Lượt 16.1.** Làm tròn đầu ra ở khu vực dưới 30 chuyến/giờ theo trung
  bình trên train. WAPE chung giảm 0,025 điểm nhưng nhóm ít khách dự báo
  thiếu nhiều hơn về tổng lượng chuyến. [Báo cáo](experiments/a2/rounded-low-demand-h1.json)
- **Lượt 17.1.** Mạng nơ-ron học phần chênh so với nhu cầu cùng giờ, dùng
  cùng tín hiệu đã có trước lúc phát. Chọn vòng 20, phối hợp 25% vào mô
  hình cây. Cả sáu tháng giảm sai số, riêng tháng 1 giảm 0,158 điểm và
  12–14 giờ giảm 0,110 điểm. Mạng nơ-ron đứng riêng đạt 13,59%. Nhóm
  đông khách vẫn tạo khoảng 81% sai số. Chạy PyTorch trên CPU trong thư
  mục thử nghiệm. [Báo cáo](experiments/a2/dense-busy-h1.json) ·
  [PyTorch](https://pytorch.org/get-started/locally/)
- **Lượt 17.2–17.3.** Huấn luyện riêng theo mốc giờ phát. Phối hợp mạng
  nơ-ron giảm 0,116 điểm ở giờ thứ hai và 0,122 điểm ở giờ thứ ba.
  [Giờ thứ hai](experiments/a2/dense-busy-h2.json) ·
  [Giờ thứ ba](experiments/a2/dense-busy-h3.json)
- **Lượt 18.** Áp dụng cùng quy tắc làm tròn cho cấu hình phối hợp với
  mạng nơ-ron. MAE giảm từ 2,200 xuống 2,196 chuyến trên mỗi cặp
  khu vực–giờ. [Báo cáo](experiments/a2/rounded-dense-h1.json)

- **Lượt 19.1.** Bổ sung chênh lệch giữa các tuần, hình dạng nhu cầu
  quanh giờ đích và thống kê bảy ngày trước. Phối hợp 25% cải thiện
  cả sáu tháng, rõ nhất ở tháng 2. [Báo cáo](experiments/a2/weekly-shape-h1.json)
- **Lượt 19.2.** Kiểm tra sai lệch dai dẳng theo khu vực, khung giờ và
  ngày thường hay cuối tuần. Lấy trung vị sai lệch trong 28 ngày và chỉ
  dùng số chuyến của các giờ đã qua ít nhất 72 giờ khi phát dự báo. Tháng
  4 và 12 tăng nhẹ dù WAPE chung giảm. [Báo cáo](experiments/a2/online-adjustment-h1.json)
- **Lượt 20.** Tính lại phần hiệu chỉnh trên cấu hình lượt 19.1. Giờ đầu
  đạt 13,17% trên tập chọn mô hình. JFK và LaGuardia vẫn chiếm khoảng
  9,4% tổng sai số. Sai lệch tổng của JFK gần 0 dù WAPE còn 13,70%,
  nên nâng hoặc hạ đồng loạt dự báo ở vùng này khó giải quyết phần biến
  động theo giờ. [Báo cáo và 10 vùng có sai số lớn nhất](experiments/a2/weekly-shape-adjusted-h1.json)

- **Lượt 21.1.** Giảm 0,027 điểm ở giờ thứ hai. Cả sáu tháng đều cải thiện.
  [Báo cáo](experiments/a2/rounded-dense-h2.json)
- **Lượt 21.2.** Giảm 0,029 điểm ở giờ thứ ba. Nhóm ít khách vẫn dự báo thiếu tổng số chuyến.
  [Báo cáo](experiments/a2/rounded-dense-h3.json)
- **Lượt 22.** Phối hợp 25% giảm 0,043 điểm và giảm sai số ở cả sáu tháng. Riêng mạng nơ-ron có MAE cao hơn mô hình lượt 17.1 trong nhóm đông khách.
  [Báo cáo](experiments/a2/dense-panel-h1.json)
- **Lượt 23.1.** Dùng dự báo của lượt 21.1 để đối chiếu trên đúng các cặp khu vực–giờ. WAPE giảm ở tất cả các tháng.
  [Báo cáo](experiments/a2/weekly-shape-h2.json)
- **Lượt 23.2.** Dùng dự báo của lượt 21.2 để đối chiếu trên đúng các cặp khu vực–giờ. Tháng 12 tăng sai số nhiều nhất.
  [Báo cáo](experiments/a2/weekly-shape-h3.json)

- **Lượt 24.** Mở rộng train đến 01/06/2021 với trọng số giảm một nửa sau 365 ngày. WAPE giảm ở cả sáu tháng, rõ nhất vào tháng 1 và 2.
  [Báo cáo](experiments/a2/extended-train-h1.json)
- **Lượt 25.1.** WAPE của nhóm 40 vùng giảm từ 30,27% xuống 29,52%.
  [Báo cáo](experiments/a2/medium-regression_l1-h1.json)
- **Lượt 25.2.** WAPE của nhóm 40 vùng giảm từ 30,27% xuống 28,92%. Các vùng khác dùng nguyên dự báo của lượt 24.
  [Báo cáo](experiments/a2/medium-poisson-h1.json)
- **Lượt 26.** Ở cùng 800 cây, lịch nghỉ giảm WAPE trên các ngày nghỉ từ 13,02% xuống 13,00% khi chỉ dùng mô hình cây. Thử phối hợp vào cấu hình lượt 24 cho kết quả tốt nhất ở trọng số 0%.
  [Báo cáo](experiments/a2/school-calendar-h1.json) · [Lịch 2021–22](https://pwsblobprd.schools.nyc/prd-pws/docs/default-source/default-document-library/doe-calendar-sy-21-22.pdf) · [Lịch 2022–23](https://pwsblobprd.schools.nyc/prd-pws/docs/default-source/default-document-library/parent-facing-calendar-2022-23.pdf)
- **Lượt 27.** Khoảng 85,6% cặp khu vực–giờ trong nhóm có 0 chuyến. Sai lệch tuyệt đối trung bình giảm từ 0,180 xuống 0,178 chuyến trong nhóm.
  [Báo cáo](experiments/a2/sparse-hurdle-h1.json)
- **Lượt 28.1.** So sánh trên cùng 263 vùng và chỉ điều chỉnh dự báo của nhóm lưu lượng trung bình. Trọng số được chọn là 100%. Cả sáu tháng giảm sai số.
  [Báo cáo](experiments/a2/medium-poisson-h2.json)
- **Lượt 28.2.** So sánh trên cùng 263 vùng và chỉ điều chỉnh dự báo của nhóm lưu lượng trung bình. Trọng số được chọn là 100%. Cả sáu tháng giảm sai số.
  [Báo cáo](experiments/a2/medium-poisson-h3.json)
- **Lượt 29.** Tách chuyến đến từ cùng vùng, sân bay, Manhattan và các nơi còn lại. Mốc công bố dựa vào giờ trả khách và mô phỏng độ trễ nguồn. Trọng số được chọn là 25%. Cả sáu tháng giảm sai số.
  [Báo cáo](experiments/a2/directional-h1.json) · [Phạm vi nguồn](experiments/a2/directional-inflow-data.json)
- **Lượt 30.1.** Dùng tổng dự báo độc lập để hiệu chỉnh các dự báo từng khu vực. Chọn trọng số 0% cho hai sân bay và 0% cho nhóm đông khách còn lại.
  [Báo cáo](experiments/a2/group-totals-h1.json)
- **Lượt 30.2.** Dùng tổng dự báo độc lập để hiệu chỉnh các dự báo từng khu vực. Chọn trọng số 0% cho hai sân bay và 0% cho nhóm đông khách còn lại.
  [Báo cáo](experiments/a2/group-totals-h2.json)
- **Lượt 30.3.** Dùng tổng dự báo độc lập để hiệu chỉnh các dự báo từng khu vực. Chọn trọng số 0% cho hai sân bay và 0% cho nhóm đông khách còn lại.
  [Báo cáo](experiments/a2/group-totals-h3.json)

Ở cấu hình lượt 27, 42 vùng đông khách đóng góp 81,4% sai số tuyệt đối. Ngay cả giả định xóa toàn bộ sai số của 221 vùng còn lại, WAPE chung vẫn là 10,60%. Khi giả định biết chính xác tổng lượng chuyến từng giờ của hai sân bay và nhóm đông khách còn lại, việc chỉnh tỷ lệ làm WAPE xuống 11,78%. Đây là phép chẩn đoán dùng nhãn của tập chọn mô hình. Các lượt dự báo học tổng từ dữ liệu train và chỉ đọc các tín hiệu có trước giờ phát. [Báo cáo chẩn đoán](experiments/a2/aggregate-error-diagnostic.json)

Thời điểm ghi nhận chuyến trong lượt 5 được ước lượng từ giờ trả khách
và độ trễ công bố mô phỏng trên dữ liệu TLC lịch sử. Kết quả đo hiệu quả
của tín hiệu ước lượng. Cần kiểm tra riêng bằng thời điểm ghi nhận của
crawler để đánh giá khi phục vụ.

## Validation của cấu hình đã khóa trước đó

Cấu hình lượt 1 đạt WAPE **18,27%** trên 580.178 cặp khu vực–giờ từ tháng
06 đến 08/2023, so với **18,59%** của trung bình 4 tuần. [Báo cáo](experiments/a2/weekly-median-validation.json)

## Test replay với mô hình đã khóa

Chọn cấu hình tốt nhất theo WAPE trên phần chọn mô hình ở từng giờ dự báo.
Test từ **02:00 ngày 01/09/2023** đến trước **00:00 ngày 08/09/2023** theo giờ
New York, cùng 43.658 cặp khu vực–giờ cho 263 khu vực ở mỗi mốc. Cấu hình và
mã băm file mô hình được lưu trước khi chấm. Kiểm tra tái lập dự báo validation
khớp toàn bộ 1.144.050 dòng ở cả ba mốc.

| Dự báo | WAPE chọn cấu hình | WAPE test ground truth | MAE test | Giảm WAPE so với trung bình 4 tuần |
|---|---:|---:|---:|---:|
| Trung bình cùng giờ 4 tuần | 19,32% | 25,05% | 3,766 | — |
| Giờ thứ nhất · lượt 13 | 13,41% | 14,97% | 2,250 | 10,08 điểm |
| Giờ thứ hai · lượt 9.2 | 14,16% | 16,02% | 2,408 | 9,03 điểm |
| Giờ thứ ba · lượt 9.3 | 14,50% | 16,55% | 2,487 | 8,51 điểm |

Nhãn chính là 656.351 chuyến trong ground truth sau khi bỏ chuyến hủy.
Đầu vào gần giờ phát lấy theo mốc công bố của từng phiên bản trong simulator.
Chỉ dùng chuyến đã công bố và bản tin thời tiết có mốc quan sát ít nhất
45 phút trước giờ phát. Những bản ghi có thứ tự thời gian bất hợp lệ bị
loại khỏi đầu vào. Đây là đánh giá offline ở lớp nguồn, với một phép đối chiếu
riêng trên đầu ra crawler.

Dữ liệu crawler lưu trong Elasticsearch có 355.683 chuyến, khoảng 54,2%
số chuyến theo ground truth. Chấm cả tuần cho WAPE lần lượt 92,69%, 91,58%,
90,78% theo ba giờ, so với 85,04% của trung bình 4 tuần. Khoảng 01–03/09 có
240.074 chuyến crawler và 240.042 chuyến ground truth. Riêng khoảng này,
WAPE theo nhãn crawler là 15,04%, 15,49%, 16,04%, so với 20,33% của trung
bình 4 tuần. Báo cáo lưu cả hai khoảng và số chuyến theo ngày. Kết quả test
chỉ dùng để đánh giá cấu hình đã khóa. [Báo cáo test](experiments/a2/frozen-replay-test.json)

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

- Lượt 13 gặp lỗi do mảng từ pandas ở chế độ chỉ đọc. Tạo bản sao trước
  khi tính tương quan rồi chạy lại.
- Khi chuẩn bị test, khóa mã vùng được đọc ở dạng số có phần thập phân.
  Lượt đầu ráp luồng công bố còn dùng trạng thái `active` của Elasticsearch
  cho file simulator có trạng thái `completed`. Lưu log của các lần chạy
  lỗi, kiểm tra đầu vào có sự kiện hợp lệ rồi chấm lại với nguyên cấu hình.

## Cấu hình đang phục vụ

Model `lightgbm` phiên bản `20261215T113052` được promote. Code nằm ở
`src/taxi/ml/lgbm.py`, feature ở `src/taxi/ml/features.py`, train bằng
`make train MODEL=lightgbm UNTIL=2023-09-01`. Phiên bản DC7 ghi trong
metadata là `20261206T154358-f0636a95`.

Mỗi horizon có một LightGBM chung cho 263 vùng, phối với trung vị 8 tuần
theo tỷ lệ chọn trên phần chọn cấu hình. Model riêng cho 42 vùng có trung
bình từ 30 chuyến/giờ trên train được phối theo tỷ lệ chọn cùng cách. Tham
số theo lượt 5 và 8. Số cây tối đa 1.200 theo lượt 11, dừng sớm trên phần
chọn cấu hình. Feature gồm mùa vụ, lịch, nhu cầu ngày trước (lượt 2–4), số
chuyến đã công bố tại giờ phát (lượt 5), chia 15 phút (lượt 9), vùng lân
cận (lượt 7) và thời tiết.

| Horizon | Chọn cấu hình: đã khóa | Chọn cấu hình: phục vụ | Holdout 06–08/2023 | MAE holdout | Trung bình 4 tuần |
|---|---:|---:|---:|---:|---:|
| Giờ thứ nhất | 13,41% | 13,58% | **13,96%** | 2,111 | 18,59% · 2,812 |
| Giờ thứ hai | 14,16% | 14,17% | **14,32%** | 2,166 | 18,59% · 2,813 |
| Giờ thứ ba | 14,50% | 14,50% | **14,49%** | 2,194 | 18,58% · 2,813 |

Phần chọn cấu hình có 1.148.258 dòng, holdout có 579.915 dòng. Trung bình
4 tuần đạt 19,38% trên phần chọn cấu hình. Holdout không dùng để chọn
cấu hình. Tỷ lệ chọn được: trung vị 8 tuần 0%, model vùng đông khách 100%,
75% và 100% theo ba horizon.

Khác với cấu hình đã khóa:

- Số chuyến đã công bố tính từ giờ trả khách cộng độ trễ tối đa của nguồn
  trong `conf/simulator.yaml`. Train và phục vụ dùng cùng luật này nên
  replay cho cùng kết quả. Bản đã khóa giả lập độ trễ ngẫu nhiên, gồm 2%
  chuyến trễ 1–6 giờ. Khi chạy trực tiếp, chuyến trễ chưa có trong ES nên
  số đã công bố có thể thấp hơn lúc train tối đa khoảng 2%.
- Thời tiết lấy từ Open-Meteo trong `reference/weather_hourly` ở giờ trước
  giờ phát, thay cho METAR của ba trạm. Hệ thống không có METAR.
- Bỏ tín hiệu tương quan 4 vùng của lượt 13 và chuỗi phối 5 model. Giờ thứ
  nhất kém bản khóa 0,17 điểm trên phần chọn cấu hình. Hai horizon còn lại
  ngang bản khóa.
- Không dùng ước lượng giờ ra đời của chuyến từ lượt 29, mạng nơ-ron (lượt
  17–22) hay mô hình đếm (lượt 25–28).

Spark MLlib GBT (`make train-gbt`, lượt 1) đạt 18,27% so với 18,59% của
trung bình 4 tuần trên cùng khoảng 06–08/2023. LightGBM phục vụ vì sai số thấp hơn
khoảng 4,3 điểm và train trong khoảng 15 phút trên một máy. Đây là khác
biệt so với GBTRegressor trong đặc tả.

O8 chạy `--at 2023-09-02T10:00` trên ES dev ghi 789 dự báo với phiên bản
`20261215T113052`. Tổng dự báo ba giờ tới là 3.392, 3.935 và 4.565 chuyến.
Crawler ghi nhận 3.292, 3.922 và 4.260 chuyến.

