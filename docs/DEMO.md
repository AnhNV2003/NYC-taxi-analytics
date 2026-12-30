# Kịch bản demo (14:30, chừa 30 giây)

Câu chuyện: **hỗ trợ điều phối taxi New York**, gồm ba câu hỏi: nhu cầu đang ở đâu, sắp ở đâu, chuyến nào bất thường.
Kịch bản đã được hai reviewer độc lập rà soát. Nguyên tắc: chỉ làm live những thao tác không thể làm mất dữ liệu
và không tranh CPU. Phần còn lại chỉ nêu số đã đo.

Mọi lệnh chạy trên `host`, trong thư mục repo, qua `scripts/demo.sh <lệnh>`.

## 0. Chuẩn bị

**T−1 ngày**: tổng duyệt đủ 15 phút trên cụm, quay video dự phòng, chụp lại `docs/figures/dashboards/k*.png`.

**T−10 phút**: một lệnh bật cả cụm và chờ tới khi mọi thứ cần show đã có dữ liệu mới.

```bash
scripts/demo.sh up
```

`up` bật mọi vai trò trên 3 node (đang chạy thì giữ nguyên), giữ DAG `lambda_recompute` ở trạng thái pause, rồi
kiểm tra tới khi đủ: ES `green`, Kafka đủ ISR, API, Kibana, đồng hồ ảo đang chạy, stream đã xử lý micro-batch mới,
forecast đã phát Top 10 mới. Đo từ lúc tắt hết: **sẵn sàng sau 290 s**. Không cần chạy batch: cutoff của lần batch
gần nhất (2023-10-06 01:00) và dữ liệu realtime sau cutoff được giữ nguyên trong ES; đồng hồ ảo chạy tiếp từ chỗ
`demo.sh stop` đã dừng (hiện là 2023-10-07 23:03). Dữ liệu replay có tới hết 10/2023, ở 40× còn khoảng 16 giờ thật.

**T−30 phút**:

- [ ] `scripts/demo.sh check`: mọi vai trò `running`, ES `green`, ISR 3/3, đồng hồ ảo đang tăng, RAM còn dư.
- [ ] `scripts/demo.sh links`: mở các link Kibana đã đặt sẵn khung giờ (K2: bản đồ 3 giờ dataset, độ trễ 10 giờ dataset, K4: 3 giờ thật = 5 ngày dataset) và refresh 10 s. Cách đọc từng biểu đồ: [KIBANA_GUIDE.md](KIBANA_GUIDE.md).
- [ ] Tunnel: `ssh -N -L 5601:10.13.31.11:5601 -L 8010:127.0.0.1:8010 -L 8080:10.13.31.11:8080 host`.
- [ ] Mở sẵn tab: Kibana K0, K4, K2, K5, K3, K1, K6, K7; Airflow (graph `lambda_recompute`, `ml_forecast`); console cụm.
- [ ] Terminal trên host, đã `cd` vào repo.

**Sau demo**: `scripts/demo.sh stop`. Tắt simulator thì đồng hồ ảo dừng, lần sau bật lại chạy tiếp từ đó.

## 1. Kịch bản

| Thời gian | Thao tác | Nói (1 câu) | Yêu cầu đề bài |
|---|---|---|---|
| 0:00–0:45 | Slide Problem, Data | Điều phối taxi: nhu cầu đang ở đâu, sắp ở đâu, chuyến nào bất thường. 689 triệu chuyến 2016–2026; 80% lịch sử vào batch, 20% phát lại thành 4 nguồn sống. | P4 bài toán thực tế, P2 Volume |
| 0:45–2:00 | Slide Lambda, Cluster | Kafka 3 broker RF3. Batch là Spark trên Silo do Airflow lập lịch, speed là Structured Streaming, hai lớp dùng chung module làm sạch. ES alias ghép hai lớp tại `batch_cutoff`, không đếm trùng. | P1, P5 |
| 2:00–3:15 | Kibana **K0**, rồi `demo.sh raw` | 16 phiên bản schema, 4 định dạng. Đây là JSON lồng nhau (tiền tính bằng cent), XML qua SSE và CSV nén đang chảy vào Kafka. | P2 Variety, P3 |
| 3:15–4:45 | **K4**, rồi **K2** (refresh 10 s) | 4 crawler, bản ghi hỏng cài sẵn vào DLQ. Khoảng 56 chuyến/giây; số trên K2 đổi mỗi phút thật; độ trễ trung vị khoảng 5 s. | P1 collection và speed, P2 Velocity |
| 4:45–6:45 | Airflow `lambda_recompute` (run gần nhất), `demo.sh lambda`, **K5** | Trước cutoff phục vụ từ batch, sau cutoff từ realtime. Batch sửa phần lệch khoảng 1% do chuyến bị huỷ tới sau watermark 24 giờ; đó là lý do cần batch layer. | P1 batch, serving, query |
| 6:45–9:00 | **K3**, `demo.sh dispatch`, graph `ml_forecast` | Dự báo 1–3 giờ cho 263 zone. LightGBM WAPE 13,96% so với baseline 18,59% (MLlib GBT 18,27%); online trên cụm 15,6–15,7% ở những ngày đủ dữ liệu, baseline 25,1%; tuần 1–7/9 là 81,8% vì batch đầu chưa nạp lịch sử. Top 10 zone cần điều xe là quyết định; sai số thực tế vượt ngưỡng thì hệ thống cảnh báo và xin train lại. | P1 feedback loop, P4 ML |
| 9:00–10:30 | **K1**, **K6**, (**K7** 15 s) | Số chuyến tháng 8/2023 chỉ bằng 46% tháng 8/2019; 10% số zone chiếm 72% số chuyến. JFK 5 giờ sáng cuối tuần cho $2,74/phút (có khoảng tin cậy 95%). Gian lận phát hiện bằng luật, ngày bất thường bằng z-score. | P4 thống kê |
| 10:30–13:15 | `demo.sh fault-es`, sau đó `demo.sh fault-kafka` | ES mất 1 node: `yellow`, API và Kibana vẫn chạy, bật lại về `green` (đã đo 32 s). Kafka mất 1 broker: ISR 2 ≥ min ISR 2, producer vẫn ghi, bật lại đủ 3. CAP: cả hai ưu tiên nhất quán khi ghi (Kafka cần 2 ISR; ES mất đa số master thì từ chối ghi), nhưng ES vẫn cho đọc, dữ liệu có thể cũ. Mất 1 Spark worker đã đo: job vẫn xong 72/72 task. | Chịu lỗi, CAP |
| 13:15–14:00 | K4, panel đối soát C5 | Đối soát với đáp án: 0 thiếu, 0 thừa ở cả 4 nguồn. | Toàn vẹn dữ liệu |
| 14:00–14:30 | Slide Limitations | 3 VM trên 1 máy vật lý; P95 30,8 s khi batch tranh CPU (6–8 s khi không có batch); Silo là điểm lỗi đơn; WAPE chưa đạt 10%. | Trung thực |

Nếu bị cắt giờ, bỏ theo thứ tự: K7, panel C5 (chỉ nói số), `fault-kafka`.

**Vòng phản hồi, nói thẳng**: danh sách điều xe là quyết định, nhưng trong giả lập quyết định đó không làm thay đổi
nhu cầu. Vòng được khép bằng việc chấm sai số thực tế so với dự báo; khi sai số vượt ngưỡng thì cảnh báo và xin
train lại, model mới chỉ được dùng nếu tốt hơn model đang phục vụ. Nếu Airflow chưa có run nào chạy tới
`o6_trigger_retrain`, xem trước lý do rồi mới nói: DAG `ml_forecast` đang tạm dừng (service `forecast` chỉ cảnh báo),
hoặc WAPE đang dưới ngưỡng. Đừng nói vòng train lại tự động hoàn toàn khi chưa có run `ml_retrain` thành công trên cụm
(giới hạn RAM: `docs/README.md`, mục O6).

## 2. Không làm live

| Thao tác | Lý do |
|---|---|
| Tắt crawler | Myle/Helix chỉ giữ 1 giờ ảo (1,5 phút thật), dễ mất dữ liệu thật |
| Restart stream | Mất khoảng 3 phút |
| Trigger batch, tắt Spark worker khi batch đang chạy | Khoảng 1 giờ, ăn CPU, stream trễ; cụm chỉ còn 1 worker |
| `make reconcile` | Chậm; chỉ cho xem kết quả |
| Tắt ES node1 | Console và healthcheck gọi thẳng vào node1 |
| Tắt hai thành phần chồng nhau | Bật xong thành phần trước rồi mới tắt thành phần sau |

## 3. Dự phòng

| Sự cố | Xử lý |
|---|---|
| K2/K4 đứng yên | `demo.sh check`; nếu simulator đã hết dữ liệu: dùng ảnh và nói số đã đo |
| Kibana trống | Mở lại link từ `demo.sh links` (sai khung giờ) |
| Batch chạy giữa demo | Pause DAG; nếu stream đã chậm thì giải thích đó là batch tranh CPU (P95 30,8 s) |
| ES không về `green` sau 2 phút | Không tắt thêm gì, nói số đã đo (32 s) rồi chuyển phần |
| VM thiếu RAM | `scripts/cluster.sh down node3 forecast alerts` rồi demo tiếp |
| Mất mạng hoặc tunnel | Video tổng duyệt và ảnh `docs/figures/dashboards/k*.png` |

## 4. Câu hỏi hay gặp

1. **Feedback loop nằm ở đâu?** Dự báo → Top 10 điều xe → chấm sai số so với thực tế → `o6_drift_gate` → `ml_retrain`;
   model mới chỉ dùng khi tốt hơn model đang phục vụ. Trong giả lập, quyết định điều xe không tác động ngược lên nhu cầu.
2. **Vì sao Lambda mà không phải Kappa? Làm sao không đếm trùng?** Batch tính lại từ bronze bất biến nên sửa được
   lỗi logic và dữ liệu đến muộn. Alias lọc batch `< cutoff`, realtime `≥ cutoff`, đổi bằng một lệnh nguyên khối.
3. **Có exactly-once không? Mất broker có mất dữ liệu không?** Producer idempotent `acks=all`, RF3, min ISR 2;
   checkpoint Spark trên S3; ghi ES theo `trip_uid` và version nên ghi lại không nhân đôi. Kết quả tương đương
   exactly-once; đối soát C5 cho 0 thiếu / 0 thừa.
4. **3 VM trên 1 máy thì chịu lỗi có ý nghĩa gì? P95 30,8 s có còn là real-time?** Đây là chịu lỗi ở mức tiến trình
   và VM, chưa phải mức phần cứng; đổi `conf/cluster.yaml` là chạy được trên máy thật. P95 là 6–8 s khi không có
   batch, phần còn lại do tranh CPU.
5. **Dữ liệu giả lập thì 3V có thật không? Vì sao LightGBM thay vì MLlib?** Bản ghi là dữ liệu TLC thật, chỉ cách
   phát là giả lập, có lỗi cài sẵn và đáp án để đối soát. MLlib GBT 18,27% gần bằng baseline; LightGBM 13,96%;
   MLlib được giữ làm đối chứng.
