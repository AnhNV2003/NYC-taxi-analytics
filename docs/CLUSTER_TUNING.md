# Nhật ký vận hành cụm: đưa pipeline vào VM 6 GB

Ghi lại một bước phát triển của dự án: sau khi giảm tài nguyên 3 VM để máy chủ còn dư
(18–19/12/2026), batch `lambda_recompute` liên tục lỗi vì thiếu RAM. Mỗi mục dưới đây gồm
hiện tượng, số đo, nguyên nhân gốc (có dẫn tài liệu chính thức) và cách sửa.

## 1. Bối cảnh

| | Trước | Sau |
|---|---|---|
| VM | 5 vCPU, RAM 9 / 8 / 8 GB | 4 vCPU, RAM 7 / 6 / 6 GB (node1 / node2 / node3) |
| Máy chủ | 16 core, 30 GB, bị swap khi 3 VM dùng 25 GB | còn 4 vCPU cho máy chủ |
| Spark worker | node2 (2 GB) và node3 (3 GB) | chỉ node3 (1280 MB), 1 executor 1 core |
| Batch | 21–27 phút, nạp ES 14,5–19 phút | 58 phút, nạp ES 36 phút (mục 4); 2 luồng bulk: 43 phút, nạp ES 16 phút (mục 5) |

## 2. Các lỗi và cách sửa

| # | Hiện tượng (số đo) | Nguyên nhân gốc | Sửa |
|---|---|---|---|
| 1 | Kernel OOM trên node2, node3: Java bị giết, ES node2 và stream khởi động lại, batch lỗi ở `b1` | Tổng bộ nhớ thực của các container vượt RAM VM: executor 1,5 GB + ES heap 1,5 GB trên node3 6 GB. Kernel giết tiến trình bất kỳ | Đặt `mem_limit` cho **mọi** container theo RSS đo được; vượt trần thì chỉ container đó bị giết |
| 2 | Executor bị giết `exit 137` trong container worker 2,5 GB, `anon-rss` 1,7 GB | Executor 2 core → 2 tiến trình Python; Spark không tính bộ nhớ Python vào executor | `spark.executor.memoryOverhead` 384m, executor 1 core |
| 3 | `MemoryError` trong `_parse_batches` (pyarrow) | Batch Arrow mặc định 10.000 dòng (`spark.sql.execution.arrow.maxRecordsPerBatch`), mỗi dòng raw là 1 trang tới 500 chuyến → tới 5 triệu chuyến trong một batch Python | `maxRecordsPerBatch = 64` trong `spark_session.py` |
| 4 | Vẫn `MemoryError` dù RAM thật còn trống | `spark.executor.pyspark.memory` được PySpark áp bằng `resource.RLIMIT_AS` (bộ nhớ **ảo**, `setup_memory_limits` trong `worker.py`); pyarrow giữ nhiều bộ nhớ ảo | Bỏ `pyspark.memory`; Python được giới hạn bằng trần container |
| 5 | Kibana chết lúc khởi động: `JavaScript heap out of memory` | Đã ép `--max-old-space-size=640`. Kibana 9.4+ trong container tự đặt heap Node bằng 75% trần container | Bỏ ép heap, trần container 1200 MB |
| 6 | Forecast bị cgroup giết ở trần 512 và 768 MB | Đỉnh ~780 MB lúc nạp lịch sử, chạy ổn định ~350 MB | Trần 1200 MB |
| 7 | Disk node2 100%: stream khởi động lại 1.240 lần, Kafka node2 290 lần | Stream bị OOM; mỗi lần khởi động Spark chép jar ~600 MB vào `/tmp/spark-*`, chỉ dọn khi JVM tắt êm. Lớp ghi container giữ qua các lần restart: **23,4 GB** | Tạo lại container (disk 100% → 47%); lệnh khởi động `rm -rf /tmp/spark-*` trước khi chạy |
| 8 | spark-submit bị giết `-9` mỗi lần batch, cgroup Airflow `oom_kill` | LocalExecutor tạo sẵn đúng `[core] parallelism` worker, mặc định **32**, mỗi worker 130–145 MB | `AIRFLOW__CORE__PARALLELISM=4` (DAG chạy task nối tiếp) |
| 9 | Driver vẫn bị giết ở bước `dc6`, cgroup Airflow chạm trần 2,4 GB (`memory.max` 12.821 lần) | Các tiến trình Airflow ~1,4–1,9 GB + driver Spark ~1 GB. Spark standalone không chạy driver Python ở cluster mode (`SparkSubmit`: "Cluster deploy mode is currently not supported for python applications on standalone clusters") nên driver phải nằm trong container Airflow | Trần Airflow 3 GB, driver 768m; đỉnh đo được **2.869 MB** |
| 10 | Stream bị cgroup giết, JVM 1,48 GB trong trần 1,9 GB | `maxOffsetsPerTrigger` 300 message × tới 500 chuyến/message → micro-batch tới 150.000 chuyến khi đuổi theo backlog | `maxOffsetsPerTrigger` 100 (ở 40× chỉ có 10–20 trang/phút), driver 768m |
| 11 | Run đứng yên 17 phút sau `b1` | DAG bị pause thì scheduler không chạy tiếp task của run đang dở | Chỉ pause sau khi run xong |
| 12 | Build dữ liệu replay tháng 10/2023 bị cgroup giết ở trần 1,9 GB rồi 2,4 GB | `load_period` nạp cả tháng (3,5 triệu chuyến) vào pandas rồi mới lọc; `build_period` cần ~2,5 GB cho nửa tháng | Lọc trên Arrow trước khi sang pandas, `trip_uid` giữ theo vị trí dòng trong file gốc; build nối từng tuần (5 lần, mỗi lần vài giây) |
| 13 | Simulator bị cgroup giết ở trần 300 MB khi replay tháng 10 | Cache 8 ngày × (curb ~25 MB + cmt ~9 MB) + nền ~120 MB ≈ 390 MB; cuối tháng 9 có ngày gần trống nên trước đó chưa lộ | Cache 4 ngày (đủ retention 72h của curb), trần 400 MB |
| 14 | Stream bị cgroup giết ở trần 1,9 GB (12:09, 12:15 lúc 200×; 12:40 lúc 40×) | Spark REST `/executors`: heap 763/768 MB (đầy), off-heap 349 MB, JVM RSS 1,49 GB; cộng 3 tiến trình Python ~430 MB = ~1,92 GB, vượt trần ngay cả khi chạy ổn định | Trần 2.300 MB. Stream chạy lại từ checkpoint, không mất dữ liệu. Về sau: state store RocksDB (Spark docs) để đưa state ra khỏi heap |
| 15 | Kafka node3 `unhealthy`, healthcheck quá 10 s dù ISR đủ | anon 622 MB trong trần 700 MB: page cache bị ép còn ~20 MB, JVM của healthcheck (heap 64m) đẩy cgroup chạm trần | Trần Kafka 900m cả 3 node, tạo lại lần lượt node3, node2, chờ ISR đủ sau mỗi node |

Tổng các trần trên node1 (7.356 MB) và node2 (6.700 MB) vượt RAM VM: trần đặt theo đỉnh của từng
container, các đỉnh không xảy ra cùng lúc. Lúc batch, node1 đo được đỉnh khoảng 6,4 GB.

Ghi chú: Airflow dùng SQLite làm metadata DB nên thỉnh thoảng báo `database is locked`
khi heartbeat; tài liệu Airflow chỉ khuyên SQLite cho môi trường dev. Chưa thấy ảnh hưởng đến task.

## 3. Ngân sách RAM sau khi sửa

Trần container (`conf/cluster.yaml`) và mức dùng đo bằng `docker stats` khi không có batch.

| Node (RAM VM) | Container: trần / đang dùng |
|---|---|
| node1 (6.926 MB) | Airflow 3 GB / 1,36 GB (đỉnh khi batch 2.869 MB), ES 1,8 GB / 1,43 GB (heap 900m), Kibana 1,2 GB / 1,0 GB, Kafka 900m / 0,63 GB, Spark master 384m / 0,19 GB, Fluent Bit 128m / 0,02–0,04 GB |
| node2 (5.918 MB) | Stream 2,3 GB / 1,7 GB, ES 1,8 GB / 1,48 GB (heap 900m), Forecast 1,2 GB / 0,37 GB, Kafka 900m / 0,52 GB, Alerts 300m / 0,12 GB, API 200m / 0,06 GB |
| node3 (5.918 MB) | Spark worker 2,3 GB / 0,36 GB (executor 1g + overhead 384m khi batch), ES 2 GB / 1,79 GB (heap 1g), Kafka 900m / 0,60 GB, Simulator 400m / 0,15 GB, Crawler 160m / 0,08 GB |

`free -m` khi không có batch: node1 5.110 / 6.926 MB, node2 3.891 / 5.918 MB, node3 3.237 / 5.918 MB.
Heap ES giữ ≤ 50% trần container theo khuyến nghị của Elastic.

Kafka: trần 900 MB cả 3 node (mục 15).

## 4. Kết quả: batch chạy trọn sau khi sửa

Run `scheduled__2026-12-19T03:07`, cutoff mới `2023-10-04T00:00-04:00`, không có OOM ở cả 3 node.

| Bước | Thời gian |
|---|---:|
| `b1_bronze_to_silver` | 3,4 phút |
| `dc6_dq_gates` (gồm đối soát C5) | 3,5 phút |
| `b3_batch_views` | 13,3 phút |
| `o3_swap_views` (nạp ES + đổi alias) | 36,0 phút |
| `o4_handoff`, `o6_evaluate_model`, `prune_views` | 1,5 phút |
| **Tổng** | **57,7 phút** |

Run thứ hai (`scheduled__2026-12-19T06:21`, cutoff `2023-10-06T01:00-04:00`, stream đang đuổi dữ liệu): b1 4,6 phút,
dc6 4,2, b3 13,5, nạp ES 41,6, còn lại 2,0; tổng **66 phút**, cũng không có OOM.

Index lớn nhất: `zone_hourly_demand` 12.420.497 doc (4,4 GB), `od_daily` 24.616.374 doc (3,1 GB).

## 5. Nạp ES bằng 2 luồng bulk

Bước nạp ES chậm gấp đôi trước vì chỉ còn **1 luồng gửi bulk** (executor 1 core; publish chia
`coalesce(4)` partition nhưng chạy lần lượt). Theo tài liệu Elastic "Tune for indexing speed",
một luồng gửi bulk khó dùng hết khả năng ghi của cụm; nên tăng số luồng tới khi CPU hoặc I/O
bão hoà. Theo "Size your shards", mỗi shard nên 10–50 GB, nên index 3–4 GB giữ **1 shard**.

Đã làm: `BATCH_SPARK_PUBLISH_CORES: 2` (`conf/cluster.yaml`), chỉ bước publish dùng 2 core; các bước khác giữ 1 core
vì tốn RAM. Đối chứng ngày 23/12, cùng dữ liệu gold, cụm rảnh, index tạm không replica:

| View | Số doc | 1 luồng | 2 luồng |
|---|---:|---:|---:|
| `zone_hourly_demand` | 12.440.902 | 9,32 phút | 5,96 phút |
| `od_daily` | 24.652.724 | 14,62 phút | 9,27 phút |
| **Tổng** | 37.093.626 | **23,9 phút** | **15,2 phút** (nhanh hơn 1,57 lần) |

Cả DAG với 2 luồng (21/12, simulator tắt): b1 4,9, dc6 5,8, b3 15,6, nạp ES 16,1, tổng **42,6 phút**; worker đỉnh
1,61/2,25 GiB khi nạp, không OOM. Không so thẳng với 58 và 66 phút ở mục 4 vì hai lần đó stream đang chạy.

**RocksDB state store: không làm.** State khử trùng của stream chỉ khoảng 3,4 MB (8 partition, snapshot mới nhất),
nên chuyển state ra ngoài JVM không giảm được RAM đáng kể. Tài liệu Spark đã đọc không nói có đổi provider trên
checkpoint đang có được không.

## Tài liệu tham khảo

- Elastic, [JVM settings](https://www.elastic.co/docs/reference/elasticsearch/jvm-settings): heap ≤ 50% bộ nhớ khả dụng.
- Elastic, [Kibana configure memory](https://www.elastic.co/docs/deploy-manage/production-guidance/kibana-configure-memory): heap Node 75% bộ nhớ container (9.4+).
- Elastic, [Tune for indexing speed](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/indexing-speed), [Size your shards](https://www.elastic.co/docs/deploy-manage/production-guidance/optimize-performance/size-shards).
- Spark, [Configuration](https://spark.apache.org/docs/latest/configuration.html) (`spark.executor.pyspark.memory`, `spark.executor.memoryOverhead`), [PySpark Arrow](https://spark.apache.org/docs/latest/api/python/tutorial/sql/arrow_pandas.html) (`maxRecordsPerBatch`), [Standalone](https://spark.apache.org/docs/latest/spark-standalone.html).
- Airflow, [LocalExecutor](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/executor/local.html): số worker bằng `parallelism`, mặc định 32.
