# Lệnh chạy dev stack trên 1 máy, chạy từ thư mục gốc. Lên cụm: đổi COMPOSE=...

SHELL := /bin/bash
COMPOSE ?= docker compose --env-file .env -f docker/compose.dev.yaml
ALL := --profile orchestration --profile sim --profile pipeline --profile cluster
PY ?= venv/bin/python
SPARK_CLUSTER_ENV ?= .env.spark
SPARK_COMPOSE ?= docker compose --env-file $(SPARK_CLUSTER_ENV) -f docker/compose.spark.yaml
export PYTHONPATH := src

.PHONY: help up up-all down ps logs smoke lint test bronze sim-build sim crawl stream reconcile external train train-gbt forecast handoff api fixtures sample demo health check-lambda

.PHONY: silver gold publish batch query recompute analytics policy earnings dashboards alerts alerts-live test-lambda eda features cluster-ui spark-up spark-worker spark-smoke spark-airflow

help:
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk -F':.*?## ' '{printf "  %-10s %s\n", $$1, $$2}'

up: ## Bật Silo, Kafka, Elasticsearch, Kibana (+ tạo bucket, topic)
	$(COMPOSE) up -d --wait silo kafka elasticsearch kibana
	$(COMPOSE) up silo-init kafka-init

demo: ## D1: dựng toàn bộ Lambda trên 1 máy theo thứ tự (xem docs/README.md)
	$(MAKE) up-all
	$(PY) src/download_reference_data.py
	$(PY) src/install_dataset.py
	$(MAKE) external
	$(MAKE) bronze
	$(MAKE) silver
	$(MAKE) gold
	$(MAKE) publish SINCE=all
	$(MAKE) handoff
	$(MAKE) features
	$(MAKE) train
	$(MAKE) sim-build
	$(MAKE) sim crawl stream api forecast alerts-live
	$(MAKE) dashboards
	$(MAKE) health

up-all: up ## Như `up` + Airflow
	$(COMPOSE) --profile orchestration up -d --build --wait airflow

down: ## Tắt tất cả (giữ volume dữ liệu)
	$(COMPOSE) $(ALL) down

ps: ## Trạng thái service
	$(COMPOSE) $(ALL) ps

logs: ## Xem log (S=<service> để lọc)
	$(COMPOSE) $(ALL) logs -f $(S)

smoke: ## Kiểm tra Spark <-> Silo, Kafka; ES, Kibana
	$(PY) scripts/smoke_dev_stack.py

bronze: ## Nạp parquet lịch sử vào bronze (START=YYYY-MM để giới hạn)
	$(PY) -m taxi.jobs.upload_bronze $(if $(START),--start $(START))

sim-build: ## G0: materialize kho nguồn giả lập + ground truth (dataset/sim_store)
	$(PY) -m simulator.build

sim: ## Bật simulator (G1-G4) ở cổng 8000; SIM_CLOCK_START=... để bắt đầu ở mốc khác
	$(COMPOSE) --profile sim up -d --build --wait simulator

crawl: ## Bật crawler C1-C4 (simulator -> Kafka raw.*)
	$(COMPOSE) --profile pipeline up -d --build crawler

stream: ## Bật speed layer S2 + S4 (Kafka -> ES realtime-*, raw -> bronze/crawl)
	$(COMPOSE) --profile pipeline up -d --build stream

reconcile: ## C5: đối soát crawl với ground truth (FROM=kafka|bronze, UNTIL=<giờ ảo ISO>)
	$(PY) -m taxi.jobs.c5_reconcile $(if $(FROM),--from $(FROM)) $(if $(UNTIL),--until $(UNTIL))

external: ## X1 + X2: thời tiết, ngày lễ, taxi zone (GeoJSON, tâm zone, ES `zones`)
	$(PY) -m taxi.jobs.x1_external
	$(PY) -m taxi.jobs.x2_zones

train: ## Train A2, lưu registry, promote nếu hơn baseline (MODEL=lightgbm|baseline|module:Class, UNTIL=2023-09-01)
	$(PY) -m taxi.jobs.ml_train --model $(or $(MODEL),lightgbm) --until $(or $(UNTIL),2023-09-01)

train-gbt: ## Train thử A2 từ DC7, so với baseline (OUTPUT=<thư mục mới>, START=YYYY-MM-DD)
	$(if $(OUTPUT),,$(error Cần đặt OUTPUT thành đường dẫn thư mục mới))
	SPARK_MASTER='local[4]' SPARK_DRIVER_MEMORY=7g $(PY) -m taxi.jobs.ml_train_gbt \
		--output "$(OUTPUT)" $(if $(START),--train-start "$(START)")

forecast: ## Bật vòng ML theo giờ ảo (O8 dự báo, A4 top-10 điều xe, O6 chấm điểm)
	$(COMPOSE) --profile pipeline up -d --build forecast

handoff: ## O4: đổi alias hợp nhất zone-demand tại batch_cutoff mới nhất + ghi lambda-state
	$(PY) -m serving.handoff

api: ## O5: query API hợp nhất ở http://localhost:8001/docs
	$(COMPOSE) --profile pipeline up -d --build api

sample: ## R5: dữ liệu mẫu dataset/sample/ (3 tháng lịch sử, 1 tuần giả lập, 1 file mỗi schema)
	$(PY) -m taxi.make_sample

fixtures: ## Sinh payload mẫu của các nguồn cho test adapter
	$(PY) scripts/make_source_fixtures.py

silver: ## Bronze -> silver (B1); START/END=YYYY-MM, FORCE=1 để tính lại
	$(PY) -m taxi.jobs.b1_silver $(if $(START),--start $(START)) $(if $(END),--end $(END)) \
		$(if $(RUN_ID),--run-id $(RUN_ID)) $(if $(FORCE),--force)

gold: ## Silver -> gold batch views (B3); CUTOFF=ISO-8601, mặc định SIM_START
	$(PY) -m taxi.jobs.b3_gold $(if $(CUTOFF),--cutoff $(CUTOFF)) $(if $(RUN_ID),--run-id $(RUN_ID))

publish: ## Gold -> Elasticsearch + đổi alias (B4, O3); SINCE=auto|all|YYYY-MM-DD
	$(PY) -m taxi.jobs.b4_publish $(if $(SINCE),--since $(SINCE)) $(if $(RUN_ID),--run-id $(RUN_ID))

batch: ## Chạy batch theo thứ tự và cập nhật alias query
	$(MAKE) silver
	$(MAKE) gold
	$(MAKE) publish
	$(MAKE) handoff

query: ## Thử truy vấn Spark SQL trên gold
	$(PY) -m taxi.jobs.query_sql $(if $(SQL_FILE),--file "$(SQL_FILE)") $(if $(TABLE),--table "$(TABLE)")

recompute: ## Kích hoạt DAG lambda_recompute
	$(COMPOSE) --profile orchestration exec -T airflow airflow dags trigger lambda_recompute $(if $(CUTOFF),--conf '{"cutoff":"$(CUTOFF)"}')

eda: ## EDA E1-E6 vào gold/eda/* + ES (START/END=YYYY-MM, FORCE=1 để quét lại)
	$(PY) -m taxi.eda.profile --start $(or $(START),2016-01) --end $(or $(END),2026-09) --publish
	$(PY) -m taxi.eda.scan --start $(or $(START),2016-01) --end $(or $(END),2026-09) $(if $(FORCE),--force)
	$(PY) -m taxi.eda.summarize --publish

features: ## Ghi dataset dự báo có version lên Silo (START/END là ngày New York)
	$(PY) -m taxi.jobs.dc7_demand $(if $(START),--start $(START)) $(if $(END),--end $(END))

analytics: ## Tạo A1/A5 và publish vào Elasticsearch (START/END là ngày New York)
	$(PY) -m taxi.jobs.a1_trend --start $(START) --end $(END) --publish
	$(PY) -m taxi.jobs.a5_anomalies --start $(START) --end $(END) --publish

policy: ## A7: DiD phụ phí congestion 2019 và phí CBD 2025, publish analytics-policy
	$(PY) -m taxi.jobs.a7_policy --publish

earnings: ## A9: $/phút có khách + khoảng tin cậy bootstrap, publish analytics-earnings
	$(PY) -m taxi.jobs.a9_earnings --publish

alerts: ## Chạy phát hiện bất thường S3 (START/END là mốc giờ New York)
	$(PY) -m taxi.jobs.s3_alerts --start $(START) --end $(END)

alerts-live: ## Bật S3 theo giờ ảo
	$(COMPOSE) --profile pipeline up -d alerts

dashboards: ## Import các dashboard và data view Kibana
	$(PY) scripts/kibana_sync.py import

check-lambda: ## Kiểm tra alias và API quanh batch_cutoff của stack đang chạy
	$(PY) scripts/verify_lambda.py

test-lambda: ## O7: test end-to-end Lambda trên stack riêng (~20 phút, ARGS=--keep để giữ lại)
	$(PY) scripts/test_lambda.py $(ARGS)

health: ## D1: kiểm tra từng thành phần (ES, Kafka, Silo, Airflow, simulator, crawler, stream, ML)
	$(PY) scripts/healthcheck.py $(ARGS)

lint: ## ruff check + format
	venv/bin/ruff check . && venv/bin/ruff format --check .

test: ## Unit test
	venv/bin/pytest -q

cluster-ui: ## Bật web quản lý cụm tĩnh (conf/cluster.yaml)
	$(COMPOSE) --profile cluster up -d --build --wait cluster-ui


spark-up: ## Bật Spark master và worker dự phòng
	$(SPARK_COMPOSE) --profile master --profile worker up -d master
	$(SPARK_COMPOSE) --profile worker up -d worker

spark-worker: ## Đưa worker trên máy hiện tại vào cụm Spark
	$(SPARK_COMPOSE) --profile worker up -d worker

spark-smoke: ## Thử Spark Standalone: STAGE=join|drain|loss hoặc MONTH=YYYY-MM
	$(SPARK_COMPOSE) --profile driver run --rm -T --interactive=false driver python scripts/smoke_spark_cluster.py \
		$(if $(MONTH),--month $(MONTH),--stage $(or $(STAGE),join))

spark-airflow: ## Bật Airflow trên master với B1/B3 dùng Spark Standalone
	$(COMPOSE) --env-file "$(SPARK_CLUSTER_ENV)" -f docker/compose.airflow-spark.yaml \
		--profile orchestration up -d --wait airflow

.PHONY: eda-report
eda-report: ## E1–E7 (START/SPLIT/END=YYYY-MM, EDA_LOCAL=1 để chạy ngoại tuyến)
	$(PY) -m taxi.eda.report $(if $(START),--start $(START)) $(if $(SPLIT),--split $(SPLIT)) $(if $(END),--end $(END)) $(if $(filter 1,$(EDA_LOCAL)),--local,--publish)

.PHONY: sample-tv1
sample-tv1: ## Tạo bộ mẫu R5 (OFFLINE=1 để không tải thêm)
	$(PY) -X utf8 -m taxi.sample_variants $(if $(filter 1,$(OFFLINE)),--offline)
