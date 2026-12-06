# Lệnh chạy dev stack trên 1 máy, chạy từ thư mục gốc. Lên cụm: đổi COMPOSE=...

SHELL := /bin/bash
COMPOSE ?= docker compose --env-file .env -f docker/compose.dev.yaml
PY ?= venv/bin/python
export PYTHONPATH := src

.PHONY: help up up-all down ps logs smoke lint test bronze silver gold publish

help:
	@grep -E '^[a-z-]+:.*?## ' $(MAKEFILE_LIST) | awk -F':.*?## ' '{printf "  %-10s %s\n", $$1, $$2}'

up: ## Bật Silo, Kafka, Elasticsearch, Kibana (+ tạo bucket, topic)
	$(COMPOSE) up -d --wait silo kafka elasticsearch kibana
	$(COMPOSE) up silo-init kafka-init

up-all: up ## Như `up` + Airflow
	$(COMPOSE) --profile orchestration up -d --build --wait airflow

down: ## Tắt tất cả (giữ volume dữ liệu)
	$(COMPOSE) --profile orchestration down

ps: ## Trạng thái service
	$(COMPOSE) --profile orchestration ps

logs: ## Xem log (S=<service> để lọc)
	$(COMPOSE) --profile orchestration logs -f $(S)

smoke: ## Kiểm tra Spark <-> Silo, Kafka; ES, Kibana
	$(PY) scripts/smoke_dev_stack.py

bronze: ## Nạp parquet lịch sử vào bronze (START=YYYY-MM để giới hạn)
	$(PY) -m taxi.jobs.upload_bronze $(if $(START),--start $(START))

silver: ## Bronze -> silver (B1); START/END=YYYY-MM, FORCE=1 để tính lại
	$(PY) -m taxi.jobs.b1_silver $(if $(START),--start $(START)) $(if $(END),--end $(END)) \
		$(if $(RUN_ID),--run-id $(RUN_ID)) $(if $(FORCE),--force)

gold: ## Silver -> gold batch views (B3); CUTOFF=ISO-8601, mặc định SIM_START
	$(PY) -m taxi.jobs.b3_gold $(if $(CUTOFF),--cutoff $(CUTOFF)) $(if $(RUN_ID),--run-id $(RUN_ID))

publish: ## Gold -> Elasticsearch + đổi alias (B4, O3); SINCE=auto|all|YYYY-MM-DD
	$(PY) -m taxi.jobs.b4_publish $(if $(SINCE),--since $(SINCE)) $(if $(RUN_ID),--run-id $(RUN_ID))

lint: ## ruff check + format
	venv/bin/ruff check . && venv/bin/ruff format --check .

test: ## Unit test
	venv/bin/pytest -q
