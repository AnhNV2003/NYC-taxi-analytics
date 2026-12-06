# NYC Taxi Analytics

Big Data final project: a Lambda architecture (batch layer + speed layer) on the NYC TLC yellow taxi
trip records, 2016-01 → latest published month (~689M trips, ~9.7 GB parquet).

- **Batch layer**: the historical 80% (2016-01 → 2023-08) is stored in MinIO and processed with Spark
  into cleaned (silver) and aggregated (gold) data.
- **Speed layer**: the newest 20% (2023-09 →) is served by simulated live sources (REST API, CSV file
  drop, SSE push, HTML portal) and crawled continuously into Kafka, then processed with Spark
  Structured Streaming.
- **Serving, query, analytics**: Elasticsearch, Spark SQL, Kibana dashboards, Spark MLlib (demand
  forecasting, dispatch recommendation, fraud detection), orchestrated with Apache Airflow.

## Documentation

| File | Content |
|---|---|
| [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md) | Requirements, scope, features, dependencies and critical path |
| [`docs/ASSIGNMENTS.md`](docs/ASSIGNMENTS.md) | Per-member task cards (steps, inputs, outputs, done criteria) |
| [`docs/DATA_INSIGHTS.md`](docs/DATA_INSIGHTS.md) | Data exploration findings (EDA v1) |
| [`docs/README.md`](docs/README.md) | Environment setup and the scripts available today |

## Status

The requirements are fixed and implementation is starting. The code in `src/` comes from an earlier
benchmark project: the infrastructure parts (Spark session, configuration, dataset download, MinIO
upload) are reused; the benchmark scripts and notebooks are legacy and will be replaced or removed
(feature L1). See [`docs/README.md`](docs/README.md#code-hiện-có).

## Quick start

```bash
python3.12 -m venv venv
venv/bin/pip install -r requirements-dev.txt
cp .env.example .env   # then edit hosts and credentials
```

## Development

- Lint and format: `venv/bin/ruff check . && venv/bin/ruff format .`
- Branch from `main` (`feat/…`, `fix/…`, `refactor/…`, `docs/…`), use Conventional Commits, and
  merge through a pull request; `main` is protected.
