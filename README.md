# NYC Taxi Analytics

Big Data final project: a Lambda architecture (batch layer + speed layer) on the NYC TLC yellow taxi
trip records, 2016-01 → latest published month (~689M trips, ~9.7 GB parquet).

- **Batch layer**: the historical 80% (2016-01 → 2023-08) is stored in an S3 data lake (Silo) and
  processed with Spark into cleaned (silver) and aggregated (gold) data.
- **Speed layer**: the newest 20% (2023-09 →) is served by simulated live sources (REST API, CSV file
  drop, SSE push, HTML portal) and crawled continuously into Kafka, then processed with Spark
  Structured Streaming.
- **Serving, query, analytics**: Elasticsearch, Spark SQL, Kibana dashboards, Spark MLlib, orchestrated
  with Apache Airflow.

## Documentation

| File | Content |
|---|---|
| [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md) | Requirements, scope, features, dependencies and critical path |
| [`docs/ASSIGNMENTS.md`](docs/ASSIGNMENTS.md) | Per-member task cards (steps, inputs, outputs, done criteria) |
| [`docs/DATA_INSIGHTS.md`](docs/DATA_INSIGHTS.md) | Data exploration findings (EDA v1) |
| [`docs/README.md`](docs/README.md) | Environment setup and how to run the dev stack |

## Quick start (single machine)

```bash
python3 -m venv venv && venv/bin/pip install -r requirements-dev.txt
cp .env.example .env     # then set the passwords
make up                  # Silo, Kafka, Elasticsearch, Kibana (+ bucket and topics)
make smoke               # Spark <-> Silo and Kafka, ES, Kibana
make up-all              # + Airflow
```

## Development

- `make lint` and `make test` must pass (ruff with PEP 8 rules, pytest).
- Branch from `main` (`feat/…`, `fix/…`, `refactor/…`, `docs/…`), use Conventional Commits, and
  merge through a pull request; `main` is protected.
