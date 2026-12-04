# NYC Taxi Analytics

Distributed query optimization on columnar storage, using Apache Spark and MinIO on the
NYC Yellow Taxi trip records (treated as large-scale GPS trajectory data).

The codebase starts from the legacy `bigdata-spark-query-optimization` project: format
(Parquet/ORC/Avro), partitioning, bucketing and join-skew benchmarks.

## Quick start

```bash
python3.12 -m venv venv
venv/bin/pip install -r requirements-dev.txt
cp .env.example .env   # then edit hosts and credentials
```

Full setup, pipeline and notebook order: [`docs/README.md`](docs/README.md).
Project requirements and feature roadmap: [`docs/REQUIREMENTS.md`](docs/REQUIREMENTS.md).
Data exploration findings (EDA v1): [`docs/DATA_INSIGHTS.md`](docs/DATA_INSIGHTS.md).
Per-member task breakdown: [`docs/ASSIGNMENTS.md`](docs/ASSIGNMENTS.md).

## Layout

| Path | Content |
|---|---|
| `src/` | Pipeline scripts: download, upload to MinIO, dataset preparation, benchmark runner |
| `notebooks/` | Exploration and benchmark visualization notebooks |
| `docs/` | Project brief, architecture, data dictionary, benchmark protocol, results |
| `docker/` | Docker Compose files for the Spark standalone cluster and MinIO (run from the repo root with `--env-file .env`) |
| `results/` | Benchmark CSV output (git-ignored) |

## Development

- Lint and format: `venv/bin/ruff check . && venv/bin/ruff format .`
- Branch from `main` (`feat/…`, `fix/…`, `refactor/…`), use Conventional Commits, and merge
  through a pull request; `main` is protected.
