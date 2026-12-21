import json
from pathlib import Path
from unittest.mock import Mock, call

import pytest

from taxi.jobs.query_sql import register_tables
from taxi.storage import s3a


def test_unknown_table_before_read():
    spark = Mock()
    with pytest.raises(ValueError, match="unknown"):
        register_tables(spark, ["daily_kpi", "unknown"])
    spark.read.parquet.assert_not_called()


def test_silo_tables():
    spark = Mock()
    register_tables(spark, ["trips_clean", "daily_kpi"])
    assert spark.read.parquet.call_args_list == [
        call(s3a("silver/trips_clean")),
        call(s3a("gold/daily_kpi")),
    ]
    view = spark.read.parquet.return_value.createOrReplaceTempView
    assert view.call_args_list == [call("trips_clean"), call("daily_kpi")]


def test_local_tables(tmp_path):
    spark = Mock()
    register_tables(spark, ["monthly_trend"], tmp_path)
    spark.read.parquet.assert_called_once_with((tmp_path / "gold/monthly_trend").as_uri())


def test_notebook_queries():
    path = Path(__file__).resolve().parents[1] / "notebooks/sql/V2.ipynb"
    cells = json.loads(path.read_text(encoding="utf8"))["cells"]
    code = [c for c in cells if c["cell_type"] == "code"]
    assert len(code[1:]) == 15
    for cell in code:
        compile("".join(cell["source"]), str(path), "exec")
        assert not any(out["output_type"] == "error" for out in cell["outputs"])
