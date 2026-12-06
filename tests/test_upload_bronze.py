from taxi.jobs.upload_bronze import months
from taxi.storage import historical_key, s3a


def test_months_range():
    assert months("2016-01-01", "2016-04") == ["2016-01", "2016-02", "2016-03"]
    assert months("2022-11", "2023-02") == ["2022-11", "2022-12", "2023-01"]
    assert len(months("2016-01", "2023-09")) == 92


def test_layout():
    assert historical_key("2023-08").endswith(
        "bronze/historical/year=2023/month=08/yellow_tripdata_2023-08.parquet"
    )
    assert s3a("silver/trips_clean/").endswith("/silver/trips_clean")
