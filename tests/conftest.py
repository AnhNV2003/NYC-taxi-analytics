from __future__ import annotations

import pytest


@pytest.fixture(scope="session")
def spark():
    from spark_session import build_spark_session

    session = build_spark_session(
        "tests",
        master="local[2]",
        packages=None,
        extra_configs={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
