import json
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from taxi.eda import k0


def test_schema_return(tmp_path):
    for month, name in enumerate(["a", "a", "b", "a"], 1):
        path = tmp_path / f"yellow_tripdata_2023-{month:02}.parquet"
        pq.write_table(pa.table({name: [1]}), path)
    phases = list(k0.schema_timeline(tmp_path))
    assert [d["month"][5:7] for d in phases] == ["01", "03", "04"]
    assert phases[0]["detail"] == phases[2]["detail"] != phases[1]["detail"]


def test_simulation_boundary(tmp_path):
    config = SimpleNamespace(
        start=date(2023, 9, 1), speedup=60, vendor_source={1: "cmt", 2: "curb", 6: "mh"}.get
    )
    for month in ("08", "09"):
        path = tmp_path / f"yellow_tripdata_2023-{month}.parquet"
        table = pa.table({"VendorID": [1, 2, 2, 6], "fare_amount": [1, 2, None, 4]})
        pq.write_table(table, path, write_statistics=False)
        docs = list(k0.volume(path, config))
        assert next(d["value"] for d in docs if d["label"] == "fare_amount") == 0.25
        targets = [d["value"] for d in docs if d["kind"] == "target"]
        if month == "08":
            assert not targets
        else:
            assert targets == pytest.approx([3 * 60 / (30 * 86400)])
            assert sum(d["value"] for d in docs if d["kind"] == "mix") == 4


def test_saved_objects():
    docs = [
        json.loads(s)
        for s in (Path(__file__).resolve().parents[1] / "kibana/tv1-k0.ndjson")
        .read_text(encoding="utf8")
        .splitlines()
    ]
    assert len(docs) == 15
    objects = {d["id"]: d for d in docs}
    refs = objects["nyc-taxi-k0"]["references"]
    assert len(refs) == 13
    assert all(ref["id"] in objects for ref in refs)
    assert objects["nyc-taxi-taxi-k0-eda"]["attributes"]["title"] == k0.INDEX
