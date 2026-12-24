import hashlib

import pytest
from pyarrow import fs

from taxi.jobs import upload_bronze as bronze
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


@pytest.fixture
def storage(tmp_path, monkeypatch):
    monkeypatch.setattr(bronze, "DATASET_DIR", tmp_path / "source")
    monkeypatch.setattr(bronze, "HISTORICAL_START", "2016-01-01")
    monkeypatch.setattr(bronze, "SIM_START", "2023-09-01")
    src = bronze.DATASET_DIR / "2023/08/yellow_tripdata_2023-08.parquet"
    dst = tmp_path / "silo" / historical_key("2023-08")
    src.parent.mkdir(parents=True)
    dst.parent.mkdir(parents=True)
    src.write_bytes(b"original")
    store = fs.SubTreeFileSystem(str(tmp_path / "silo"), fs.LocalFileSystem())
    return store, src, dst


def test_upload_and_skip_verified(storage, monkeypatch):
    store, src, dst = storage
    assert bronze.upload(["2023-08"], store) == (1, 0)
    assert dst.read_bytes() == src.read_bytes()
    assert (
        bronze.sha256(store, historical_key("2023-08")) == hashlib.sha256(b"original").hexdigest()
    )
    monkeypatch.setattr(fs, "copy_files", lambda *a, **kw: pytest.fail("Ghi đè Bronze"))
    monkeypatch.setattr(bronze, "sha256", lambda *_: pytest.fail("Băm lại file đã có"))
    assert bronze.upload(["2023-08"], store) == (0, 1)


@pytest.mark.parametrize(("data", "error"), [(b"x", "kích thước"), (b"modified", "SHA-256")])
def test_existing_file_mismatch(storage, data, error):
    store, _, dst = storage
    dst.write_bytes(data)
    with pytest.raises(RuntimeError, match=error):
        bronze.upload(["2023-08"], store, verify_all=error == "SHA-256")
    assert dst.read_bytes() == data


def test_corruption_during_upload(storage, monkeypatch):
    store, _, dst = storage
    monkeypatch.setattr(fs, "copy_files", lambda *a, **kw: dst.write_bytes(b"modified"))
    with pytest.raises(RuntimeError, match="SHA-256"):
        bronze.upload(["2023-08"], store)


def test_missing_source(storage):
    store, _, _ = storage
    with pytest.raises(FileNotFoundError):
        bronze.upload(["2023-07"], store)


def test_reject_simulation_before_writing(storage):
    store, _, dst = storage
    with pytest.raises(ValueError, match="SIM_START"):
        bronze.upload(["2023-08", "2023-09"], store)
    assert not dst.exists()
