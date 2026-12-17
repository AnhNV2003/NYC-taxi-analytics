"""Tên cột gốc TLC -> tên chuẩn. Thuần Python để simulator, crawler dùng mà không cần Spark."""

from __future__ import annotations

RAW_TO_CANONICAL = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "RatecodeID": "ratecode_id",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "airport_fee": "airport_fee",
    "cbd_congestion_fee": "cbd_congestion_fee",
    "request_source": "request_source",
}

MONEY_COLUMNS = [
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
]


def canonical_name(raw: str) -> str | None:
    """Tên chuẩn của cột gốc (không phân biệt hoa thường: `Airport_fee` -> `airport_fee`)."""
    lower = {k.lower(): v for k, v in RAW_TO_CANONICAL.items()}
    return lower.get(raw.lower())


def make_trip_uid(period: str, row: int) -> str:
    """`trip_uid` = tháng của file + vị trí dòng (0-based); dùng chung cho batch và simulator."""
    return f"{period.replace('-', '')}-{row:09d}"


# Zone không xác định / ngoài NYC: không vào view nhu cầu (batch và speed)
UNKNOWN_ZONES = (264, 265)
