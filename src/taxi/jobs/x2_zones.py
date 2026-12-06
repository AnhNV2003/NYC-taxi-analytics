"""X2: shapefile taxi zone của TLC -> GeoJSON (EPSG:4326) + tâm zone, cho bản đồ Kibana.

Shapefile dùng NY State Plane Long Island (EPSG:2263, Lambert Conformal Conic 2SP, foot Mỹ).
Đổi sang kinh/vĩ độ bằng công thức nghịch LCC (Snyder 1987, tr. 107-109) viết trong code, không
cần pyproj; NAD83 coi như WGS84 (lệch cỡ 1 m). Tâm zone là trọng tâm diện tích tính trên mặt phẳng
chiếu rồi mới đổi sang kinh/vĩ độ.

Đầu ra: `dataset/reference/taxi_zones.geojson`, `taxi_zone_centroids.csv`, bản sao trên
`reference/` của object store, và index ES `zones` (trường `location` kiểu geo_point).
Chạy: `python -m taxi.jobs.x2_zones [--no-es]`.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import math
import zipfile
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

import requests
import shapefile

from project_config import PROJECT_ROOT
from taxi.storage import REFERENCE, key, object_store

ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip"
USER_AGENT = "nyc-taxi-analytics/0.1"
LOCAL_DIR = PROJECT_ROOT / "dataset" / "reference"
US_FOOT = 1200 / 3937  # mét
INDEX = "zones"


@dataclass(frozen=True)
class LambertConformal:
    """Lambert Conformal Conic 2 vĩ tuyến chuẩn trên ellipsoid; toạ độ phẳng theo `unit` mét."""

    lat1: float
    lat2: float
    lat0: float
    lon0: float
    false_easting: float
    false_northing: float
    a: float = 6378137.0  # GRS80
    inv_f: float = 298.257222101
    unit: float = US_FOOT

    @cached_property
    def e(self) -> float:
        f = 1 / self.inv_f
        return math.sqrt(2 * f - f * f)

    def _m(self, phi: float) -> float:
        return math.cos(phi) / math.sqrt(1 - (self.e * math.sin(phi)) ** 2)

    def _t(self, phi: float) -> float:
        es = self.e * math.sin(phi)
        return math.tan(math.pi / 4 - phi / 2) / ((1 - es) / (1 + es)) ** (self.e / 2)

    @cached_property
    def _consts(self) -> tuple[float, float, float]:
        p1, p2, p0 = (math.radians(v) for v in (self.lat1, self.lat2, self.lat0))
        n = (math.log(self._m(p1)) - math.log(self._m(p2))) / (
            math.log(self._t(p1)) - math.log(self._t(p2))
        )
        big_f = self._m(p1) / (n * self._t(p1) ** n)
        rho0 = self.a * big_f * self._t(p0) ** n
        return n, big_f, rho0

    def forward(self, lat: float, lon: float) -> tuple[float, float]:
        """(vĩ độ, kinh độ) -> (x, y) theo đơn vị `unit`."""
        n, big_f, rho0 = self._consts
        rho = self.a * big_f * self._t(math.radians(lat)) ** n
        theta = n * math.radians(lon - self.lon0)
        x = rho * math.sin(theta) / self.unit + self.false_easting
        y = (rho0 - rho * math.cos(theta)) / self.unit + self.false_northing
        return x, y

    def inverse(self, x: float, y: float) -> tuple[float, float]:
        """(x, y) theo đơn vị `unit` -> (vĩ độ, kinh độ)."""
        n, big_f, rho0 = self._consts
        dx = (x - self.false_easting) * self.unit
        dy = rho0 - (y - self.false_northing) * self.unit
        sign = 1 if n > 0 else -1
        rho = sign * math.hypot(dx, dy)
        theta = math.atan2(sign * dx, sign * dy)
        t = (rho / (self.a * big_f)) ** (1 / n)
        phi = math.pi / 2 - 2 * math.atan(t)
        for _ in range(15):  # lặp tới hội tụ (thường 3-4 vòng)
            es = self.e * math.sin(phi)
            nxt = math.pi / 2 - 2 * math.atan(t * ((1 - es) / (1 + es)) ** (self.e / 2))
            if abs(nxt - phi) < 1e-12:
                phi = nxt
                break
            phi = nxt
        return math.degrees(phi), math.degrees(theta / n) + self.lon0


# EPSG:2263 - NAD83 / New York Long Island (ftUS), đúng như file .prj của TLC
NY_LONG_ISLAND = LambertConformal(
    lat1=41.0333333333333,
    lat2=40.6666666666667,
    lat0=40.1666666666667,
    lon0=-74.0,
    false_easting=984250.0,
    false_northing=0.0,
)


# ---------------------------------------------------------------- hình học
def ring_area(ring: list) -> float:
    """Diện tích có dấu (shoelace): âm = theo chiều kim đồng hồ (vòng ngoài của shapefile)."""
    return sum(x1 * y2 - x2 * y1 for (x1, y1), (x2, y2) in zip(ring, ring[1:], strict=False)) / 2


def area_centroid(rings: list[list]) -> tuple[float, float]:
    """Trọng tâm diện tích của nhiều vòng; lỗ (ngược chiều) tự trừ đi nhờ dấu diện tích."""
    total = cx = cy = 0.0
    for ring in rings:
        for (x1, y1), (x2, y2) in zip(ring, ring[1:], strict=False):
            cross = x1 * y2 - x2 * y1
            total += cross
            cx += (x1 + x2) * cross
            cy += (y1 + y2) * cross
    return cx / (3 * total), cy / (3 * total)


def contains(ring: list, point: tuple[float, float]) -> bool:
    """Ray casting: điểm có nằm trong vòng không."""
    x, y = point
    inside = False
    for (x1, y1), (x2, y2) in zip(ring, ring[1:], strict=False):
        if (y1 > y) != (y2 > y) and x < (x2 - x1) * (y - y1) / (y2 - y1) + x1:
            inside = not inside
    return inside


def polygons(rings: list[list]) -> list[list[list]]:
    """Ghép các vòng shapefile thành polygon [vòng ngoài, lỗ...]."""
    outers = [[r] for r in rings if ring_area(r) < 0]
    for hole in (r for r in rings if ring_area(r) >= 0):
        owner = next((p for p in outers if contains(p[0], hole[0])), None)
        if owner is None:  # vòng ngược chiều không nằm trong vòng nào: coi là vòng ngoài
            outers.append([hole[::-1]])
        else:
            owner.append(hole)
    return outers


def to_lonlat(ring: list, proj: LambertConformal) -> list[list[float]]:
    out = []
    for x, y in ring:
        lat, lon = proj.inverse(x, y)
        out.append([round(lon, 6), round(lat, 6)])
    return out


def geometry(rings: list[list], proj: LambertConformal) -> dict:
    """GeoJSON (RFC 7946: vòng ngoài ngược chiều kim đồng hồ, lỗ cùng chiều)."""
    polys = [
        [to_lonlat(outer[::-1], proj)] + [to_lonlat(h[::-1], proj) for h in holes]
        for outer, *holes in polygons(rings)
    ]
    if len(polys) == 1:
        return {"type": "Polygon", "coordinates": polys[0]}
    return {"type": "MultiPolygon", "coordinates": polys}


# ---------------------------------------------------------------- đọc shapefile
def download(cache: Path) -> bytes:
    if not cache.is_file():
        resp = requests.get(ZONES_URL, headers={"User-Agent": USER_AGENT}, timeout=120)
        resp.raise_for_status()
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_bytes(resp.content)
    return cache.read_bytes()


def read_zones(data: bytes) -> list[dict]:
    """Mỗi LocationID một mục {location_id, borough, zone, rings} (gộp các bản ghi trùng id)."""
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        parts = {Path(n).suffix: zf.read(n) for n in zf.namelist() if not n.startswith("__")}
    reader = shapefile.Reader(
        shp=io.BytesIO(parts[".shp"]), shx=io.BytesIO(parts[".shx"]), dbf=io.BytesIO(parts[".dbf"])
    )
    zones: dict[int, dict] = {}
    for rec in reader.iterShapeRecords():
        attrs = rec.record.as_dict()
        shape = rec.shape
        bounds = [*shape.parts, len(shape.points)]
        rings = [shape.points[i:j] for i, j in zip(bounds, bounds[1:], strict=False)]
        loc = int(attrs["LocationID"])
        zone = zones.setdefault(
            loc,
            {"location_id": loc, "borough": attrs["borough"], "zone": attrs["zone"], "rings": []},
        )
        zone["rings"] += rings
    return [zones[k] for k in sorted(zones)]


def build(zones: list[dict], proj: LambertConformal) -> tuple[dict, list[dict]]:
    features, centroids = [], []
    for z in zones:
        lat, lon = proj.inverse(*area_centroid(z["rings"]))
        props = {"LocationID": z["location_id"], "borough": z["borough"], "zone": z["zone"]}
        features.append(
            {"type": "Feature", "properties": props, "geometry": geometry(z["rings"], proj)}
        )
        centroids.append({**props, "lat": round(lat, 6), "lon": round(lon, 6)})
    return {"type": "FeatureCollection", "features": features}, centroids


# ---------------------------------------------------------------- ghi kết quả
def write_outputs(geojson: dict, centroids: list[dict]) -> tuple[Path, Path]:
    geo_path = LOCAL_DIR / "taxi_zones.geojson"
    csv_path = LOCAL_DIR / "taxi_zone_centroids.csv"
    geo_path.write_text(json.dumps(geojson, separators=(",", ":")))
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["LocationID", "borough", "zone", "lat", "lon"])
        writer.writeheader()
        writer.writerows(centroids)
    s3 = object_store()
    for path in (geo_path, csv_path):
        with s3.open_output_stream(key(REFERENCE, path.name)) as out:
            out.write(path.read_bytes())
    return geo_path, csv_path


def index_centroids(centroids: list[dict]) -> int:
    from taxi.esindex import index_docs

    docs = [
        {
            "location_id": c["LocationID"],
            "borough": c["borough"],
            "zone": c["zone"],
            "location": {"lat": c["lat"], "lon": c["lon"]},
        }
        for c in centroids
    ]
    properties = {
        "location_id": {"type": "integer"},
        "borough": {"type": "keyword"},
        "zone": {"type": "keyword"},
        "location": {"type": "geo_point"},
    }
    return index_docs(INDEX, docs, "location_id", properties)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--no-es", action="store_true", help="không ghi Elasticsearch")
    args = parser.parse_args(argv)
    zones = read_zones(download(LOCAL_DIR / "taxi_zones.zip"))
    geojson, centroids = build(zones, NY_LONG_ISLAND)
    geo_path, csv_path = write_outputs(geojson, centroids)
    print(f"{len(centroids)} zone -> {geo_path}, {csv_path}, s3://{key(REFERENCE)}/")
    if not args.no_es:
        print(f"ES {INDEX}: {index_centroids(centroids)} document")


if __name__ == "__main__":
    main()
