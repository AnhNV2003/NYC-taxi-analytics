"""Sinh, đồng bộ và chụp ảnh saved objects Kibana cho K0–K8 (dashboard-as-code)."""

import argparse
import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
OBJECTS = ROOT / "kibana/taxi.ndjson"
FIGURES = ROOT / "docs/figures/dashboards"
SCHEMA = "https://vega.github.io/schema/vega-lite/v5.json"
VEGA = "https://vega.github.io/schema/vega/v5.json"
HITS = "hits.hits"
BUCKETS = "aggregations.chart.buckets"
KIBANA_VERSION = "9.5.7"

# Quy ước K8: mọi thời điểm hiển thị là giờ trong dataset (New York). Bảng này chỉ là field
# cho bộ lọc thời gian: luồng live lọc theo lúc xử lý để "15 phút gần nhất" có nghĩa.
DATA_VIEWS = {
    "batch-monthly_trend": "month",
    "batch-daily_kpi": "window_start",
    "batch-dq_monthly": "month",
    "batch-earnings_zone_hour": None,
    "zone-demand": "window_start",
    "analytics-trend": None,
    "analytics-policy": None,
    "analytics-earnings": None,
    "events": "window_start",
    "zones": None,
    "realtime-zone-demand": "processed_at",
    "realtime-trips": "processed_at",
    "realtime-alerts": "window_start",
    "stream-metrics": "@timestamp",
    "dispatch-recommendations": "processed_at",
    "ml-demand-forecast": "processed_at",
    "ml-forecast-error": "processed_at",
    "ml-forecast-error,ml-drift-alerts*": "processed_at",
    "crawler-metrics": "@timestamp",
    "crawler-gaps": "@timestamp",
    "crawler-reconcile": "run_at",
    "dlq-records": "processed_at",
    "batch-runs": "started_at",
    "dq-checks": None,
    "lambda-state": "updated_at",
}

# Mốc chính sách/sự kiện dùng làm annotation trên biểu đồ thời gian
EVENTS = [
    ("2019-02-01", "Congestion surcharge"),
    ("2020-03-01", "COVID-19"),
    ("2022-12-19", "Fare increase"),
    ("2023-09-01", "Live replay starts"),
    ("2025-01-05", "CBD toll"),
]

# Replay kết thúc 11/2023: mốc sau đó chỉ kéo dài trục thời gian
REPLAY_START, REPLAY_END = "2023-09-01", "2023-11-04"

# Màu cố định: nguồn crawl cùng màu với hãng tương ứng (curb = Curb, cmt = CMT, mh = Myle)
COLORS = {
    "curb": "#4c78a8",
    "cmt": "#f58518",
    "mh": "#54a24b",
    "portal": "#b279a2",
    "Curb": "#4c78a8",
    "CMT": "#f58518",
    "Myle": "#54a24b",
    "batch": "#4c78a8",
    "Batch layer": "#4c78a8",
    "Speed layer": "#e45756",
    "realtime": "#e45756",
}
# Màu phân loại cho nhóm không phải nguồn/tầng; phần gộp "other" luôn màu xám
PALETTE = ["#4c78a8", "#f58518", "#2a9d8f", "#eeca3b", "#e45756"]
OTHER = "#b5b5b5"
MUTED = "#8a94a6"  # đọc được trên cả nền sáng và nền tối
GOOD, BAD = "#2a9d8f", "#e45756"
HOUR_MS = 3_600_000
AIRPORTS = (1, 132, 138)


@dataclass(frozen=True)
class Panel:
    """Một panel: Vega-Lite (spec), markdown hoặc saved search (Discover)."""

    title: str
    question: str
    spec: dict | None = None
    markdown: str | None = None
    search: dict | None = None
    width: int = 16
    height: int = 15


@dataclass(frozen=True)
class Dashboard:
    number: int
    title: str
    panels: list[Panel]
    time_from: str = "2016-01-01T00:00:00.000Z"
    # có dữ liệu live: hiện đồng hồ giả lập ở đầu và tự làm mới 10 giây
    live: bool = False
    # bộ lọc dùng chung: (data view, field, nhãn)
    controls: list[tuple[str, str, str]] = field(default_factory=list)


# ---------- khối dựng truy vấn ES và Vega-Lite ----------


def es(index, aggs=None, *, time=True, where=(), size=0, sort=None, source=None, context=True):
    """URL Vega tới ES: lọc theo time field quy ước, ngữ cảnh dashboard và điều kiện thêm."""
    filters = list(where)
    time_field = DATA_VIEWS[index] if time else None
    if time_field:
        filters.append({"range": {time_field: {"%timefilter%": True}}})
    query = {"bool": {"filter": filters}}
    if context:
        query["bool"]["must"] = ["%dashboard_context-must_clause%"]
        query["bool"]["must_not"] = ["%dashboard_context-must_not_clause%"]
        filters.insert(0, "%dashboard_context-filter_clause%")
    body = {"size": size, "query": query}
    if aggs:
        body["aggs"] = aggs
    if sort:
        body["sort"] = sort
    if source:
        body["_source"] = source
    return {"index": index, "body": body}


def data(url, prop=BUCKETS):
    return {"url": url, "format": {"property": prop}}


def chart(source, mark, encoding, transform=(), **extra):
    spec = {"$schema": SCHEMA, "data": source, "encoding": encoding}
    if mark:  # biểu đồ nhiều lớp khai báo mark trong `layer`
        spec["mark"] = mark
    if transform:
        spec["transform"] = list(transform)
    spec.update(extra)
    return spec


def term(name, value):
    return {"term": {name: value}}


def terms(name, size=20, **aggs):
    bucket = {"terms": {"field": name, "size": size}}
    if aggs:
        bucket["aggs"] = aggs
    return bucket


def histogram(name, interval, **aggs):
    unit = "calendar_interval" if interval in {"hour", "day", "month", "year"} else "fixed_interval"
    bucket = {"date_histogram": {"field": name, unit: interval, "time_zone": "America/New_York"}}
    if aggs:
        bucket["aggs"] = aggs
    return bucket


def live_buckets(name, interval, **aggs):
    """Bỏ bucket rỗng để khung giờ dài không vượt max_buckets của ES."""
    bucket = histogram(name, interval, **aggs)
    bucket["date_histogram"]["min_doc_count"] = 1
    return bucket


def total(name):
    return {"sum": {"field": name}}


def mean(name):
    return {"avg": {"field": name}}


def q(name, title, fmt=None):
    enc = {"field": name, "type": "quantitative", "title": title}
    if fmt:
        enc["format"] = fmt
    return enc


def n(name, title, sort=None):
    enc = {"field": name, "type": "nominal", "title": title}
    if sort is not None:
        enc["sort"] = sort
    return enc


def t(name, title="Time"):
    return {"field": name, "type": "temporal", "title": title}


def color(name, title, domain):
    enc = n(name, title)
    enc["scale"] = {"domain": domain, "range": [COLORS.get(k, "#9d9d9d") for k in domain]}
    return enc


def palette(name, title, *domain, other=None):
    """Màu cố định theo thứ tự khai báo; `other` là nhãn nhóm gộp."""
    enc = n(name, title)
    names = [*domain, other] if other else list(domain)
    colors = [*PALETTE[: len(domain)], OTHER] if other else PALETTE[: len(domain)]
    enc["scale"] = {"domain": names, "range": colors}
    return enc


def gaps(name, limit_ms, *group):
    """Đánh số đoạn (`seg`) để đường không nối qua khoảng trống dài hơn limit_ms."""
    order = {"sort": [{"field": "_t"}], "groupby": list(group)}
    return [
        {"calculate": f"+toDate({name})", "as": "_t"},
        {"window": [{"op": "lag", "field": "_t", "as": "_prev"}], **order},
        {
            "calculate": f"isValid(datum._prev) && datum._t - datum._prev > {limit_ms} ? 1 : 0",
            "as": "_gap",
        },
        {"window": [{"op": "sum", "field": "_gap", "as": "seg"}], "frame": [None, 0], **order},
    ]


SEGMENT = {"field": "seg", "type": "nominal"}


def recent(at, hours):
    """Chỉ giữ `hours` giờ ảo cuối; cột `at` là biểu thức `at`."""
    return [
        {"calculate": at, "as": "at"},
        {"joinaggregate": [{"op": "max", "field": "at", "as": "_end"}]},
        {"filter": f"+datum.at > +datum._end - {hours * HOUR_MS}"},
    ]


def ny(name="datum.key_as_string"):
    """Giờ New York trên trục thời gian, không phụ thuộc múi giờ của trình duyệt."""
    return f"toDate(substring({name}, 0, 19))"


# bucket mới nhất chưa đủ chuyến; đặt ngay sau recent()
COMPLETE = {"filter": "+datum.at < +datum._end"}


def words(expr):
    """Mã nội bộ (bad_amount) thành chữ thường dễ đọc."""
    return f"replace({expr}, /_/g, ' ')"


def flat(path, **fields):
    """Bung bucket con (path) thành dòng; fields: tên mới -> biểu thức trên `datum.b`."""
    steps = [{"flatten": [path], "as": ["b"]}]
    steps += [{"calculate": expr, "as": name} for name, expr in fields.items()]
    return steps


def annotate(spec, marks=None, since=""):
    """Thêm đường dọc + nhãn các mốc lên biểu đồ thời gian.

    marks: `data`/`transform` cho ra cột `date`, `label`; mặc định là EVENTS từ ngày `since`.
    """
    base = {k: v for k, v in spec.items() if k != "$schema"}
    if marks is None:
        # có giờ thì Vega đọc theo giờ địa phương, khớp với ny()
        shown = [
            {"date": f"{d}T00:00:00", "label": label}
            for d, label in EVENTS
            if since <= d <= REPLAY_END
        ]
        marks = {"data": {"values": shown}}
    x = {"field": "date", "type": "temporal"}
    return {
        "$schema": SCHEMA,
        "layer": [
            base,
            {
                **marks,
                "mark": {"type": "rule", "strokeDash": [4, 3], "color": "#7f7f7f"},
                "encoding": {"x": x, "tooltip": [n("label", "Event"), t("date")]},
            },
            {
                **marks,
                "mark": {
                    "type": "text",
                    "angle": 90,
                    "align": "left",
                    "baseline": "bottom",
                    "dx": 2,
                    "fontSize": 11,
                    "color": MUTED,
                },
                "encoding": {"x": x, "y": {"value": 2}, "text": n("label", "Event")},
            },
        ],
    }


def full_months(metric):
    """Bucket tháng của batch-monthly_trend. `month` là ngày UTC nên không đổi múi giờ."""
    bucket = histogram("month", "month", metric=metric, cutoff={"max": {"field": "batch_cutoff"}})
    del bucket["date_histogram"]["time_zone"]
    return data(es("batch-monthly_trend", {"chart": bucket}))


# Tháng chứa batch_cutoff mới có một phần dữ liệu
FULL_MONTH = {"filter": "utc(utcyear(datum.key), utcmonth(datum.key) + 1, 1) <= datum.cutoff.value"}


def monthly(metric, title, scale=1.0, fmt=",.1f"):
    """Đường theo tháng từ batch-monthly_trend, có annotation sự kiện."""
    return annotate(
        chart(
            full_months(metric),
            {"type": "line", "point": {"size": 10}},
            {
                "x": MONTH,
                "y": q("value", title, fmt),
                "tooltip": [MONTH_TIP, q("value", title, fmt)],
            },
            [FULL_MONTH, AT, {"calculate": f"datum.metric.value / {scale}", "as": "value"}],
        )
    )


def recovery():
    """Chuyến mỗi tháng so với cùng tháng năm 2019 (= 100%), từ 2020."""
    spec = annotate(
        chart(
            full_months(total("trips")),
            {"type": "line", "point": {"size": 20}},
            {
                "x": MONTH,
                "y": q("value", "% of the same month in 2019", ",.0f"),
                "tooltip": [
                    MONTH_TIP,
                    q("value", "% of 2019", ",.0f"),
                    q("metric.value", "Trips", ",.0f"),
                    q("base", "Trips in 2019", ",.0f"),
                ],
            },
            [
                FULL_MONTH,
                AT,
                {"calculate": "month(datum.at)", "as": "m"},
                {"calculate": "year(datum.at) === 2019 ? datum.metric.value : 0", "as": "v2019"},
                {
                    "joinaggregate": [{"op": "max", "field": "v2019", "as": "base"}],
                    "groupby": ["m"],
                },
                {"filter": "year(datum.at) >= 2020"},
                {"calculate": "100 * datum.metric.value / datum.base", "as": "value"},
            ],
        ),
        since="2020-01-01",
    )
    same = {"data": {"values": [{"value": 100, "label": "2019 level"}]}}
    spec["layer"] += [
        {
            **same,
            "mark": {"type": "rule", "strokeDash": [4, 3], "color": GOOD},
            "encoding": {"y": q("value", None)},
        },
        {
            **same,
            "mark": {"type": "text", "align": "right", "dy": 10, "color": MUTED, "fontSize": 12},
            "encoding": {
                "x": {"value": {"expr": "width - 8"}},
                "y": q("value", None),
                "text": n("label", None),
            },
        },
    ]
    return spec


def pooled_share():
    """Tỷ lệ cờ của tháng gộp mọi nguồn; mỗi nguồn chỉ góp tổng dòng một lần vào mẫu số."""
    source = {"calculate": src("source"), "as": "source"}
    per_source = {"joinaggregate": [{"op": "count", "as": "k"}], "groupby": ["month", "source"]}
    part = {"calculate": f"{src('total_rows')} / datum.k", "as": "part"}
    total_rows = {
        "joinaggregate": [{"op": "sum", "field": "part", "as": "total"}],
        "groupby": ["month"],
    }
    rows = {"calculate": f"{src('rows')} / datum.total * 100", "as": "share"}
    pct = {
        "aggregate": [{"op": "sum", "field": "share", "as": "pct"}],
        "groupby": ["month", "flag"],
    }
    return [source, per_source, part, total_rows, rows, pct]


def handoff_chart():
    """Chuyến/giờ 48 giờ trước và sau batch_cutoff, tô màu theo tầng phục vụ.

    Dùng một truy vấn cho mọi lớp: Vega của Kibana báo lỗi khi hai lớp có truy vấn ES riêng cùng
    chia sẻ trục thời gian.
    """

    def side(layer, order):
        nearest = {"bucket_sort": {"sort": [{"_key": {"order": order}}], "size": 48}}
        hours = histogram("window_start", "hour", m=total("pickups"), near=nearest)
        return {"filter": term("layer", layer), "aggs": {"h": hours}}

    layers = {"Batch layer": ("batch", "desc"), "Speed layer": ("realtime", "asc")}
    aggs = {name: side(*args) for name, args in layers.items()}
    where = [
        term("grain", "1h"),
        {"range": {"pickups": {"gt": 0}}},
        {"range": {"window_start": {"gte": REPLAY_START}}},
    ]
    enc = {
        "x": {**t("at", "Simulated time (New York)"), "axis": {"format": "%b %d %H:%M"}},
        "y": q("value", "Trips/hour", ",.0f"),
        "color": color("layer", "Served by", list(layers)),
        "tooltip": [t("at", "Hour"), n("layer", "Served by"), q("value", "Trips", ",.0f")],
    }
    enc["tooltip"][0]["format"] = "%b %d %H:%M"
    cutoff = [
        {"filter": "datum.layer === 'Speed layer'"},
        {"aggregate": [{"op": "min", "field": "at", "as": "first"}], "groupby": ["layer"]},
        {"calculate": "toDate(datum.first)", "as": "date"},
        {"calculate": "'Batch cutoff'", "as": "label"},
    ]
    spec = annotate({"mark": "bar", "encoding": enc}, {"transform": cutoff})
    source = es("zone-demand", {"chart": terms("grain", 1, **aggs)}, time=False, where=where)
    spec["data"] = data(source)
    spec["transform"] = [
        {"fold": list(layers), "as": ["layer", "bucket"]},
        *flat("bucket.h.buckets", at=ny("datum.b.key_as_string"), value="datum.b.m.value"),
    ]
    return spec


# Hai hàng nhãn: tháng (01 04 07 10) ở trên, năm nằm ngay dưới tháng 01
MONTH_AXIS = {
    "tickCount": {"interval": "month", "step": 3},
    "labelExpr": "[timeFormat(datum.value, '%m'),"
    " month(datum.value) === 0 ? timeFormat(datum.value, '%Y') : '']",
    "labelAngle": 0,
    "labelOverlap": False,
    "labelFlush": False,
}
AT = {"calculate": ny(), "as": "at"}
MONTH = {**t("at", "Month"), "axis": MONTH_AXIS}
MONTH_TIP = {**t("at", "Month"), "format": "%m/%Y"}
DAY_AXIS = {"format": "%b %d", "tickCount": {"interval": "day", "step": 1}}


def value_label(fmt=",.0f", **mark):
    """Lớp chữ ghi giá trị ở đầu bar."""
    return {
        "mark": {
            "type": "text",
            "color": MUTED,
            "align": "left",
            "dx": 4,
            "fontSize": 12,
            **mark,
        },
        "encoding": {
            "x": q("value", None),
            "text": {"field": "value", "type": "quantitative", "format": fmt},
        },
    }


def bars(
    url,
    title,
    value="datum.doc_count",
    label="datum.key",
    colors=None,
    fmt=",.0f",
):
    """Bar ngang từ bucket terms, có ghi giá trị; value/label là biểu thức Vega trên bucket."""
    bar = {"x": q("value", title)}
    if colors:
        bar["color"] = {**color("label", None, colors), "legend": None}
    y = n("label", None, {"field": "value", "op": "max", "order": "descending"})
    steps = [
        {"calculate": value, "as": "value"},
        {"calculate": label, "as": "label"},
        {
            "aggregate": [{"op": "sum", "field": "value", "as": "value"}],
            "groupby": ["label"],
        },
        # chừa chỗ cho chữ ở đầu bar dài nhất
        {"calculate": "datum.value * 1.15", "as": "room"},
    ]
    return chart(
        data(url),
        None,
        {
            "y": {**y, "axis": {"labelLimit": 220}},
            "tooltip": [n("label", "Group"), q("value", title, fmt)],
        },
        steps,
        layer=[
            {"mark": {"type": "bar", "color": "#4c78a8"}, "encoding": bar},
            value_label(fmt),
            {"mark": {"type": "point", "opacity": 0}, "encoding": {"x": q("room", None)}},
        ],
    )


def line(url, title, prop=BUCKETS, transform=(), axis=None, gap=None, scale=None):
    """Đường theo cột thời gian `at` và giá trị `value`; không nối qua khoảng trống `gap`."""
    enc = {
        "x": {**t("at", "Simulated time (New York)"), "axis": axis or DAY_AXIS},
        "y": q("value", title),
        "tooltip": [{**t("at"), "format": "%b %d %H:%M"}, q("value", title, ",.3~f")],
    }
    if scale:
        enc["y"]["scale"] = scale
    if gap:
        transform = [*transform, *gaps("datum.at", gap)]
        enc["detail"] = SEGMENT
    return chart(data(url, prop), {"type": "line", "point": {"size": 10}}, enc, transform)


def zone_points():
    """Tâm zone (X2) từ index `zones`, bỏ Newark để bản đồ tập trung vào NYC."""
    url = es(
        "zones",
        size=300,
        context=False,
        where=[{"exists": {"field": "location"}}],
        source=["location_id", "zone", "borough", "location"],
    )
    url["body"]["query"]["bool"]["must_not"] = [term("borough", "EWR")]
    return data(url, HITS)


def zone_lookup(key="key"):
    """Tra zone (tâm, tên, borough) theo zone_id ở trường `key`; kết quả ở `datum.z._source`."""
    return {
        "type": "lookup",
        "from": "zones",
        "key": "_source.location_id",
        "fields": [key],
        "as": ["z"],
    }


def vega_steps(steps):
    """Đổi transform kiểu Vega-Lite (calculate/filter/fold) sang Vega; bước Vega giữ nguyên."""
    out = []
    for step in steps:
        if "type" in step:
            out.append(step)
        elif "calculate" in step:
            out.append({"type": "formula", "expr": step["calculate"], "as": step["as"]})
        elif "filter" in step:
            out.append({"type": "filter", "expr": step["filter"]})
        elif "fold" in step:
            out.append({"type": "fold", "fields": step["fold"], "as": step["as"]})
        else:
            raise ValueError(f"transform không hỗ trợ: {step}")
    return out


def vega(rows, transform, marks, scales=(), axes=(), legends=(), projections=()):
    """Spec Vega thuần (dùng khi cần ghép với `zones`: Vega-Lite lookup lỗi trong Kibana)."""
    steps = vega_steps(transform)
    datasets = [{"name": "rows", **rows, "transform": steps}]
    if any(step.get("from") == "zones" for step in steps):
        datasets.insert(0, {"name": "zones", **zone_points()})
    spec = {"$schema": VEGA, "data": datasets, "marks": list(marks)}
    for key, value in (
        ("scales", scales),
        ("axes", axes),
        ("legends", legends),
        ("projections", projections),
    ):
        if value:
            spec[key] = list(value)
    return spec


# Nhãn định hướng trên bản đồ điểm: tên, kinh độ, vĩ độ, canh lề
PLACES = [
    ("Manhattan", -74.03, 40.765, "right"),
    ("Bronx", -73.80, 40.885, "left"),
    ("Brooklyn", -73.95, 40.552, "center"),
    ("Queens", -73.69, 40.715, "left"),
    ("Staten Island", -74.1, 40.535, "left"),
    ("JFK", -73.765, 40.643, "left"),
    ("LaGuardia", -73.865, 40.793, "center"),
]
RAMPS = {
    "blues": ["#9ecae1", "#2171b5"],
    "oranges": ["#fdbe85", "#d94701"],
    "reds": ["#fcae91", "#cb181d"],
}


def zone_map(metric_url, value, title, scheme="blues"):
    """Bản đồ điểm theo tâm zone (X2): màu và kích thước = giá trị tra theo zone_id."""
    spec = vega(
        zone_points(),
        [
            {
                "type": "lookup",
                "from": "metric",
                "key": "key",
                "fields": ["_source.location_id"],
                "as": ["m"],
            },
            {"calculate": f"datum.m ? {value} : 0", "as": "value"},
            {
                "calculate": "{type: 'Feature', geometry: {type: 'Point', coordinates:"
                " [datum._source.location.lon, datum._source.location.lat]}}",
                "as": "geo",
            },
            {
                "type": "geopoint",
                "projection": "nyc",
                "fields": ["_source.location.lon", "_source.location.lat"],
            },
        ],
        [
            {
                "type": "symbol",
                "from": {"data": "rows"},
                "encode": {
                    "update": {
                        "x": {"field": "x"},
                        "y": {"field": "y"},
                        "fill": [
                            {"test": "datum.value <= 0", "value": MUTED},
                            {"scale": "color", "field": "value"},
                        ],
                        "fillOpacity": [{"test": "datum.value <= 0", "value": 0.6}, {"value": 0.9}],
                        "size": {"scale": "size", "field": "value"},
                        "stroke": {"value": "#fff"},
                        "strokeWidth": {"value": 0.5},
                        "tooltip": {
                            "signal": "{'Zone': datum._source.zone, 'Borough':"
                            f" datum._source.borough, '{title}': format(datum.value, ',.2f')}}"
                        },
                    }
                },
            },
            {
                "type": "text",
                "style": "guide-label",
                "interactive": False,
                "from": {"data": "places"},
                "encode": {
                    "update": {
                        "x": {"field": "x"},
                        "y": {"field": "y"},
                        "text": {"field": "name"},
                        "align": {"field": "align"},
                        "baseline": {"value": "middle"},
                        "fontSize": {"value": 12},
                        "fontWeight": {"value": "bold"},
                    }
                },
            },
        ],
        scales=[
            {
                "name": "color",
                "type": "linear",
                "domain": {"data": "rows", "field": "value"},
                "zero": True,
                "range": RAMPS[scheme],
            },
            {
                "name": "size",
                "type": "sqrt",
                "domain": {"data": "rows", "field": "value"},
                "range": [10, 500],
            },
        ],
        legends=[{"fill": "color", "title": title, "format": "~s"}],
        projections=[
            {
                "name": "nyc",
                "type": "mercator",
                "fit": {"signal": "pluck(data('rows'), 'geo')"},
                "size": {"signal": "[width, height]"},
            }
        ],
    )
    # geopoint dùng projection: tách dữ liệu tính toạ độ khỏi dữ liệu dùng để fit
    rows = spec["data"][0]
    rows["transform"], geo = rows["transform"][:-1], rows["transform"][-1]
    spec["data"] = [
        {"name": "metric", **data(metric_url)},
        {**rows, "name": "base"},
        {
            "name": "rows",
            "source": "base",
            # vẽ zone lớn sau cùng
            "transform": [{"type": "collect", "sort": {"field": "value"}}, geo],
        },
        {
            "name": "places",
            "values": [dict(zip(("name", "lon", "lat", "align"), p, strict=True)) for p in PLACES],
            "transform": [{"type": "geopoint", "projection": "nyc", "fields": ["lon", "lat"]}],
        },
    ]
    spec["projections"][0]["fit"] = {"signal": "pluck(data('base'), 'geo')"}
    return spec


def table(source, columns, transform=(), rows=10, sort=(), tones=None):
    """Bảng chữ (Vega) giãn theo bề rộng panel.

    columns: [(field, tiêu đề, tỉ lệ bề rộng)], thêm "right" để canh phải cột số.
    tones: {field: {giá trị: màu}} cho cột trạng thái.
    """
    order = {
        "field": [s["field"] for s in sort],
        "order": [s.get("order", "ascending") for s in sort],
    }
    steps = [
        *transform,
        {"type": "window", "ops": ["row_number"], "as": ["_row"], "sort": order},
        {"filter": f"datum._row <= {rows}"},
    ]
    step = f"min(26, height / {rows + 1})"
    whole = sum(c[2] for c in columns)
    marks, left = [], 0
    for name, header, share, *side in columns:
        align = side[0] if side else "left"
        edge = left + share if side else left
        left += share
        font = {
            "x": {"signal": f"{edge / whole:.4f} * width - {24 if side else 0}"},
            "align": {"value": align},
            "baseline": {"value": "middle"},
            "fontSize": {"value": 13},
            "limit": {"signal": f"{share / whole:.4f} * width - 12"},
        }
        cell = {
            **font,
            "y": {"signal": f"{step} * (datum._row + 0.5)"},
            "text": {"signal": f"'' + datum['{name}']"},
            "tooltip": {"signal": f"'' + datum['{name}']"},
        }
        if tones and name in tones:
            cell["fill"] = [
                {"test": f"datum['{name}'] === '{value}'", "value": tone}
                for value, tone in tones[name].items()
            ] + [{"value": MUTED}]
        head = {
            **font,
            "y": {"signal": f"{step} * 0.5"},
            "text": {"value": header},
            "fontWeight": {"value": "bold"},
        }
        text = {"type": "text", "style": "guide-label"}
        marks.append({**text, "encode": {"update": head}})
        marks.append({**text, "from": {"data": "rows"}, "encode": {"update": cell}})
    return vega(source, steps, marks)


def zone_bars(url, transform, label, value, title, fmt=",.0f"):
    """Bar ngang (Vega) sau khi tra tên zone/borough; label/value là biểu thức trên datum."""
    steps = [
        *transform,
        {"calculate": label, "as": "label"},
        {"calculate": value, "as": "value"},
        {"calculate": "datum.value * 1.15", "as": "room"},
    ]
    return vega(
        data(url),
        steps,
        [
            {
                "type": "rect",
                "from": {"data": "rows"},
                "encode": {
                    "update": {
                        "x": {"scale": "x", "value": 0},
                        "x2": {"scale": "x", "field": "value"},
                        "y": {"scale": "y", "field": "label"},
                        "height": {"scale": "y", "band": 1},
                        "fill": {"value": "#4c78a8"},
                        "tooltip": {
                            "signal": f"{{'Group': datum.label, '{title}':"
                            f" format(datum.value, '{fmt}')}}"
                        },
                    }
                },
            },
            {
                "type": "text",
                "style": "guide-label",
                "from": {"data": "rows"},
                "encode": {
                    "update": {
                        "x": {"scale": "x", "field": "value", "offset": 4},
                        "y": {"scale": "y", "field": "label", "band": 0.5},
                        "baseline": {"value": "middle"},
                        "fontSize": {"value": 12},
                        "text": {"signal": f"format(datum.value, '{fmt}')"},
                    }
                },
            },
        ],
        scales=[
            {
                "name": "y",
                "type": "band",
                "range": "height",
                "padding": 0.15,
                "domain": {
                    "data": "rows",
                    "field": "label",
                    "sort": {"field": "value", "op": "max", "order": "descending"},
                },
            },
            {
                "name": "x",
                "type": "linear",
                "range": "width",
                "domain": {"data": "rows", "field": "room"},
            },
        ],
        axes=[
            {"scale": "y", "orient": "left"},
            {"scale": "x", "orient": "bottom", "title": title, "format": "~s"},
        ],
    )


def heatmap(source, x, y, value, title, transform=(), scale=None, ysort=None, xaxis=None):
    xenc = {"field": x[0], "type": "ordinal", "title": x[1], "axis": xaxis or {"labelAngle": 0}}
    yenc = {"field": y[0], "type": "ordinal", "title": y[1]}
    if ysort:
        yenc["sort"] = ysort
    return chart(
        source,
        "rect",
        {
            "x": xenc,
            "y": yenc,
            "color": {
                "field": value,
                "type": "quantitative",
                "title": title,
                "scale": scale or {"scheme": "blues"},
            },
            "tooltip": [{"field": x[0]}, {"field": y[0]}, q(value, title, ",.3~f")],
        },
        transform,
    )


HOUR_AXIS = {
    "field": "hour",
    "type": "ordinal",
    "title": "Pickup hour (New York)",
    "axis": {"labelAngle": 0},
}


def stat(source, transform):
    """Một con số lớn: `label` là các dòng chữ."""
    mark = {"type": "text", "fontSize": 32, "fontWeight": "bold", "lineHeight": 42}
    return chart(
        source,
        {**mark, "color": MUTED, "baseline": "middle"},
        {"text": n("label", "Result")},
        transform,
    )


def notes(*lines, width=16, height=15):
    return Panel(
        "Key takeaways",
        "How to read this dashboard",
        markdown="\n".join(lines),
        width=width,
        height=height,
    )


# Giờ dataset của chuyến mới nhất (cột `event`), đổi sang New York; cả đợt replay là UTC-4
TRIP_TIME = {
    "calculate": f"toDate(utcFormat(datum.event - {4 * HOUR_MS}, '%Y-%m-%dT%H:%M:%S'))",
    "as": "trip_time",
}
SIMULATED = {
    **t("trip_time", "Simulated time (New York)"),
    "axis": {"format": "%b %d %H:%M", "tickCount": 4},
}


def src(name):
    return f"datum._source['{name}']"


# ---------- K0: dữ liệu và 3V ----------
REDS = ["#fee5d9", "#fcae91", "#fb6a4a", "#de2d26", "#a50f15"]


K0 = Dashboard(
    0,
    "Data Overview (3V)",
    [
        notes(
            "**Volume**: 689 million trips, 2016–2026: 80% history, 20% for live replay.",
            "",
            "**Variety**: JSON API (`curb`), CSV (`cmt`), push stream (`mh`), HTML (`portal`).",
            "",
            "**Velocity**: replayed at 40× speed; one hour of demand takes 90 seconds.",
            "",
            "**Veracity**: bad records are flagged, not deleted. `mh` never sends meter data,"
            " so 100% is normal there.",
        ),
        Panel(
            "Trips per month by serving layer",
            "How much data is there, and which layer serves it?",
            annotate(
                chart(
                    data(
                        es(
                            "zone-demand",
                            {
                                "chart": histogram(
                                    "window_start",
                                    "month",
                                    layer=terms("layer", 2, metric=total("pickups")),
                                )
                            },
                            where=[term("grain", "1h")],
                        )
                    ),
                    "bar",
                    {
                        "x": MONTH,
                        "y": q("value", "Trips", ",.0f"),
                        "color": color("layer", "Layer", ["batch", "realtime"]),
                        "tooltip": [MONTH_TIP, n("layer", "Layer"), q("value", "Trips", ",.0f")],
                    },
                    [
                        AT,
                        *flat("layer.buckets", layer="datum.b.key", value="datum.b.metric.value"),
                    ],
                )
            ),
            width=32,
        ),
        Panel(
            "Trips per day by source, last 14 simulated days",
            "How many trips does each source send per day? The pale bar is the day in progress.",
            chart(
                data(
                    es(
                        "realtime-trips",
                        {"chart": live_buckets("pickup_datetime", "day", s=terms("source", 5))},
                        time=False,
                        where=[term("record_status", "active")],
                    )
                ),
                "bar",
                {
                    "x": {
                        "field": "day",
                        "type": "ordinal",
                        "title": "Pickup date (New York)",
                        # hàng trên là ngày, hàng dưới là tháng ở ngày đầu và ngày 01
                        "axis": {
                            "labelExpr": "[substring(datum.label, 8, 10),"
                            " datum.index === 0 || substring(datum.label, 8, 10) === '01'"
                            " ? timeFormat(toDate(datum.label + 'T00:00:00'), '%b') : '']",
                            "labelAngle": 0,
                            "labelOverlap": False,
                        },
                    },
                    "y": q("value", "Trips/day", ",.0f"),
                    "color": color("source", "Source", ["curb", "cmt", "mh"]),
                    "opacity": {
                        "condition": {"test": "+datum.at === +datum._end", "value": 0.45},
                        "value": 1,
                    },
                    "tooltip": [
                        n("day", "Pickup date"),
                        n("source", "Source"),
                        q("value", "Trips", ",.0f"),
                    ],
                },
                [
                    *recent(ny(), 14 * 24),
                    {"calculate": "substring(datum.key_as_string, 0, 10)", "as": "day"},
                    *flat("s.buckets", source="datum.b.key", value="datum.b.doc_count"),
                ],
            ),
        ),
        Panel(
            "Speed layer throughput, last 40 simulated hours (trips/s)",
            "How many trips does the speed layer process each second?",
            chart(
                data(
                    es(
                        "stream-metrics",
                        size=1000,
                        sort=[{"@timestamp": "desc"}],
                        # đồng hồ máy bị chỉnh lùi có thể làm thời gian xử lý âm
                        where=[term("query", "s2_speed"), {"range": {"duration_s": {"gt": 0}}}],
                    ),
                    HITS,
                ),
                {"type": "line", "point": {"size": 10}},
                {
                    "x": SIMULATED,
                    "y": q("rate", "Trips processed per second"),
                    "detail": SEGMENT,
                    "tooltip": [
                        {**t("trip_time", "Trip time"), "format": "%b %d %H:%M"},
                        q("rate", "Trips/s", ",.1f"),
                    ],
                },
                [
                    {"calculate": f"+toDate({src('@timestamp')})", "as": "at"},
                    {"calculate": "floor(datum.at / 60000) * 60000", "as": "minute"},
                    {"calculate": src("trips"), "as": "trips"},
                    {"calculate": f"+toDate({src('max_event_time')})", "as": "event"},
                    {
                        "aggregate": [
                            {"op": "sum", "field": "trips", "as": "trips"},
                            {"op": "max", "field": "event", "as": "event"},
                        ],
                        "groupby": ["minute"],
                    },
                    # bỏ phút cuối vì chưa đủ 60 giây
                    {"joinaggregate": [{"op": "max", "field": "minute", "as": "last"}]},
                    {"filter": "datum.minute < datum.last"},
                    {"filter": f"datum.minute >= datum.last - {HOUR_MS}"},
                    # chia cho 60 giây đồng hồ, không chia cho thời gian Spark xử lý
                    {"calculate": "datum.trips / 60", "as": "rate"},
                    TRIP_TIME,
                    *gaps("datum.minute", 120_000),
                ],
            ),
        ),
        Panel(
            "Flagged trips by source, last 24 simulated hours (%)",
            "Which source sends more bad records, and why?",
            chart(
                data(
                    es(
                        "realtime-trips",
                        {
                            "chart": live_buckets(
                                "pickup_datetime",
                                "1h",
                                s=terms("source", 5, flag=terms("dq_flags", 15)),
                            )
                        },
                        time=False,
                    )
                ),
                None,
                {
                    "x": {
                        **n("source", None, {"field": "trips", "op": "max", "order": "descending"}),
                        "axis": {"labelAngle": 0, "orient": "top"},
                    },
                    "y": n("rule", None, {"field": "pct", "op": "sum", "order": "descending"}),
                    "tooltip": [
                        n("source", "Source"),
                        n("rule", "Rule"),
                        q("pct", "% of trips", ".2f"),
                        q("trips", "Trips", ",.0f"),
                    ],
                },
                [
                    *recent(ny(), 24),
                    *flat(
                        "s.buckets",
                        name="datum.b.key",
                        count="datum.b.doc_count",
                        flags="datum.b.flag.buckets",
                    ),
                    # mẫu số tính trước khi bung cờ: giờ không có cờ vẫn phải góp chuyến
                    {
                        "joinaggregate": [{"op": "sum", "field": "count", "as": "trips"}],
                        "groupby": ["name"],
                    },
                    *flat("flags", rule=words("datum.b.key"), hits="datum.b.doc_count"),
                    {
                        "aggregate": [{"op": "sum", "field": "hits", "as": "hits"}],
                        "groupby": ["name", "rule", "trips"],
                    },
                    {"calculate": "100 * datum.hits / datum.trips", "as": "pct"},
                    # số chuyến ở tiêu đề cột: mh rất ít chuyến nên tỉ lệ dao động mạnh
                    {
                        "calculate": "datum.name + ' (' + format(datum.trips, '.3~s') + ' trips)'",
                        "as": "source",
                    },
                ],
                layer=[
                    {
                        "mark": "rect",
                        "encoding": {
                            "color": {
                                "field": "pct",
                                "type": "quantitative",
                                "legend": None,
                                "scale": {
                                    "type": "threshold",
                                    "domain": [0.1, 1, 5, 10],
                                    "range": REDS,
                                },
                            }
                        },
                    },
                    {
                        "mark": {"type": "text", "fontSize": 12},
                        "encoding": {
                            "text": {"field": "pct", "type": "quantitative", "format": ".1f"},
                            "color": {
                                "condition": {"test": "datum.pct >= 5", "value": "#fff"},
                                "value": "#222",
                            },
                        },
                    },
                ],
            ),
        ),
        Panel(
            "Rows flagged by quality rule, 2016–2023 (%, blank = none)",
            "How does data quality change over time?",
            heatmap(
                data(es("batch-dq_monthly", size=3000), HITS),
                ("month", "Month"),
                ("flag", "Rule"),
                "pct",
                "% of rows",
                [
                    {"calculate": f"substring({src('month')}, 0, 7)", "as": "month"},
                    {
                        "calculate": words(f"replace({src('flag')}, 'quarantine:', '')"),
                        "as": "flag",
                    },
                    *pooled_share(),
                ],
                # thang ngưỡng: vài cờ vượt 10% sẽ làm chìm các cờ dưới 1%
                scale={"type": "threshold", "domain": [0.1, 1, 5, 10], "range": REDS},
                xaxis={
                    "labelExpr": "substring(datum.label, 5, 7) % 3 !== 1"
                    " ? '' : [substring(datum.label, 5, 7), substring(datum.label, 5, 7) === '01'"
                    " ? substring(datum.label, 0, 4) : '']",
                    "labelAngle": 0,
                    "labelOverlap": False,
                    "ticks": False,
                },
            ),
            width=48,
        ),
    ],
    live=True,
)


# ---------- K1: thị trường và chính sách ----------
WEEKDAYS = "['', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']"
K1 = Dashboard(
    1,
    "Market & Policy",
    [
        notes(
            "- **90.5%** of trips start in Manhattan and 5.5% at airports.",
            "- In August 2023, trips were still only **46%** of August 2019.",
            "- 2019 surcharge: trips within Manhattan fell **10.8%** (p < 0.001).",
            "- 2025 CBD toll: not measured yet; the replay has not reached 2025.",
            "- Dashed lines mark policy changes and COVID-19.",
        ),
        Panel(
            "Trips compared with the same month of 2019 (%)",
            "How far has demand recovered since COVID?",
            recovery(),
            width=32,
        ),
        Panel(
            "Revenue per month ($ millions)",
            "How far has revenue recovered since COVID?",
            monthly(total("revenue"), "$ millions", 1e6),
            width=24,
        ),
        Panel(
            "Average fare per trip ($)",
            "How did the Dec 2022 increase change fares?",
            monthly(mean("avg_fare"), "$ per trip", 1, ",.2f"),
            width=24,
        ),
        Panel(
            "Trips by hour and weekday, 2016–2023 (millions)",
            "When is demand highest?",
            heatmap(
                data(
                    es(
                        "analytics-trend",
                        {
                            "chart": terms(
                                "weekday", 7, h=terms("pickup_hour", 24, m=total("trips"))
                            )
                        },
                        where=[term("view", "a1_seasonality")],
                    )
                ),
                ("hour", "Pickup hour"),
                ("day", "Weekday"),
                "value",
                "Trips (millions)",
                [
                    *flat("h.buckets", hour="datum.b.key", value="datum.b.m.value / 1e6"),
                    {"calculate": f"{WEEKDAYS}[datum.key]", "as": "day"},
                ],
                ysort=["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"],
            ),
            width=24,
        ),
        Panel(
            "Average trips by calendar month (millions)",
            "Which months are busiest?",
            chart(
                full_months(total("trips")),
                "bar",
                {
                    "x": {
                        "field": "month",
                        "type": "ordinal",
                        "title": None,
                        "sort": {"field": "order", "op": "min"},
                        "axis": {"labelAngle": 0},
                    },
                    "y": q("value", "Trips (millions)", ",.0f"),
                    "tooltip": [n("month", "Month"), q("value", "Trips (millions)", ",.2f")],
                },
                [
                    FULL_MONTH,
                    {"calculate": "utcyear(datum.key)", "as": "year"},
                    {"calculate": "utcmonth(datum.key)", "as": "order"},
                    {"calculate": "utcFormat(datum.key, '%b')", "as": "month"},
                    # năm thiếu tháng làm lệch so sánh giữa các tháng
                    {"joinaggregate": [{"op": "count", "as": "months"}], "groupby": ["year"]},
                    {"filter": "datum.months === 12"},
                    {"calculate": "datum.metric.value / 1e6", "as": "trips"},
                    {
                        "aggregate": [{"op": "mean", "field": "trips", "as": "value"}],
                        "groupby": ["month", "order"],
                    },
                ],
            ),
            width=12,
        ),
        Panel(
            "Vendor share, 2016–2023 (%)",
            "Which vendor handles the most trips?",
            bars(
                es(
                    "analytics-trend",
                    {"chart": terms("vendor.keyword", 10, m=total("share"))},
                    where=[term("view", "a1_vendor")],
                ),
                "% of trips",
                "datum.m.value * 100",
                "test(/^UNDOCUMENTED/, datum.key) ? 'Other' : datum.key",
                ["Curb", "CMT", "Myle", "Other"],
                ".2f",
            ),
            width=12,
        ),
        Panel(
            "Pickup map, 2016–2023 (millions of trips)",
            "Where is demand concentrated?",
            zone_map(
                es(
                    "analytics-trend",
                    {"chart": terms("zone_id", 300, metric=total("trips"))},
                    where=[term("view", "a1_zones")],
                ),
                "datum.m.metric.value / 1e6",
                "Trips (millions)",
            ),
            width=24,
            height=22,
        ),
        Panel(
            "Demand concentration (Lorenz curve)",
            "How few zones generate most trips?",
            chart(
                data(
                    es(
                        "analytics-trend",
                        size=300,
                        where=[term("view", "a1_zones")],
                        source=["zone_fraction", "lorenz_share"],
                    ),
                    HITS,
                ),
                None,
                {
                    "x": {
                        **q("x", "% of zones (fewest to most trips)"),
                        "axis": {"format": ".0%", "tickCount": 5},
                    },
                    "y": {
                        **q("y", "Cumulative % of trips"),
                        "axis": {"format": ".0%", "tickCount": 5},
                    },
                },
                [
                    {"calculate": src("zone_fraction"), "as": "x"},
                    {"calculate": src("lorenz_share"), "as": "y"},
                ],
                layer=[
                    # đường chéo: mọi zone có số chuyến bằng nhau
                    {
                        "mark": {"type": "line", "color": MUTED, "strokeDash": [4, 3]},
                        "encoding": {"y": q("x", None), "order": {"field": "x"}},
                    },
                    {
                        "mark": {"type": "line", "color": "#4c78a8"},
                        "encoding": {
                            "order": {"field": "x"},
                            "tooltip": [q("x", "% zone", ".1%"), q("y", "% of trips", ".1%")],
                        },
                    },
                    {
                        "transform": [
                            {"filter": "datum.x <= 0.9"},
                            {"joinaggregate": [{"op": "max", "field": "x", "as": "top"}]},
                            {"filter": "datum.x === datum.top"},
                            {
                                "calculate": "['Top 10% of zones:',"
                                " format(1 - datum.y, '.0%') + ' of trips']",
                                "as": "label",
                            },
                        ],
                        "layer": [
                            {"mark": {"type": "point", "filled": True, "size": 70, "color": BAD}},
                            {
                                "mark": {
                                    "type": "text",
                                    "color": MUTED,
                                    "align": "right",
                                    "dx": -10,
                                    "dy": -22,
                                    "fontSize": 13,
                                },
                                "encoding": {"text": {"field": "label"}},
                            },
                        ],
                    },
                ],
            ),
            width=12,
            height=22,
        ),
        Panel(
            "Trips starting outside Manhattan (% of all trips)",
            "Is demand outside Manhattan growing?",
            chart(
                data(
                    es(
                        "zone-demand",
                        {
                            "chart": histogram(
                                "window_start", "year", b=terms("borough", 10, m=total("pickups"))
                            )
                        },
                        where=[term("grain", "1h")],
                    )
                ),
                "bar",
                {
                    "x": {
                        "field": "year",
                        "type": "ordinal",
                        "title": None,
                        "axis": {"labelAngle": 0, "labelExpr": '"\'" + substring(datum.label, 2)'},
                    },
                    "y": q("pct", "% of all trips"),
                    "color": palette("area", "Borough", "Queens", "Brooklyn", other="Other"),
                    "tooltip": [
                        {"field": "year"},
                        n("area", "Borough"),
                        q("pct", "% of all trips", ".1f"),
                        q("value", "Trips", ",.0f"),
                    ],
                },
                [
                    {"calculate": "year(datum.key)", "as": "year"},
                    *flat("b.buckets", borough="datum.b.key", value="datum.b.m.value"),
                    {
                        "calculate": "indexof(['Manhattan', 'Queens', 'Brooklyn'], datum.borough)"
                        " >= 0 ? datum.borough : 'Other'",
                        "as": "area",
                    },
                    {
                        "aggregate": [{"op": "sum", "field": "value", "as": "value"}],
                        "groupby": ["year", "area"],
                    },
                    {
                        "joinaggregate": [{"op": "sum", "field": "value", "as": "all"}],
                        "groupby": ["year"],
                    },
                    {"calculate": "100 * datum.value / datum.all", "as": "pct"},
                    {"filter": "datum.area !== 'Manhattan'"},
                ],
            ),
            width=12,
            height=22,
        ),
        Panel(
            "2019 surcharge: weekly trips (average before the surcharge = 100)",
            "Did trips within Manhattan fall against the control group?",
            chart(
                data(
                    es(
                        "analytics-policy",
                        size=500,
                        where=[term("view", "a7_policy_weekly")],
                    ),
                    HITS,
                ),
                None,
                {},
                [
                    {"calculate": src("week"), "as": "week"},
                    {"calculate": src("trips"), "as": "trips"},
                    {
                        "calculate": f"{src('group')} === 'treated' ? 'Within Manhattan (charged)'"
                        " : 'Outside Manhattan (control)'",
                        "as": "group",
                    },
                    {"filter": f"{src('policy')} === 'congestion_2019'"},
                    {"calculate": "datum.week < 0 ? datum.trips : null", "as": "before"},
                    {
                        "joinaggregate": [{"op": "mean", "field": "before", "as": "base"}],
                        "groupby": ["group"],
                    },
                    {"calculate": "100 * datum.trips / datum.base", "as": "index"},
                ],
                layer=[
                    {
                        "mark": {"type": "line", "point": {"size": 10}},
                        "encoding": {
                            "x": {
                                **q("week", "Weeks from the start of the surcharge (dashed line)"),
                                "scale": {"nice": False},
                            },
                            "y": {
                                **q("index", "Index (before = 100)"),
                                "scale": {"zero": False},
                            },
                            "color": {
                                **palette(
                                    "group",
                                    None,
                                    "Outside Manhattan (control)",
                                    "Within Manhattan (charged)",
                                ),
                                "legend": {"orient": "top", "labelLimit": 240},
                            },
                            "tooltip": [
                                n("group", "Group"),
                                {"field": "week"},
                                q("index", "Index", ".1f"),
                                q("trips", "Trips", ",.0f"),
                            ],
                        },
                    },
                    {
                        "mark": {"type": "rule", "strokeDash": [4, 3], "color": MUTED},
                        "encoding": {"x": {"datum": 0}},
                    },
                ],
            ),
            width=24,
        ),
        Panel(
            "Policy impact (difference-in-differences)",
            "Did the fees change trips, fares or speed?",
            table(
                data(es("analytics-policy", size=50, where=[term("view", "a7_policy_did")]), HITS),
                [
                    ("policy", "Policy", 24),
                    ("metric", "Metric", 18),
                    ("effect", "Effect", 11, "right"),
                    ("p", "p-value", 13, "right"),
                    ("trend", "Parallel trends", 17),
                    ("status", "Status", 21),
                ],
                [
                    {
                        "calculate": "{congestion_2019: '2019 surcharge',"
                        " cbd_2025: '2025 CBD toll'}"
                        f"[{src('policy')}] || {src('policy')}",
                        "as": "policy",
                    },
                    {
                        "calculate": "{trips: 'Trips', avg_fare: 'Average fare',"
                        f" avg_speed_mph: 'Average speed'}}[{src('metric')}] || '—'",
                        "as": "metric",
                    },
                    {
                        "calculate": f"isValid({src('effect_pct')})"
                        f" ? format({src('effect_pct')}, '+.1f') + '%' : '—'",
                        "as": "effect",
                    },
                    {
                        "calculate": f"isValid({src('p_value')})"
                        f" ? ({src('p_value')} < 0.001 ? '< 0.001'"
                        f" : format({src('p_value')}, '.3f')) : '—'",
                        "as": "p",
                    },
                    {
                        "calculate": f"isValid({src('parallel_trends')})"
                        f" ? ({src('parallel_trends')} ? 'yes' : 'no') : '—'",
                        "as": "trend",
                    },
                    {
                        "calculate": f"{src('status')} === 'insufficient_data' ? 'not enough data'"
                        f" : {src('status')}",
                        "as": "status",
                    },
                ],
                sort=[{"field": "policy"}, {"field": "metric"}],
            ),
            width=24,
        ),
    ],
)


# ---------- K2: real-time ----------
def busiest(metric):
    """12 zone có tổng `metric` lớn nhất."""
    top = terms("zone_name", 12, m=total(metric))
    top["terms"]["order"] = {"m": "desc"}
    return top


K2 = Dashboard(
    2,
    "Real-Time Demand",
    [
        notes(
            "- Refreshes every 10 seconds; shows the last 10 simulated hours.",
            "- Pickups show demand; dropoffs show taxis about to be free.",
            "- Alerts compare demand with the last 8 weeks at the same weekday and hour.",
            "- Use the filter above to focus on one borough.",
            height=22,
        ),
        Panel(
            "Live pickup map (trips)",
            "Where are passengers now?",
            zone_map(
                es(
                    "realtime-zone-demand",
                    {"chart": terms("zone_id", 300, metric=total("pickups"))},
                    where=[term("grain", "5m")],
                ),
                "datum.m.metric.value",
                "Trips",
                "oranges",
            ),
            width=32,
            height=22,
        ),
        Panel(
            "Pickups by zone (trips)",
            "Which zones are busiest?",
            bars(
                es(
                    "realtime-zone-demand",
                    {"chart": busiest("pickups")},
                    where=[term("grain", "5m")],
                ),
                "Trips",
                "datum.m.value",
            ),
        ),
        Panel(
            "Dropoffs by zone: taxis becoming free (trips)",
            "Where will taxis be free?",
            bars(
                es(
                    "realtime-zone-demand",
                    {"chart": busiest("dropoffs")},
                    where=[term("grain", "5m")],
                ),
                "Trips",
                "datum.m.value",
            ),
        ),
        Panel(
            "Speed layer latency (s)",
            "Is the pipeline keeping up?",
            chart(
                data(
                    es(
                        "stream-metrics",
                        size=1000,
                        sort=[{"@timestamp": "desc"}],
                        where=[term("query", "s2_speed")],
                        context=False,
                    ),
                    HITS,
                ),
                {"type": "line", "point": {"size": 20}},
                {
                    "x": SIMULATED,
                    "y": q("value", "Seconds from arrival to dashboard"),
                    "color": palette("kind", None, "median", "slowest batch"),
                    "tooltip": [
                        {**t("trip_time", "Trip time"), "format": "%b %d %H:%M"},
                        n("kind", "Latency"),
                        q("value", "Seconds", ".1f"),
                    ],
                },
                [
                    {
                        "calculate": f"floor(+toDate({src('@timestamp')}) / 60000) * 60000",
                        "as": "minute",
                    },
                    {"calculate": src("lag_s"), "as": "lag"},
                    {"calculate": f"+toDate({src('max_event_time')})", "as": "event"},
                    {
                        "aggregate": [
                            {"op": "median", "field": "lag", "as": "median"},
                            {"op": "max", "field": "lag", "as": "slowest batch"},
                            {"op": "max", "field": "event", "as": "event"},
                        ],
                        "groupby": ["minute"],
                    },
                    # bỏ phút cuối vì chưa đủ 60 giây
                    {"joinaggregate": [{"op": "max", "field": "minute", "as": "last"}]},
                    {"filter": "datum.minute < datum.last"},
                    TRIP_TIME,
                    {"fold": ["median", "slowest batch"], "as": ["kind", "value"]},
                ],
            ),
        ),
        Panel(
            "Latest demand alerts",
            "Which zones are far from normal?",
            table(
                data(
                    es(
                        "realtime-alerts",
                        size=10,
                        time=False,
                        where=[term("kind.keyword", "demand")],
                        sort=[{"window_start": "desc"}, {"z_score": "desc"}],
                    ),
                    HITS,
                ),
                [
                    ("when", "Simulated time", 18),
                    ("zone", "Zone", 32),
                    ("dir", "Demand", 18),
                    ("pk", "Actual trips", 11, "right"),
                    ("exp", "Expected trips", 11, "right"),
                    ("z", "z-score", 10, "right"),
                ],
                [
                    {
                        "calculate": f"replace(substring({src('window_start')}, 0, 16), 'T', ' ')",
                        "as": "when",
                    },
                    {"calculate": src("zone_name"), "as": "zone"},
                    {
                        "calculate": f"{src('direction')} === 'low' ? 'below normal'"
                        " : 'above normal'",
                        "as": "dir",
                    },
                    {"calculate": f"format({src('z_score')}, '.1f')", "as": "z"},
                    {"calculate": src("pickups"), "as": "pk"},
                    {"calculate": f"format({src('expected')}, '.1f')", "as": "exp"},
                ],
            ),
            width=48,
            height=13,
        ),
    ],
    time_from="now-15m",
    live=True,
    controls=[("realtime-zone-demand", "borough", "Borough")],
)


# ---------- K3: điều phối và dự báo ----------
# lý do suy ra từ các trường của A4 (không có thời tiết/ngày bất thường trong index)
REASONS = (
    "replace("
    f"(indexof({list(AIRPORTS)}, {src('zone_id')}) >= 0 ? 'airport, ' : '')"
    f" + (indexof(['07','08','09','16','17','18','19'], substring({src('window_start')}, 11, 13))"
    " >= 0 ? 'rush hour, ' : '')"
    f" + ({src('supply_30m')} < 0.5 * {src('predicted')} ? 'few taxis nearby, ' : '')"
    f" + ({src('predicted')} > 1.2 * {src('last_hour')} ? 'demand rising, ' : '')"
    f" + ({src('predicted')} > 1.2 * {src('baseline')} ? 'above 4-week average, ' : ''),"
    " /, $/, '')"
)
LATEST = "datum.m.top.hits.hits[0]._source"


def drift_chart():
    """WAPE gộp 24 giờ đã chấm (cùng công thức với drift gate) và ngưỡng retrain.

    Sai số và ngưỡng nằm ở hai index: gộp một truy vấn, lý do như `handoff_chart`.
    """
    hours = histogram(
        "window_start",
        "hour",
        mae=total("mae"),
        zones=total("zones"),
        actual=total("actual_total"),
        limit={"max": {"field": "limit"}},
    )
    scored = {"bool": {"filter": [term("horizon", 1), {"range": {"actual_total": {"gt": 0}}}]}}
    either = {"bool": {"should": [scored, {"exists": {"field": "limit"}}]}}
    spec = line(
        es("ml-forecast-error,ml-drift-alerts*", {"chart": hours}, where=[either]),
        "24-hour WAPE (%)",
        transform=[
            {"calculate": ny(), "as": "at"},
            {"calculate": "datum.limit.value", "as": "limit"},
            {"joinaggregate": [{"op": "max", "field": "limit", "as": "limit"}]},
            {"filter": "datum.actual.value > 0"},
            {"calculate": "datum.mae.value * datum.zones.value", "as": "error"},
            {"calculate": "datum.actual.value", "as": "trips"},
            {
                "window": [
                    {"op": "sum", "field": "error", "as": "errors"},
                    {"op": "sum", "field": "trips", "as": "actuals"},
                ],
                "sort": [{"field": "at"}],
                "frame": [-23, 0],
            },
            *recent("datum.at", 7 * 24),
            {"calculate": "100 * datum.errors / datum.actuals", "as": "value"},
            *gaps("datum.at", 1.5 * HOUR_MS),
        ],
    )
    wape = {"mark": spec.pop("mark"), "encoding": spec.pop("encoding")}
    wape["encoding"]["detail"] = SEGMENT
    limit = {
        "transform": [
            {"aggregate": [{"op": "max", "field": "limit", "as": "limit"}]},
            {"filter": "isValid(datum.limit)"},
            {"calculate": "100 * datum.limit", "as": "limit"},
            {"calculate": "'Retraining limit ' + format(datum.limit, '.1f') + '%'", "as": "label"},
        ],
        "encoding": {"y": q("limit", None)},
        "layer": [
            {"mark": {"type": "rule", "strokeDash": [4, 3], "color": BAD}},
            {
                "mark": {
                    "type": "text",
                    "color": MUTED,
                    "align": "left",
                    "dy": -8,
                    "fontSize": 12,
                },
                "encoding": {"x": {"value": 6}, "text": n("label", "Limit")},
            },
        ],
    }
    return {**spec, "layer": [wape, limit]}


K3 = Dashboard(
    3,
    "Forecast & Dispatch",
    [
        notes(
            "- Shortage = forecast demand − taxis that dropped off in the last 30 minutes.",
            "- Every recommendation comes with its reasons.",
            "- Precision@10: share of recommended zones that were in the actual top 10.",
            height=22,
        ),
        Panel(
            "Expected shortage next hour (trips)",
            "Where should taxis go?",
            zone_map(
                es(
                    "ml-demand-forecast",
                    {
                        "chart": terms(
                            "zone_id",
                            300,
                            top={
                                "top_hits": {
                                    "size": 1,
                                    "sort": [{"forecast_made_at": "desc"}],
                                    "_source": ["predicted", "supply_30m"],
                                }
                            },
                        )
                    },
                    where=[term("horizon", 1), term("model_name", "lightgbm")],
                ),
                f"max({LATEST}.predicted - {LATEST}.supply_30m, 0)",
                "Shortage",
                "reds",
            ),
            width=32,
            height=22,
        ),
        Panel(
            "Top 10 zones to send taxis to",
            "Where to send taxis, and why?",
            table(
                data(
                    es(
                        "dispatch-recommendations",
                        size=10,
                        sort=[{"forecast_made_at": "desc"}, {"rank": "asc"}],
                    ),
                    HITS,
                ),
                [
                    ("rank", "#", 4),
                    ("zone", "Zone", 27),
                    ("when", "Simulated time", 14),
                    ("pred", "Forecast trips", 10, "right"),
                    ("supply", "Free taxis", 9, "right"),
                    ("gap", "Shortage", 9, "right"),
                    ("why", "Reason", 40),
                ],
                [
                    {"calculate": src("rank"), "as": "rank"},
                    {
                        "calculate": f"{src('zone_name')} + ' (' + {src('borough')} + ')'",
                        "as": "zone",
                    },
                    {
                        "calculate": f"replace(substring({src('window_start')}, 0, 16), 'T', ' ')",
                        "as": "when",
                    },
                    {"calculate": f"format({src('predicted')}, '.0f')", "as": "pred"},
                    {"calculate": src("supply_30m"), "as": "supply"},
                    {"calculate": f"format({src('expected_gap')}, '.0f')", "as": "gap"},
                    {"calculate": REASONS, "as": "why"},
                ],
                sort=[{"field": "rank"}],
            ),
            width=48,
            height=13,
        ),
        Panel(
            "Forecast vs actual, last 3 simulated days (trips/hour)",
            "How close is the forecast to actual demand?",
            chart(
                data(
                    es(
                        "ml-demand-forecast",
                        {
                            "chart": histogram(
                                "window_start", "hour", p=total("predicted"), a=total("actual")
                            )
                        },
                        where=[term("horizon", 1), term("model_name", "lightgbm")],
                    )
                ),
                {"type": "line", "point": {"size": 14}},
                {
                    "x": {
                        **t("at", "Simulated time (New York)"),
                        "axis": {"format": "%b %d %H:%M", "tickCount": 6},
                    },
                    "detail": SEGMENT,
                    "y": q("value", "Trips/hour", ",.0f"),
                    "color": {
                        **n("series", None),
                        "scale": {"domain": ["actual", "forecast"], "range": [MUTED, BAD]},
                    },
                    "tooltip": [
                        {**t("at"), "format": "%b %d %H:%M"},
                        n("series", "Series"),
                        q("value", "Trips", ",.0f"),
                    ],
                },
                [
                    *recent(ny(), 72),
                    {"calculate": "datum.p.value", "as": "forecast"},
                    {"calculate": "datum.a.value", "as": "actual"},
                    {"fold": ["forecast", "actual"], "as": ["series", "value"]},
                    # bỏ giờ chưa chấm điểm hoặc luồng dừng (cả thành phố 0 chuyến)
                    {"filter": "datum.value > 0"},
                    *gaps("datum.at", 1.5 * HOUR_MS, "series"),
                ],
            ),
            width=24,
        ),
        Panel(
            "Forecast error per hour, last 3 simulated days (WAPE %)",
            "When is the forecast least accurate?",
            line(
                es(
                    "ml-forecast-error",
                    size=1000,
                    sort=[{"processed_at": "desc"}],
                    where=[term("horizon", 1)],
                ),
                "WAPE (%)",
                HITS,
                [
                    # wape rỗng khi thực tế bằng 0 (luồng dừng)
                    {"filter": f"isValid({src('wape')})"},
                    *recent(ny(src("window_start")), 72),
                    {"calculate": f"{src('wape')} * 100", "as": "value"},
                ],
                axis={"format": "%b %d %H:%M", "tickCount": 6},
                gap=1.5 * HOUR_MS,
            ),
            width=24,
        ),
        Panel(
            "Precision@10, last 3 simulated days (%)",
            "How often do recommendations match real demand?",
            line(
                es(
                    "dispatch-recommendations",
                    {
                        "chart": histogram(
                            "window_start", "hour", m=mean("precision_at_10"), a=total("actual")
                        )
                    },
                ),
                "% of 10 zones correct",
                transform=[
                    {"filter": "isValid(datum.m.value) && datum.a.value > 0"},
                    *recent(ny(), 72),
                    {"calculate": "datum.m.value * 100", "as": "value"},
                ],
                axis={"format": "%b %d %H:%M", "tickCount": 6},
                gap=1.5 * HOUR_MS,
                scale={"domain": [0, 100]},
            ),
            width=24,
        ),
        Panel(
            "Model drift: 24-hour WAPE, last 7 simulated days (%)",
            "Is the error above the retraining limit?",
            drift_chart(),
            width=24,
        ),
    ],
    controls=[("dispatch-recommendations", "borough", "Borough")],
    live=True,
)


# ---------- K4: crawler và nguồn ----------
REASON_NAMES = ["invalid value", "column count", "invalid xml"]
K4 = Dashboard(
    4,
    "Crawlers & Data Sources",
    [
        notes(
            "- Line charts show the last 5 simulated days, in New York time.",
            "- `mh` sends only a few trips per day, so it stays close to zero.",
            "- HTTP errors are injected on purpose; the crawlers retry automatically.",
            "- Gaps appear only when a source no longer keeps the data.",
            "- Corrections and cancellations replace the original trip.",
        ),
        Panel(
            "Trips per hour by source",
            "Is every source sending data?",
            chart(
                data(
                    es(
                        "realtime-trips",
                        {"chart": live_buckets("pickup_datetime", "1h", s=terms("source", 5))},
                        time=False,
                    )
                ),
                {"type": "line", "point": {"size": 14}},
                {
                    "x": {**t("at", "Simulated time (New York)"), "axis": DAY_AXIS},
                    "detail": SEGMENT,
                    "y": q("value", "Trips/hour", ",.0f"),
                    "color": color("source", "Source", ["curb", "cmt", "mh"]),
                    "tooltip": [
                        {**t("at", "Hour from"), "format": "%b %d %H:%M"},
                        n("source", "Source"),
                        q("value", "Trips/hour", ",.0f"),
                    ],
                },
                [
                    *recent(ny(), 5 * 24),
                    COMPLETE,
                    *flat("s.buckets", source="datum.b.key", value="datum.b.doc_count"),
                    # mh có thể vắng nhiều giờ vì ít chuyến
                    *gaps("datum.at", 24 * HOUR_MS, "source"),
                ],
            ),
            width=32,
        ),
        Panel(
            "HTTP errors by source",
            "Which sources limit requests or fail?",
            chart(
                data(
                    es(
                        "crawler-metrics",
                        {
                            "chart": terms(
                                "source",
                                5,
                                e429=total("errors_429"),
                                e5xx=total("errors_5xx"),
                                net=total("errors_network"),
                            )
                        },
                    )
                ),
                "bar",
                {
                    "y": n("key", "Source"),
                    "x": q("value", "Errors"),
                    "color": palette("kind", "Error", "429", "5xx", "network"),
                    "tooltip": [
                        n("key", "Source"),
                        n("kind", "Error"),
                        q("value", "Errors", ",.0f"),
                    ],
                },
                [
                    {"fold": ["429", "5xx", "network"], "as": ["kind", "_k"]},
                    {
                        "calculate": "datum.kind === '429' ? datum.e429.value"
                        " : datum.kind === '5xx' ? datum.e5xx.value : datum.net.value",
                        "as": "value",
                    },
                ],
            ),
        ),
        Panel(
            "Curb API crawl lag (simulated minutes)",
            "Is the crawler keeping up with the API?",
            chart(
                data(
                    es(
                        "crawler-metrics",
                        # virtual_now đã là giờ New York không kèm múi giờ
                        {
                            "chart": {
                                "date_histogram": {
                                    "field": "virtual_now",
                                    "fixed_interval": "1h",
                                    "min_doc_count": 1,
                                },
                                "aggs": {"m": mean("crawl_lag_seconds")},
                            }
                        },
                        time=False,
                        where=[term("source", "curb")],
                    )
                ),
                {
                    "type": "line",
                    "point": {"size": 14, "color": COLORS["curb"]},
                    "color": COLORS["curb"],
                },
                {
                    "x": {**t("at", "Simulated time (New York)"), "axis": DAY_AXIS},
                    "detail": SEGMENT,
                    "y": q("value", "Simulated minutes"),
                    "tooltip": [
                        {**t("at", "Hour from"), "format": "%b %d %H:%M"},
                        q("value", "Simulated minutes", ",.1f"),
                    ],
                },
                [
                    *recent(ny(), 5 * 24),
                    COMPLETE,
                    {"calculate": "datum.m.value / 60", "as": "value"},
                    {"filter": "isValid(datum.m.value)"},
                    *gaps("datum.at", 1.5 * HOUR_MS),
                ],
            ),
        ),
        Panel(
            "Rejected records by source and reason",
            "Which source sends corrupt data, and why?",
            chart(
                data(es("dlq-records", {"chart": terms("source", 5, r=terms("reason", 10))})),
                "bar",
                {
                    "y": n("key", "Source"),
                    "x": q("value", "Records"),
                    "color": palette("reason", "Reason", *REASON_NAMES),
                    "tooltip": [n("key", "Source"), n("reason", "Reason"), q("value", "Records")],
                },
                flat("r.buckets", reason=words("datum.b.key"), value="datum.b.doc_count"),
            ),
        ),
        Panel(
            "Corrected and cancelled trips by source",
            "Which source sends the most corrections?",
            chart(
                data(
                    es(
                        "realtime-trips",
                        {
                            "chart": terms(
                                "source",
                                5,
                                voided={"filter": term("record_status", "voided")},
                                # huỷ cũng tăng version: không đếm vào phần đã sửa
                                fixed={
                                    "filter": {
                                        "bool": {
                                            "filter": {"range": {"record_version": {"gt": 1}}},
                                            "must_not": term("record_status", "voided"),
                                        }
                                    }
                                },
                            )
                        },
                    )
                ),
                "bar",
                {
                    "y": n("key", "Source"),
                    "x": q("value", "Trips"),
                    "color": palette("kind", "Type", "corrected", "cancelled"),
                    "tooltip": [n("key", "Source"), n("kind", "Type"), q("value", "Trips")],
                },
                [
                    {"fold": ["cancelled", "corrected"], "as": ["kind", "_k"]},
                    {
                        "calculate": "datum.kind === 'cancelled' ? datum.voided.doc_count"
                        " : datum.fixed.doc_count",
                        "as": "value",
                    },
                ],
            ),
        ),
        Panel(
            "Reconciliation with the source, first replay week (records)",
            "Does the crawled data match the source?",
            table(
                data(
                    es(
                        "crawler-reconcile",
                        {
                            "chart": terms(
                                "source",
                                5,
                                expected=total("expected"),
                                missing=total("missing"),
                                extra=total("extra"),
                                wrong=total("wrong_final_version"),
                                duplicates=total("duplicates"),
                                corrupt=total("corrupt_in_dlq"),
                            )
                        },
                        time=False,
                    )
                ),
                [
                    ("key", "Source", 12),
                    ("expected", "Expected", 14, "right"),
                    ("missing", "Missing", 12, "right"),
                    ("extra", "Extra", 11, "right"),
                    ("wrong", "Wrong version", 17, "right"),
                    ("duplicates", "Duplicates removed", 19, "right"),
                    ("corrupt", "Corrupt, rejected", 17, "right"),
                ],
                [
                    {"calculate": "datum.expected.value", "as": "order"},
                    *(
                        {"calculate": f"format(datum.{name}.value, ',.0f')", "as": name}
                        for name in (
                            "expected",
                            "missing",
                            "extra",
                            "wrong",
                            "duplicates",
                            "corrupt",
                        )
                    ),
                ],
                rows=5,
                sort=[{"field": "order", "order": "descending"}],
            ),
            width=32,
        ),
        Panel(
            "Catch-up after Curb API outages (whole replay)",
            "Have the crawlers recovered from outages?",
            stat(
                data(
                    es(
                        "crawler-metrics",
                        {
                            "chart": terms(
                                "source",
                                5,
                                started=total("catchup_jobs_started"),
                                done=total("catchup_jobs_done"),
                                records=total("catchup_records"),
                            )
                        },
                        time=False,
                        where=[term("source", "curb")],
                    )
                ),
                [
                    {
                        "calculate": "[datum.done.value + ' / ' + datum.started.value"
                        " + ' jobs done', format(datum.records.value, ',') + ' trips']",
                        "as": "label",
                    }
                ],
            ),
            height=9,
        ),
        Panel(
            "Unrecoverable data gaps (whole replay)",
            "Which source lost data, and when?",
            table(
                data(es("crawler-gaps", size=20, time=False, sort=[{"@timestamp": "desc"}]), HITS),
                [
                    ("source", "Source", 12),
                    ("start", "From (simulated)", 25),
                    ("end", "To (simulated)", 25),
                    ("reason", "Reason", 38),
                ],
                [
                    {"calculate": src("source"), "as": "source"},
                    {
                        "calculate": f"replace(substring({src('gap_start')}, 0, 16), 'T', ' ')",
                        "as": "start",
                    },
                    {
                        "calculate": f"replace(substring({src('gap_end')}, 0, 16), 'T', ' ')",
                        "as": "end",
                    },
                    {"calculate": src("reason"), "as": "reason"},
                ],
            ),
            width=32,
            height=9,
        ),
    ],
    time_from="now-3h",
    live=True,
)


# ---------- K5: lambda và pipeline ----------
def when(name):
    return {
        "calculate": f"isValid({src(name)})"
        f" ? replace(substring({src(name)}, 0, 16), 'T', ' ') : '—'",
        "as": name,
    }


K5 = Dashboard(
    5,
    "Lambda & Pipeline",
    [
        notes(
            "- Batch serves data before the cutoff; the speed layer serves everything after it.",
            "- The two layers meet at the cutoff with no overlap and no gap.",
            "- A batch is published only if it passes the quality gate.",
        ),
        Panel(
            "Batch runs",
            "Did the latest batch succeed, and how long did it take?",
            table(
                data(es("batch-runs", size=10, sort=[{"started_at": "desc"}]), HITS),
                [
                    ("trigger", "Trigger", 18),
                    ("status", "Status", 16),
                    ("minutes", "Minutes", 14, "right"),
                    ("batch_cutoff", "Cutoff (simulated)", 28),
                ],
                [
                    {"calculate": f"split({src('run_id')}, '__')[0]", "as": "trigger"},
                    {"calculate": src("status"), "as": "status"},
                    when("batch_cutoff"),
                    {
                        "calculate": f"isValid({src('finished_at')})"
                        f" ? format((toDate({src('finished_at')})"
                        f" - toDate({src('started_at')})) / 60000, '.1f') : '—'",
                        "as": "minutes",
                    },
                ],
                tones={"status": {"success": GOOD, "failed": BAD}},
            ),
            width=32,
        ),
        Panel(
            "Current cutoff and serving indices",
            "What does each layer serve?",
            table(
                data(es("lambda-state", size=5, sort=[{"updated_at": "desc"}]), HITS),
                [("item", "Item", 32), ("v", "Value", 68)],
                [
                    {
                        "fold": [
                            "batch_cutoff",
                            "batch_index",
                            "realtime_index",
                            "kpi_index",
                        ],
                        "as": ["k", "_k"],
                    },
                    {
                        "calculate": "{batch_cutoff: 'Batch cutoff', batch_index: 'Batch index',"
                        " realtime_index: 'Real-time index', kpi_index: 'KPI index'}"
                        "[datum.k]",
                        "as": "item",
                    },
                    # bỏ hậu tố mã phiên bản của index, rút gọn thời điểm
                    {
                        "calculate": "test(/^20/, datum._source[datum.k])"
                        " ? replace(substring(datum._source[datum.k], 0, 16), 'T', ' ')"
                        " : replace(datum._source[datum.k], /-r[0-9a-f]{20,}$/, '')",
                        "as": "v",
                    },
                ],
                rows=5,
            ),
        ),
        Panel(
            "Trips per hour around the batch cutoff",
            "Is the batch-to-real-time handoff seamless?",
            handoff_chart(),
            width=32,
        ),
        Panel(
            "Quality gate: warnings and errors",
            "Did the batch pass the quality gate?",
            table(
                data(
                    es(
                        "dq-checks",
                        size=200,
                        sort=[{"checked_at": {"order": "desc", "unmapped_type": "date"}}],
                    ),
                    HITS,
                ),
                [
                    ("level", "Level", 11),
                    ("period", "Month", 12),
                    ("source", "Source", 12),
                    ("check", "Check", 38),
                    ("worst", "Highest value", 15, "right"),
                    ("runs", "Runs", 12, "right"),
                ],
                [
                    {"filter": f"{src('kind')} === 'issue'"},
                    {"calculate": src("level"), "as": "level"},
                    {"calculate": src("period"), "as": "period"},
                    {"calculate": f"replace({src('source')}, 'tlc_', '')", "as": "source"},
                    {
                        "calculate": f"replace(replace({src('check')}, 'flag:', 'share of '),"
                        " 'psi:', 'distribution shift of ')",
                        "as": "check",
                    },
                    {"calculate": words("datum.check"), "as": "check"},
                    {"calculate": src("value"), "as": "value"},
                    {"calculate": f"{src('level')} === 'error' ? 0 : 1", "as": "order"},
                    # mỗi lần chạy batch lặp lại cùng cảnh báo: gộp và đếm số lần
                    {
                        "type": "aggregate",
                        "groupby": ["order", "level", "period", "source", "check"],
                        "ops": ["count", "max"],
                        "fields": [None, "value"],
                        "as": ["runs", "worst"],
                    },
                    {"calculate": "format(datum.worst, '.3f')", "as": "worst"},
                ],
                rows=12,
                sort=[{"field": "order"}, {"field": "period"}],
                tones={"level": {"error": BAD}},
            ),
            width=32,
        ),
        Panel(
            "Quality gate runs (all time)",
            "How many runs passed the gate?",
            stat(
                data(es("dq-checks", {"chart": terms("status.keyword", 5)})),
                [
                    {"calculate": "datum.key === 'success' ? datum.doc_count : 0", "as": "ok"},
                    {
                        "aggregate": [
                            {"op": "sum", "field": "ok", "as": "ok"},
                            {"op": "sum", "field": "doc_count", "as": "all"},
                        ]
                    },
                    {"calculate": "datum.ok + ' / ' + datum.all + ' passed'", "as": "label"},
                ],
            ),
        ),
    ],
    live=True,
)


# ---------- K6: tài xế và tip ----------
def weighted(name, weight="trips"):
    return {"weighted_avg": {"value": {"field": name}, "weight": {"field": weight}}}


def by_hour(where, **aggs):
    """Bucket theo giờ New York trên realtime-trips (speed layer)."""
    return es(
        "realtime-trips",
        {"chart": histogram("pickup_datetime", "hour", **aggs)},
        where=where,
    )


HOUR = {"calculate": "toNumber(substring(datum.key_as_string, 11, 13))", "as": "hour"}
CARD = term("payment_type_name", "credit_card")
MIN_TRIPS = 100  # ít chuyến hơn thì trung bình dao động mạnh, không so sánh
K6 = Dashboard(
    6,
    "Driver Earnings & Tips",
    [
        notes(
            "- Earnings = (fare + tip) ÷ minutes with a passenger, last 8 weeks.",
            "- Waiting time is not included.",
            "- Hourly speed and tips use live trips; tips cover card payments only.",
        ),
        Panel(
            "Earnings by borough and hour, cells with 100+ trips ($/occupied min)",
            "When and where do drivers earn most?",
            heatmap(
                data(
                    es(
                        "batch-earnings_zone_hour",
                        {
                            "chart": terms(
                                "borough",
                                10,
                                h=terms(
                                    "hour", 24, m=weighted("earn_per_min"), trips=total("trips")
                                ),
                            )
                        },
                        where=[
                            {
                                "terms": {
                                    "borough": [
                                        "Manhattan",
                                        "Brooklyn",
                                        "Queens",
                                        "Bronx",
                                        "Staten Island",
                                    ]
                                }
                            }
                        ],
                    )
                ),
                ("hour", "Hour"),
                ("key", "Borough"),
                "value",
                "$/min",
                [
                    *flat("h.buckets", hour="datum.b.key", value="datum.b.m.value"),
                    {"filter": f"datum.b.trips.value >= {MIN_TRIPS}"},
                ],
                scale={"scheme": "greens", "zero": False},
            ),
            width=32,
        ),
        Panel(
            "Airport vs other trips ($/occupied min)",
            "Are airport trips worth it?",
            chart(
                data(
                    es(
                        "batch-earnings_zone_hour",
                        {
                            "chart": {
                                "filters": {
                                    "filters": {
                                        "airport": {"terms": {"zone_id": list(AIRPORTS)}},
                                        "other": {
                                            "bool": {
                                                "must_not": {"terms": {"zone_id": list(AIRPORTS)}}
                                            }
                                        },
                                    }
                                },
                                "aggs": {"h": terms("hour", 24, m=weighted("earn_per_min"))},
                            }
                        },
                    ),
                    "aggregations.chart.buckets",
                ),
                {"type": "line", "point": {"size": 10}},
                {
                    "x": HOUR_AXIS,
                    "y": q("value", "$/min", ".2f"),
                    "color": palette("area", "Pickup zone", "airport", "other"),
                    "tooltip": [{"field": "hour"}, n("area", "Area"), q("value", "$/min", ".2f")],
                },
                [
                    {"fold": ["airport", "other"], "as": ["area", "bucket"]},
                    *flat("bucket.h.buckets", hour="datum.b.key", value="datum.b.m.value"),
                ],
            ),
            width=24,
        ),
        Panel(
            "Best-paying zones, 100+ trips: estimate and 95% interval ($/min)",
            "Which zones and hours reliably pay well?",
            chart(
                data(
                    es(
                        "analytics-earnings",
                        size=15,
                        where=[term("reliable", True), {"range": {"trips": {"gte": MIN_TRIPS}}}],
                        sort=[{"ci_low": "desc"}],
                    ),
                    HITS,
                ),
                None,
                {
                    "y": n(
                        "label",
                        "Zone · hour · day type",
                        # cùng tiêu chí với truy vấn: cận dưới cao nhất
                        {"field": "low", "op": "max", "order": "descending"},
                    ),
                    "tooltip": [
                        n("label", "Zone · hour"),
                        q("low", "Lower bound", ".2f"),
                        q("mid", "Estimate", ".2f"),
                        q("high", "Upper bound", ".2f"),
                        q("trips", "Trips"),
                    ],
                },
                [
                    {
                        "calculate": f"{src('zone_name')} + ' · ' + format({src('hour')}, '02d')"
                        f" + ':00 · ' + {src('day_type')}",
                        "as": "label",
                    },
                    {"calculate": src("ci_low"), "as": "low"},
                    {"calculate": src("ci_high"), "as": "high"},
                    {"calculate": src("earn_per_min"), "as": "mid"},
                    {"calculate": src("trips"), "as": "trips"},
                ],
                layer=[
                    {
                        "mark": {"type": "rule", "strokeWidth": 2, "color": MUTED},
                        "encoding": {
                            "x": {**q("low", "$/min"), "scale": {"zero": False}},
                            "x2": {"field": "high"},
                        },
                    },
                    {
                        "mark": {"type": "point", "filled": True, "size": 70, "color": "#4c78a8"},
                        "encoding": {"x": q("mid", "$/min")},
                    },
                ],
            ),
            width=24,
        ),
        Panel(
            "Average speed by pickup hour (mph)",
            "When is traffic lightest?",
            chart(
                data(
                    by_hour(
                        [term("is_valid_duration", True)],
                        d=total("trip_distance"),
                        m=total("trip_duration_min"),
                    )
                ),
                "bar",
                {
                    "x": HOUR_AXIS,
                    "y": q("mph", "mph", ".1f"),
                    "tooltip": [{"field": "hour"}, q("mph", "mph", ".1f")],
                },
                [
                    HOUR,
                    {"calculate": "datum.d.value", "as": "miles"},
                    {"calculate": "datum.m.value", "as": "minutes"},
                    {
                        "aggregate": [
                            {"op": "sum", "field": "miles", "as": "miles"},
                            {"op": "sum", "field": "minutes", "as": "minutes"},
                        ],
                        "groupby": ["hour"],
                    },
                    {"calculate": "datum.miles / max(datum.minutes / 60, 0.001)", "as": "mph"},
                ],
            ),
        ),
        Panel(
            "Tip rate by pickup hour, card trips (% of fare)",
            "When do passengers tip more?",
            chart(
                data(by_hour([CARD], tip=total("tip_amount"), fare=total("fare_amount"))),
                {"type": "line", "point": True},
                {
                    "x": HOUR_AXIS,
                    "y": {**q("pct", "% of fare", ".0f"), "scale": {"zero": False}},
                    "tooltip": [{"field": "hour"}, q("pct", "Tip %", ".1f")],
                },
                [
                    HOUR,
                    {"calculate": "datum.tip.value", "as": "tips"},
                    {"calculate": "datum.fare.value", "as": "fares"},
                    {
                        "aggregate": [
                            {"op": "sum", "field": "tips", "as": "tips"},
                            {"op": "sum", "field": "fares", "as": "fares"},
                        ],
                        "groupby": ["hour"],
                    },
                    {"calculate": "100 * datum.tips / max(datum.fares, 0.01)", "as": "pct"},
                ],
            ),
        ),
        Panel(
            "Card trips without a tip by borough (%)",
            "Where do passengers skip the tip?",
            zone_bars(
                es(
                    "realtime-trips",
                    {"chart": terms("pu_location_id", 300, none={"filter": term("tip_amount", 0)})},
                    where=[CARD],
                ),
                [
                    zone_lookup(),
                    {"filter": "datum.z"},
                    {"calculate": "datum.z._source.borough", "as": "borough"},
                    {
                        "type": "aggregate",
                        "groupby": ["borough"],
                        "fields": ["doc_count", "none.doc_count"],
                        "ops": ["sum", "sum"],
                        "as": ["trips", "none"],
                    },
                    {"filter": f"datum.trips >= {MIN_TRIPS}"},
                ],
                "datum.borough + ' (' + format(datum.trips, '.3~s') + ' trips)'",
                "100 * datum.none / datum.trips",
                "% without tip",
                ".1f",
            ),
        ),
        Panel(
            "Tip rate over time (% of fare)",
            "How has tipping changed over time?",
            annotate(
                chart(
                    data(
                        es(
                            "batch-daily_kpi",
                            {"chart": histogram("window_start", "month", m=mean("tip_pct"))},
                        )
                    ),
                    {"type": "line"},
                    {
                        "x": MONTH,
                        "y": {**q("value", "% of fare", ".0f"), "scale": {"zero": False}},
                        "tooltip": [MONTH_TIP, q("value", "Tip %", ".1f")],
                    },
                    [
                        # tháng chứa batch_cutoff chưa đủ ngày
                        {"joinaggregate": [{"op": "max", "field": "key", "as": "last"}]},
                        {"filter": "datum.key < datum.last"},
                        AT,
                        {"calculate": "datum.m.value * 100", "as": "value"},
                    ],
                )
            ),
            width=48,
        ),
    ],
    controls=[("batch-earnings_zone_hour", "borough", "Borough")],
)


# ---------- K7: gian lận và bất thường ----------
TRIP_ALERT = term("kind.keyword", "trip")
# zone không có trên bản đồ (zone_points)
ZONE_NAME = (
    "datum.z ? datum.z._source.zone : datum.key === 1 ? 'Newark Airport'"
    " : datum.key === 265 ? 'Outside NYC' : 'Unknown zone'"
)
K7 = Dashboard(
    7,
    "Suspicious Trips & Anomalies",
    [
        notes(
            "- Score = number of quality rules a trip breaks, such as speed, amount or distance.",
            "- Unusual days are explained by holidays, weather or policy changes where possible.",
            "- 17–18 Sep 2022: trips are missing from the TLC file, demand did not really fall.",
            "- March 2020 (COVID-19) and days next to holidays are shown as unexplained.",
            height=18,
        ),
        Panel(
            "Most suspicious trips (score = rules broken)",
            "Which trips should be checked first?",
            table(
                data(
                    es(
                        "realtime-alerts",
                        size=500,
                        where=[TRIP_ALERT],
                        sort=[{"window_start": "desc"}],
                    ),
                    HITS,
                ),
                [
                    ("score", "Score", 7, "right"),
                    ("when", "Simulated time", 17),
                    ("zone", "Pickup zone", 20),
                    ("rules", "Broken rules", 38),
                    ("trip", "Trip ID", 18),
                ],
                [
                    {"calculate": f"length({src('rules')})", "as": "score"},
                    {"calculate": src("trip_uid"), "as": "trip"},
                    {
                        "calculate": f"replace(substring({src('window_start')}, 0, 16), 'T', ' ')",
                        "as": "when",
                    },
                    {"calculate": words(f"join({src('rules')}, ', ')"), "as": "rules"},
                    {"calculate": src("zone_id"), "as": "key"},
                    zone_lookup(),
                    {"calculate": ZONE_NAME, "as": "zone"},
                ],
                rows=12,
                sort=[
                    {"field": "score", "order": "descending"},
                    {"field": "when", "order": "descending"},
                ],
            ),
            width=32,
            height=18,
        ),
        Panel(
            "Suspicious trips per hour, last 7 simulated days",
            "Do suspicious trips follow a daily pattern?",
            line(
                es(
                    "realtime-alerts",
                    {"chart": histogram("window_start", "hour")},
                    where=[TRIP_ALERT],
                ),
                "Trips/hour",
                transform=[
                    # giờ 0 cảnh báo là lúc luồng dừng; giờ cuối chưa đủ 60 phút
                    {"filter": "datum.doc_count > 0"},
                    *recent(ny(), 7 * 24),
                    {"filter": "+datum.at < +datum._end"},
                    {"calculate": "datum.doc_count", "as": "value"},
                ],
                gap=1.5 * HOUR_MS,
            ),
            width=48,
        ),
        Panel(
            "Suspicious trips by pickup zone, top 12",
            "Where are suspicious trips concentrated?",
            zone_bars(
                es("realtime-alerts", {"chart": terms("zone_id", 12)}, where=[TRIP_ALERT]),
                [zone_lookup()],
                ZONE_NAME,
                "datum.doc_count",
                "Trips",
            ),
        ),
        Panel(
            "Unusual days, city-wide (z-score: distance from normal)",
            "Which days were unusual, and why?",
            chart(
                data(
                    es(
                        "events",
                        size=2000,
                        where=[term("scope.keyword", "city"), term("grain.keyword", "1d")],
                        source=["window_start", "z_score", "reason", "pickups", "expected"],
                    ),
                    HITS,
                ),
                {"type": "point", "filled": True, "size": 40},
                {
                    "x": {**t("at", "Date"), "axis": MONTH_AXIS},
                    "y": q("_source.z_score", "z-score"),
                    "color": palette(
                        "cause",
                        "Cause",
                        "holiday",
                        "bad weather",
                        "policy change",
                        other="unexplained",
                    ),
                    "tooltip": [
                        {**t("at", "Date"), "format": "%Y-%m-%d"},
                        n("_source.reason", "Label"),
                        q("_source.z_score", "z", ".1f"),
                        q("_source.pickups", "Trips", ",.0f"),
                        q("_source.expected", "Expected", ",.0f"),
                    ],
                },
                [
                    {"calculate": ny("datum._source.window_start"), "as": "at"},
                    {
                        "calculate": f"{src('reason')} === 'unexplained' ? 'unexplained'"
                        f" : test(/severe_weather/, {src('reason')}) ? 'bad weather'"
                        f" : test(/fare_increase|congestion/, {src('reason')}) ? 'policy change'"
                        " : 'holiday'",
                        "as": "cause",
                    },
                ],
            ),
            width=32,
        ),
        Panel(
            "Largest anomalies without a known cause",
            "Which days need investigation?",
            table(
                data(
                    es(
                        "events",
                        size=10,
                        where=[
                            term("scope.keyword", "city"),
                            term("grain.keyword", "1d"),
                            term("reason", "unexplained"),
                        ],
                        sort=[
                            {
                                "_script": {
                                    "type": "number",
                                    "order": "desc",
                                    "script": "Math.abs(doc['z_score'].value)",
                                }
                            }
                        ],
                    ),
                    HITS,
                ),
                [
                    ("day", "Date", 28),
                    ("z", "z-score", 20, "right"),
                    ("pk", "Actual", 26, "right"),
                    ("exp", "Expected", 26, "right"),
                ],
                [
                    {"calculate": f"substring({src('window_start')}, 0, 10)", "as": "day"},
                    {"calculate": f"format({src('z_score')}, '.1f')", "as": "z"},
                    {"calculate": f"format({src('pickups')}, ',.0f')", "as": "pk"},
                    {"calculate": f"format({src('expected')}, ',.0f')", "as": "exp"},
                ],
            ),
        ),
        Panel(
            "Demand alerts per day, last 7 full simulated days",
            "Are alerts mostly above or below normal?",
            chart(
                data(
                    es(
                        "realtime-alerts",
                        {"chart": histogram("window_start", "day", d=terms("direction", 2))},
                        where=[term("kind.keyword", "demand")],
                    )
                ),
                "bar",
                {
                    "x": {
                        **n("day", "Simulated day", {"field": "at", "op": "min"}),
                        "axis": {"labelAngle": 0},
                    },
                    "y": {
                        **q("signed", "Alerts (below normal ↓, above normal ↑)"),
                        "axis": {"labelExpr": "format(abs(datum.value), ',')"},
                    },
                    "color": palette("dir", None, "below normal", "above normal"),
                    "tooltip": [
                        n("day", "Day"),
                        n("dir", "Demand"),
                        q("value", "Alerts", ",.0f"),
                    ],
                },
                [
                    *recent(ny(), 8 * 24),
                    {"filter": "+datum.at < +datum._end"},
                    {"calculate": "timeFormat(datum.at, '%b %d')", "as": "day"},
                    *flat(
                        "d.buckets",
                        dir="datum.b.key === 'low' ? 'below normal' : 'above normal'",
                        value="datum.b.doc_count",
                        signed="datum.b.key === 'low' ? -datum.b.doc_count : datum.b.doc_count",
                    ),
                ],
            ),
            width=32,
        ),
    ],
    live=True,
)


# ---------- K8: nền tảng dashboard ----------
CONVENTIONS = "\n".join(
    [
        "**Dashboards as code**: generated by one script and rebuilt with one command.",
        "",
        "**Time**: every chart uses the trip time in the dataset (New York).",
        "",
        "**Colors**: Curb blue, CMT orange, Myle green, portal purple; batch blue, real-time red.",
        "",
        "**Panels**: units are in the title; dashed lines mark the events listed here.",
        "",
        "**Drill-down**: open any flagged trip in the table below.",
    ]
)
K8 = Dashboard(
    8,
    "Dashboard Guide & Drill-Down",
    [
        Panel(
            "Conventions",
            "Shared conventions",
            markdown=CONVENTIONS,
            width=16,
        ),
        Panel(
            "Events marked on charts",
            "Which events do the dashed lines show?",
            table(
                {"values": [{"date": d, "label": label} for d, label in EVENTS]},
                [("date", "Date", 40), ("label", "Event", 60)],
            ),
            width=12,
        ),
        Panel(
            "Causes of unusual demand",
            "Which causes are most common?",
            table(
                data(es("events", {"chart": terms("reason", 15)})),
                [
                    ("cause", "Cause", 60),
                    ("events", "Events", 20, "right"),
                    ("pct", "Share", 20, "right"),
                ],
                [
                    {
                        "type": "joinaggregate",
                        "ops": ["sum"],
                        "fields": ["doc_count"],
                        "as": ["total"],
                    },
                    {"calculate": words("datum.key"), "as": "cause"},
                    {"calculate": "format(datum.doc_count, ',')", "as": "events"},
                    {"calculate": "format(datum.doc_count / datum.total, '.2%')", "as": "pct"},
                ],
                rows=15,
                sort=[{"field": "doc_count", "order": "descending"}],
            ),
            width=20,
        ),
        Panel(
            "Flagged trips (drill-down)",
            "Details of each flagged trip",
            search={
                "index": "realtime-trips",
                "query": "dq_flags:*",
                "columns": [
                    "trip_uid",
                    "source",
                    "pu_location_id",
                    "do_location_id",
                    "fare_amount",
                    "trip_distance",
                    "dq_flags",
                    "record_status",
                ],
                "sort": [["pickup_datetime", "desc"]],
            },
            width=48,
            height=20,
        ),
    ],
)

CLOCK_ID = "nyc-taxi-clock"
CLOCK_HEIGHT = 3


def clock():
    """Đồng hồ giả lập: giờ ảo crawler ghi gần nhất, chạy tiếp theo tốc độ phát lại."""

    def text(value, x, size, align="left", **extra):
        style = {"x": x, "y": {"signal": "height / 2"}, "text": {"signal": value}, **extra}
        fixed = {"baseline": "middle", "fontSize": size, "align": align}
        style |= {name: {"value": setting} for name, setting in fixed.items()}
        return {"type": "text", "from": {"data": "rows"}, "encode": {"update": style}}

    latest = es(
        "crawler-metrics",
        size=5,
        sort=[{"@timestamp": "desc"}],
        time=False,
        context=False,
        where=[term("source", "curb"), {"exists": {"field": "virtual_now"}}],
        source=["@timestamp", "virtual_now"],
    )
    spec = vega(
        data(latest, HITS),
        [
            {
                "calculate": f"+toDate(substring({src('virtual_now')}, 0, 23) + 'Z')",
                "as": "virtual",
            },
            {"calculate": f"+toDate({src('@timestamp')})", "as": "seen"},
            {
                "type": "aggregate",
                "fields": ["virtual", "virtual", "seen", "seen"],
                "ops": ["min", "max", "min", "max"],
                "as": ["from", "virtual", "since", "seen"],
            },
            {
                "calculate": "round((datum.virtual - datum.from) / (datum.seen - datum.since))",
                "as": "speed",
            },
            # so với lúc tải: dashboard mở lâu không làm mới vẫn chạy tiếp
            {"calculate": "loaded - datum.seen > 90000", "as": "paused"},
            {
                "calculate": "datum.virtual"
                " + (datum.paused ? 0 : datum.speed * max(0, now - datum.seen))",
                "as": "at",
            },
        ],
        [
            text("'Simulated time now (New York)'", {"value": 8}, 14, fill={"value": MUTED}),
            {
                **text("utcFormat(datum.at, '%a, %b %d, %Y   %H:%M')", {"value": 232}, 24),
                "style": "guide-label",
            },
            text(
                "datum.paused ? '● Replay paused' : '● Live replay, 1 hour = '"
                " + format(3600 / datum.speed, '.0f') + ' seconds'",
                {"signal": "width - 8"},
                14,
                "right",
                fill={"signal": f"datum.paused ? '{BAD}' : '{GOOD}'"},
            ),
        ],
    )
    spec["signals"] = [
        {"name": "loaded", "init": "now()"},
        {"name": "now", "init": "now()", "on": [{"events": "timer{1000}", "update": "now()"}]},
    ]
    return Panel("Simulated clock", "What time is it in the replay?", spec, width=48)


DASHBOARDS = [K0, K1, K2, K3, K4, K5, K6, K7, K8]


# ---------- saved objects ----------
def view_id(index):
    return "nyc-taxi-" + index.replace("*", "").replace(",", "-")


def urls(spec):
    """Mọi URL ES trong spec (kể cả trong layer/lookup)."""
    if isinstance(spec, dict):
        if isinstance(spec.get("url"), dict) and "index" in spec["url"]:
            yield spec["url"]
        for value in spec.values():
            yield from urls(value)
    elif isinstance(spec, list):
        for value in spec:
            yield from urls(value)


def panel_indices(panel):
    if panel.search:
        return [panel.search["index"]]
    return sorted({url["index"] for url in urls(panel.spec or {})})


def saved_object(panel, object_id):
    indices = panel_indices(panel)
    description = panel.question + (" | Index: " + ", ".join(indices) if indices else "")
    if panel.search:
        source = {
            "query": {"language": "kuery", "query": panel.search["query"]},
            "filter": [],
            "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
        }
        return {
            "type": "search",
            "id": object_id,
            "attributes": {
                "title": panel.title,
                "description": description,
                "columns": panel.search["columns"],
                "sort": panel.search["sort"],
                "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(source)},
            },
            "references": [
                {
                    "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                    "type": "index-pattern",
                    "id": view_id(panel.search["index"]),
                }
            ],
        }
    if panel.markdown is not None:
        params = {"markdown": panel.markdown, "fontSize": 12, "openLinksInNewTab": False}
        vis = {"title": panel.title, "type": "markdown", "aggs": [], "params": params}
    else:
        vis = {
            "title": panel.title,
            "type": "vega",
            "aggs": [],
            "params": {"spec": json.dumps(panel.spec, ensure_ascii=False)},
        }
    return {
        "type": "visualization",
        "id": object_id,
        "attributes": {
            "title": panel.title,
            "description": description,
            "visState": json.dumps(vis, ensure_ascii=False),
            "uiStateJSON": "{}",
            "version": 1,
            "kibanaSavedObjectMeta": {"searchSourceJSON": "{}"},
        },
        "references": [],
    }


def layout(panels):
    """Xếp panel trái → phải trên lưới 48 cột, xuống dòng khi hết chỗ."""
    x = y = row = 0
    for panel in panels:
        if x + panel.width > 48:
            x, y, row = 0, y + row, 0
        yield {"x": x, "y": y, "w": panel.width, "h": panel.height}
        x += panel.width
        row = max(row, panel.height)


def controls(board):
    panels, refs = {}, []
    for order, (index, name, label) in enumerate(board.controls):
        key = f"control_{order}"
        panels[key] = {
            "order": order,
            "width": "medium",
            "grow": True,
            "type": "optionsListControl",
            "explicitInput": {"id": key, "fieldName": name, "title": label, "selectedOptions": []},
        }
        refs.append(
            {
                "name": f"controlGroup_{key}:optionsListDataView",
                "type": "index-pattern",
                "id": view_id(index),
            }
        )
    group = {
        "controlStyle": "oneLine",
        "chainingSystem": "HIERARCHICAL",
        "panelsJSON": json.dumps(panels),
        "ignoreParentSettingsJSON": json.dumps(
            {
                "ignoreFilters": False,
                "ignoreQuery": False,
                "ignoreTimerange": False,
                "ignoreValidations": False,
            }
        ),
    }
    return group, refs


def objects():
    used = {"crawler-metrics": DATA_VIEWS["crawler-metrics"]}
    yield saved_object(clock(), CLOCK_ID)
    for board in DASHBOARDS:
        panels, refs = [], []
        top = CLOCK_HEIGHT if board.live else 0
        if board.live:
            refs.append({"type": "visualization", "id": CLOCK_ID, "name": "panel_clock"})
            panels.append(
                {
                    "type": "visualization",
                    "panelIndex": "clock",
                    "panelRefName": "panel_clock",
                    "embeddableConfig": {"hidePanelTitles": True},
                    "version": KIBANA_VERSION,
                    "gridData": {"x": 0, "y": 0, "w": 48, "h": CLOCK_HEIGHT, "i": "clock"},
                }
            )
        for position, (panel, grid) in enumerate(
            zip(board.panels, layout(board.panels), strict=True)
        ):
            for index in panel_indices(panel):
                used[index] = DATA_VIEWS[index]
            obj = saved_object(panel, f"nyc-taxi-k{board.number}-p{position}")
            yield obj
            ref = f"panel_{position}"
            refs.append({"type": obj["type"], "id": obj["id"], "name": ref})
            panels.append(
                {
                    "type": obj["type"],
                    "panelIndex": str(position),
                    "panelRefName": ref,
                    "embeddableConfig": {},
                    "version": KIBANA_VERSION,
                    "gridData": {**grid, "y": grid["y"] + top, "i": str(position)},
                }
            )
        attrs = {
            "title": f"K{board.number} | {board.title}",
            "description": f"NYC Taxi Analytics · {board.title}",
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
            "version": 1,
            "timeRestore": True,
            "timeFrom": board.time_from,
            "timeTo": "now",
            "refreshInterval": {"pause": not board.live, "value": 10000},
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps(
                    {"query": {"language": "kuery", "query": ""}, "filter": []}
                )
            },
        }
        if board.controls:
            attrs["controlGroupInput"], control_refs = controls(board)
            refs += control_refs
            for index, _, _ in board.controls:
                used[index] = DATA_VIEWS[index]
        yield {
            "type": "dashboard",
            "id": f"nyc-taxi-k{board.number}",
            "references": refs,
            "attributes": attrs,
        }
    for index, time_field in used.items():
        attrs = {"title": index, "name": index}
        # bảng drill-down hiện time field làm cột đầu: phải là giờ đón khách
        if index == "realtime-trips":
            time_field = "pickup_datetime"
        if time_field:
            attrs["timeFieldName"] = time_field
        yield {"type": "index-pattern", "id": view_id(index), "attributes": attrs, "references": []}
    yield from log_objects()


# Log container cả cụm (Fluent Bit -> svc-logs-*): mở trong Discover, lọc theo service/node
LOG_VIEW = "svc-logs-*"
LOG_SEARCH = "nyc-taxi-logs"


def log_objects():
    yield {
        "type": "index-pattern",
        "id": view_id(LOG_VIEW),
        "attributes": {"title": LOG_VIEW, "name": "svc-logs", "timeFieldName": "@timestamp"},
        "references": [],
    }
    source = {
        "query": {"language": "kuery", "query": ""},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    }
    yield {
        "type": "search",
        "id": LOG_SEARCH,
        "attributes": {
            "title": "Service logs (all nodes)",
            "description": "Output of every container; filter by service, node or source:stderr",
            "columns": ["node", "service", "source", "log"],
            "sort": [["@timestamp", "desc"]],
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(source)},
        },
        "references": [
            {
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
                "id": view_id(LOG_VIEW),
            }
        ],
    }


NY = "America/New_York"
# ẩn banner thu thập số liệu và toast cảnh báo bảo mật của Kibana khi chụp
HIDE_CHROME = """() => {
  document.querySelectorAll('.euiGlobalToastList').forEach(e => e.remove());
  const small = [...document.querySelectorAll('div')].filter(e => {
    const text = (e.innerText || '').trim();
    return text.startsWith('Help us improve') && text.length < 400;
  });
  small.sort((a, b) => b.innerText.length - a.innerText.length);
  if (small.length) small[0].remove();
  const app = document.querySelector('.kbnChromeLayoutApplication');
  return app ? app.scrollHeight : document.body.scrollHeight;
}"""
PANEL_ERRORS = """() => [...document.querySelectorAll('[data-test-subj="embeddablePanel"]')]
  .map(p => [p.querySelector('[data-test-subj="embeddablePanelTitle"]'),
             p.querySelector('.vgaVis__message--err, [data-test-subj="embeddableError"]')])
  .filter(([, err]) => err)
  .map(([title, err]) => (title ? title.innerText : '?') + ': ' + err.innerText.trim())"""


def shrink(path, width):
    """Thu nhỏ ảnh; không giảm số màu vì ô chú giải nhỏ sẽ sai màu."""
    from PIL import Image

    image = Image.open(path).convert("RGB")
    image.thumbnail((width, 4000))
    image.save(path, optimize=True)


def screenshot(base, since, until, boards):
    """Chụp PNG từng dashboard (kN.png) và từng panel (panels/kN-i.png); trả về panel lỗi."""
    from playwright.sync_api import sync_playwright

    folder = FIGURES / "panels"
    folder.mkdir(parents=True, exist_ok=True)
    problems = {}
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(
            viewport={"width": 1600, "height": 1000}, timezone_id=NY, device_scale_factor=1.5
        )
        for board in (b for b in DASHBOARDS if not boards or b.number in boards):
            page.set_viewport_size({"width": 1600, "height": 1000})
            page.goto(
                f"{base}/app/dashboards#/view/nyc-taxi-k{board.number}"
                f"?_g=(time:(from:'{since or board.time_from}',to:'{until}'))",
                wait_until="networkidle",
                timeout=120_000,
            )
            time.sleep(6)
            height = page.evaluate(HIDE_CHROME)
            # mở rộng khung nhìn bằng chiều cao dashboard để chụp đủ mọi panel
            page.set_viewport_size({"width": 1600, "height": height + 140})
            page.wait_for_load_state("networkidle")
            time.sleep(8)
            page.evaluate(HIDE_CHROME)
            errors = page.evaluate(PANEL_ERRORS)
            if errors:
                problems[board.number] = errors
            path = FIGURES / f"k{board.number}.png"
            page.screenshot(path=str(path))
            shrink(path, 1400)
            for old in folder.glob(f"k{board.number}-*.png"):
                old.unlink()
            titles = [panel.title for panel in board.panels]
            for panel in page.query_selector_all('[data-test-subj="embeddablePanel"]'):
                title = panel.query_selector('[data-test-subj="embeddablePanelTitle"]')
                name = title.inner_text().strip() if title else ""
                if name not in titles:  # đồng hồ không có tiêu đề
                    panel.screenshot(path=str(folder / "clock.png"))
                    continue
                order = titles.index(name)
                if board.panels[order].markdown is None:
                    image = folder / f"k{board.number}-{order}.png"
                    panel.screenshot(path=str(image))
                    shrink(image, 1200)
            print(f"K{board.number}: {path.stat().st_size // 1024} KB, {len(errors)} panel lỗi")
        browser.close()
    return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["generate", "import", "export", "screenshot"])
    parser.add_argument("--url", default=os.environ.get("KIBANA_URL", "http://127.0.0.1:5601"))
    parser.add_argument("--since", help="mốc đầu khi chụp, mặc định theo từng dashboard")
    parser.add_argument("--until", default="now", help="mốc cuối khi chụp")
    parser.add_argument("--boards", type=int, nargs="*", help="số K cần chụp, mặc định tất cả")
    args = parser.parse_args()
    base = args.url.rstrip("/")
    if args.action == "generate":
        OBJECTS.write_text(
            "".join(json.dumps(doc, ensure_ascii=False) + "\n" for doc in objects()),
            encoding="utf-8",
        )
        return
    if args.action == "screenshot":
        problems = screenshot(base, args.since, args.until, args.boards)
        for number, errors in problems.items():
            print(f"K{number}:", *errors, sep="\n  ")
        raise SystemExit(1 if problems else 0)
    url = base + "/api/saved_objects"
    headers = {"kbn-xsrf": "nyc-taxi"}
    if args.action == "import":
        with OBJECTS.open("rb") as handle:
            response = requests.post(
                url + "/_import",
                params={"overwrite": "true"},
                files={"file": (OBJECTS.name, handle)},
                headers=headers,
                timeout=120,
            )
        response.raise_for_status()
        result = response.json()
        if not result.get("success"):
            raise RuntimeError(result.get("errors"))
        print(f"Đã import {result['successCount']} saved objects.")
        # giờ New York trên mọi máy, không theo múi giờ của trình duyệt
        requests.post(
            base + "/internal/kibana/settings",
            headers=headers | {"x-elastic-internal-origin": "Kibana"},
            json={"changes": {"dateFormat:tz": "America/New_York"}},
            timeout=30,
        ).raise_for_status()
    else:
        response = requests.post(
            url + "/_export",
            headers=headers,
            timeout=120,
            json={
                "objects": [{"type": d["type"], "id": d["id"]} for d in objects()],
                "includeReferencesDeep": True,
                "excludeExportDetails": True,
            },
        )
        response.raise_for_status()
        OBJECTS.write_bytes(response.content)


if __name__ == "__main__":
    main()
