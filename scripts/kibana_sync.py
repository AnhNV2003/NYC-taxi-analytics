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

# Quy ước K8: time field của từng index. Batch dùng event time, real-time dùng processed_at
# (giờ thật) để lọc "15 phút gần nhất"; None = bảng tổng hợp không có trục thời gian.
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
    "eda-column-profile": "month",
    "realtime-zone-demand": "processed_at",
    "realtime-trips": "processed_at",
    "realtime-alerts": "window_start",
    "stream-metrics": "@timestamp",
    "dispatch-recommendations": "processed_at",
    "ml-demand-forecast": "processed_at",
    "ml-forecast-error": "processed_at",
    "ml-drift-alerts*": "processed_at",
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
    ("2019-02-01", "Phụ phí congestion"),
    ("2020-03-01", "COVID-19"),
    ("2022-12-19", "Tăng cước"),
    ("2023-09-01", "Mốc 80/20"),
    ("2025-01-05", "Phí CBD"),
]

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
    "realtime": "#e45756",
}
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
    refresh: bool = False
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
    spec = {"$schema": SCHEMA, "data": source, "mark": mark, "encoding": encoding}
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


def t(name, title="Thời gian"):
    return {"field": name, "type": "temporal", "title": title}


def color(name, title, domain):
    enc = n(name, title)
    enc["scale"] = {"domain": domain, "range": [COLORS.get(k, "#9d9d9d") for k in domain]}
    return enc


def flat(path, **fields):
    """Bung bucket con (path) thành dòng; fields: tên mới -> biểu thức trên `datum.b`."""
    steps = [{"flatten": [path], "as": ["b"]}]
    steps += [{"calculate": expr, "as": name} for name, expr in fields.items()]
    return steps


def annotate(spec, marks=None):
    """Thêm đường dọc + nhãn các mốc lên biểu đồ thời gian.

    marks: `data`/`transform` cho ra cột `date`, `label`; mặc định là EVENTS.
    """
    base = {k: v for k, v in spec.items() if k != "$schema"}
    if marks is None:
        marks = {"data": {"values": [{"date": d, "label": label} for d, label in EVENTS]}}
    x = {"field": "date", "type": "temporal"}
    return {
        "$schema": SCHEMA,
        "layer": [
            base,
            {
                **marks,
                "mark": {"type": "rule", "strokeDash": [4, 3], "color": "#7f7f7f"},
                "encoding": {"x": x, "tooltip": [n("label", "Mốc"), t("date")]},
            },
            {
                **marks,
                "mark": {
                    "type": "text",
                    "angle": 90,
                    "align": "left",
                    "baseline": "bottom",
                    "dx": 2,
                    "fontSize": 9,
                    "color": "#555",
                },
                "encoding": {"x": x, "y": {"value": 2}, "text": n("label", "Mốc")},
            },
        ],
    }


def monthly(metric, title, scale=1.0, fmt=",.1f"):
    """Đường theo tháng từ batch-monthly_trend, có annotation sự kiện."""
    return annotate(
        chart(
            data(es("batch-monthly_trend", {"chart": histogram("month", "month", metric=metric)})),
            {"type": "line", "point": {"size": 10}},
            {
                "x": t("key", "Tháng"),
                "y": q("value", title, fmt),
                "tooltip": [t("key"), q("value", title, fmt)],
            },
            [{"calculate": f"datum.metric.value / {scale}", "as": "value"}],
        )
    )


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
    """Chuyến/giờ của 6 ngày giờ ảo mới nhất theo tầng phục vụ, vạch tại giờ đầu của real-time.

    Dùng một truy vấn cho mọi lớp: Vega của Kibana báo lỗi khi hai lớp có truy vấn ES riêng cùng
    chia sẻ trục thời gian.
    """
    hours = {"terms": {"field": "window_start", "size": 144, "order": {"_key": "desc"}}}
    hours["aggs"] = {"layer": terms("layer", 2, m=total("pickups"))}
    where = [term("grain", "1h"), {"range": {"pickups": {"gt": 0}}}]
    enc = {
        "x": t("key", "Giờ ảo (múi giờ trình duyệt)"),
        "y": q("value", "Chuyến/giờ", ",.0f"),
        "color": color("layer", "Tầng", ["batch", "realtime"]),
        "tooltip": [t("key"), n("layer", "Tầng"), q("value", "Chuyến", ",.0f")],
    }
    cutoff = [
        {"filter": "datum.layer === 'realtime'"},
        {"aggregate": [{"op": "min", "field": "key", "as": "first"}], "groupby": ["layer"]},
        {"calculate": "toDate(datum.first)", "as": "date"},
        {"calculate": "'batch_cutoff'", "as": "label"},
    ]
    spec = annotate({"mark": "bar", "encoding": enc}, {"transform": cutoff})
    spec["data"] = data(es("zone-demand", {"chart": hours}, time=False, where=where))
    spec["transform"] = flat("layer.buckets", layer="datum.b.key", value="datum.b.m.value")
    return spec


def bars(url, title, value="datum.doc_count", group="Nhóm", colors=None, label="datum.key"):
    """Bar ngang từ bucket terms; value/label là biểu thức Vega trên bucket."""
    enc = {
        "y": n("label", group, "-x"),
        "x": q("value", title),
        "tooltip": [n("label", group), q("value", title, ",.3~f")],
    }
    if colors:
        enc["color"] = color("label", group, colors)
    steps = [{"calculate": value, "as": "value"}, {"calculate": label, "as": "label"}]
    return chart(data(url), "bar", enc, steps)


def line(url, x, y, title, prop=BUCKETS, transform=(), series=None, colors=None):
    enc = {"x": t(x), "y": q(y, title), "tooltip": [t(x), q(y, title, ",.3~f")]}
    if series:
        enc["color"] = color(series, series, colors) if colors else n(series, series)
        enc["tooltip"].append(n(series, series))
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
                        "fill": {"scale": "color", "field": "value"},
                        "size": {"scale": "size", "field": "value"},
                        "stroke": {"value": "#555"},
                        "strokeWidth": {"value": 0.3},
                        "tooltip": {
                            "signal": "{'Zone': datum._source.zone, 'Borough':"
                            f" datum._source.borough, '{title}': format(datum.value, ',.2f')}}"
                        },
                    }
                },
            }
        ],
        scales=[
            {
                "name": "color",
                "type": "sequential",
                "domain": {"data": "rows", "field": "value"},
                "range": {"scheme": scheme},
            },
            {
                "name": "size",
                "type": "sqrt",
                "domain": {"data": "rows", "field": "value"},
                "range": [6, 400],
            },
        ],
        legends=[{"fill": "color", "title": title}],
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
        {"name": "rows", "source": "base", "transform": [geo]},
    ]
    spec["projections"][0]["fit"] = {"signal": "pluck(data('base'), 'geo')"}
    return spec


def table(source, columns, transform=(), rows=10, sort=()):
    """Bảng chữ (Vega): columns = [(field, tiêu đề, vị trí x px, số ký tự tối đa)]."""
    order = {
        "field": [s["field"] for s in sort],
        "order": [s.get("order", "ascending") for s in sort],
    }
    steps = [
        *transform,
        {"type": "window", "ops": ["row_number"], "as": ["_row"], "sort": order},
        {"filter": f"datum._row <= {rows}"},
    ]
    marks = []
    for name, header, x, limit in columns:
        font = {"x": {"value": x}, "fontSize": {"value": 11}, "align": {"value": "left"}}
        marks.append(
            {
                "type": "text",
                "encode": {
                    "update": {
                        **font,
                        "y": {"value": 10},
                        "text": {"value": header},
                        "fontWeight": {"value": "bold"},
                    }
                },
            }
        )
        marks.append(
            {
                "type": "text",
                "from": {"data": "rows"},
                "encode": {
                    "update": {
                        **font,
                        "y": {"signal": "10 + 18 * datum._row"},
                        "text": {"signal": f"'' + datum['{name}']"},
                        "limit": {"value": limit * 6},
                        "tooltip": {"signal": f"'' + datum['{name}']"},
                    }
                },
            }
        )
    return vega(source, steps, marks)


def zone_bars(url, transform, label, value, title, fmt=",.0f"):
    """Bar ngang (Vega) sau khi tra tên zone/borough; label/value là biểu thức trên datum."""
    steps = [*transform, {"calculate": label, "as": "label"}, {"calculate": value, "as": "value"}]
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
                            "signal": f"{{'Nhóm': datum.label, '{title}':"
                            f" format(datum.value, '{fmt}')}}"
                        },
                    }
                },
            }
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
                "nice": True,
                "domain": {"data": "rows", "field": "value"},
            },
        ],
        axes=[
            {"scale": "y", "orient": "left"},
            {"scale": "x", "orient": "bottom", "title": title, "format": "~s"},
        ],
    )


def heatmap(source, x, y, value, title, transform=(), scheme="blues", xsort=None, ysort=None):
    xenc = {"field": x[0], "type": "ordinal", "title": x[1]}
    if xsort:
        xenc["sort"] = xsort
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
                "scale": {"scheme": scheme},
            },
            "tooltip": [{"field": x[0]}, {"field": y[0]}, q(value, title, ",.3~f")],
        },
        transform,
    )


def notes(*lines, width=16, height=15):
    return Panel(
        "Nhận xét chính",
        "Đọc dashboard này thế nào?",
        markdown="\n".join(lines),
        width=width,
        height=height,
    )


def src(name):
    return f"datum._source['{name}']"


# ---------- K0: dữ liệu và 3V ----------
K0 = Dashboard(
    0,
    "Tổng quan dữ liệu & 3V",
    [
        notes(
            "**Volume**: 80% lịch sử (2016-01 → 2023-08, batch) và 20% giả lập (từ 2023-09-01,"
            " speed layer) trên cùng trục; vạch *Mốc 80/20* là `batch_cutoff`.",
            "",
            "**Variety**: 4 nguồn giả lập: Curb REST JSON (`curb`), CMT CSV.gz file drop (`cmt`),"
            " Myle/Helix SSE XML + JSON lines (`mh`), TLC portal HTML (`portal`).",
            "",
            "**Velocity**: simulator phát nhanh hơn thời gian thật 40–60 lần; throughput"
            " từng micro-batch ở panel bên cạnh.",
            "",
            "**Chất lượng**: tỷ lệ dòng bị gắn cờ DQ theo tháng (batch) và cờ theo nguồn (speed).",
        ),
        Panel(
            "Chuyến theo tháng: batch 80% và real-time 20% (chuyến)",
            "Volume theo thời gian; phần nào do batch, phần nào do speed layer phục vụ?",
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
                        "x": t("key", "Tháng"),
                        "y": q("value", "Chuyến", ",.0f"),
                        "color": color("layer", "Tầng", ["batch", "realtime"]),
                        "tooltip": [t("key"), n("layer", "Tầng"), q("value", "Chuyến", ",.0f")],
                    },
                    flat("layer.buckets", layer="datum.b.key", value="datum.b.metric.value"),
                )
            ),
            width=32,
        ),
        Panel(
            "Chuyến đã nhận theo nguồn, speed layer",
            "Nguồn/định dạng nào phát nhiều nhất (variety)?",
            bars(
                es("realtime-trips", {"chart": terms("source", 10)}),
                "Chuyến",
                group="Nguồn",
                colors=["curb", "cmt", "mh"],
            ),
        ),
        Panel(
            "Throughput speed layer (chuyến/giây mỗi micro-batch)",
            "Speed layer có xử lý kịp tốc độ phát của simulator không?",
            line(
                es("stream-metrics", size=1000, sort=[{"@timestamp": "desc"}]),
                "_source.@timestamp",
                "rate",
                "Chuyến/giây",
                HITS,
                [{"calculate": f"{src('trips')} / max({src('duration_s')}, 0.001)", "as": "rate"}],
            ),
        ),
        Panel(
            "Dòng bị gắn cờ DQ theo tháng, batch (%)",
            "Cờ chất lượng nào tăng/giảm theo thời gian?",
            heatmap(
                data(es("batch-dq_monthly", size=3000), HITS),
                ("month", "Tháng"),
                ("flag", "Cờ DQ"),
                "pct",
                "% dòng",
                [
                    {"calculate": f"substring({src('month')}, 0, 7)", "as": "month"},
                    {"calculate": src("flag"), "as": "flag"},
                    *pooled_share(),
                ],
                scheme="reds",
            ),
            width=32,
        ),
        Panel(
            "Cờ DQ theo hãng/nguồn, speed layer (chuyến)",
            "Hãng nào gửi nhiều bản ghi lỗi hơn, lỗi gì?",
            chart(
                data(
                    es("realtime-trips", {"chart": terms("source", 5, flag=terms("dq_flags", 15))})
                ),
                "bar",
                {
                    "y": n("key", "Nguồn"),
                    "x": q("value", "Chuyến"),
                    "color": n("flag", "Cờ"),
                    "tooltip": [n("key", "Nguồn"), n("flag", "Cờ"), q("value", "Chuyến", ",.0f")],
                },
                flat("flag.buckets", flag="datum.b.key", value="datum.b.doc_count"),
            ),
        ),
        Panel(
            "Tỷ lệ null theo cột, tháng 2023-08 (%)",
            "Cột nào cần xử lý dữ liệu thiếu?",
            bars(
                es(
                    "eda-column-profile",
                    {"chart": terms("column.keyword", 30, m=mean("null_rate"))},
                ),
                "% null",
                "datum.m.value * 100",
                "Cột",
            ),
            width=24,
        ),
    ],
)


# ---------- K1: thị trường và chính sách ----------
WEEKDAYS = "['', 'T2', 'T3', 'T4', 'T5', 'T6', 'T7', 'CN']"
K1 = Dashboard(
    1,
    "Thị trường & chính sách",
    [
        notes(
            "- 2016-01 → 2023-08: Manhattan chiếm **90.5%** chuyến, sân bay 5.5%, ngoại ô 2.6%"
            " (`a1_area`). Curb 59.7%, CMT 40.1% (`a1_vendor`).",
            "- Phụ phí congestion 2019 (DiD, 26 tuần trước/sau): chuyến nội Manhattan **−10.8%**"
            " (p < 0.001), giá TB −10.2%, tốc độ +4.1% nhưng không có ý nghĩa (p = 0.22); giả"
            " định xu hướng song song đạt.",
            "- Phí CBD 2025: chưa đủ dữ liệu (dữ liệu giả lập mới tới 2023-09).",
            "- Vạch dọc: mốc COVID, tăng cước 2022-12, phí 2019/2025, mốc 80/20.",
        ),
        Panel(
            "Chuyến theo tháng (triệu chuyến)",
            "Thị trường co/giãn ra sao qua COVID và các lần đổi giá?",
            monthly(total("trips"), "Triệu chuyến", 1e6, ",.2f"),
            width=32,
        ),
        Panel(
            "Doanh thu theo tháng (triệu $)",
            "Doanh thu phục hồi tới đâu sau COVID?",
            monthly(total("revenue"), "Triệu $", 1e6),
            width=24,
        ),
        Panel(
            "Giá trung bình mỗi chuyến ($)",
            "Tăng cước 2022-12 làm giá mỗi chuyến đổi bao nhiêu?",
            monthly(mean("avg_fare"), "$ / chuyến", 1, ",.2f"),
            width=24,
        ),
        Panel(
            "Heatmap giờ × thứ (triệu chuyến 2016–2023)",
            "Giờ nào, ngày nào đông nhất?",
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
                ("hour", "Giờ đón"),
                ("day", "Thứ"),
                "value",
                "Triệu chuyến",
                [
                    *flat("h.buckets", hour="datum.b.key", value="datum.b.m.value / 1e6"),
                    {"calculate": f"{WEEKDAYS}[datum.key]", "as": "day"},
                ],
                ysort=["T2", "T3", "T4", "T5", "T6", "T7", "CN"],
            ),
            width=24,
        ),
        Panel(
            "Mùa vụ theo tháng trong năm (triệu chuyến 2016–2023)",
            "Tháng nào cao điểm, tháng nào thấp điểm?",
            chart(
                data(
                    es(
                        "analytics-trend",
                        {"chart": terms("season_month", 12, m=total("trips"))},
                        where=[term("view", "a1_seasonality")],
                    )
                ),
                "bar",
                {
                    "x": {"field": "key", "type": "ordinal", "title": "Tháng"},
                    "y": q("value", "Triệu chuyến", ",.1f"),
                    "tooltip": [{"field": "key"}, q("value", "Triệu chuyến", ",.1f")],
                },
                [{"calculate": "datum.m.value / 1e6", "as": "value"}],
            ),
            width=12,
        ),
        Panel(
            "Thị phần hãng 2016–2023 (%)",
            "Hãng nào chiếm nhiều chuyến nhất?",
            bars(
                es(
                    "analytics-trend",
                    {"chart": terms("vendor.keyword", 10, m=total("share"))},
                    where=[term("view", "a1_vendor")],
                ),
                "% chuyến",
                "datum.m.value * 100",
                "Hãng",
                ["Curb", "CMT", "Myle"],
            ),
            width=12,
        ),
        Panel(
            "Bản đồ chuyến đón theo zone 2016–2023 (triệu chuyến)",
            "Nhu cầu tập trung ở đâu?",
            zone_map(
                es(
                    "analytics-trend",
                    {"chart": terms("zone_id", 300, metric=total("trips"))},
                    where=[term("view", "a1_zones")],
                ),
                "datum.m.metric.value / 1e6",
                "Triệu chuyến",
            ),
            width=24,
            height=22,
        ),
        Panel(
            "Đường cong tập trung (Lorenz) theo zone",
            "Bao nhiêu % zone tạo ra phần lớn chuyến?",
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
                {"type": "line"},
                {
                    "x": q("x", "% zone (từ ít đến nhiều chuyến)", ".0%"),
                    "y": q("y", "% chuyến cộng dồn", ".0%"),
                    "order": {"field": "x"},
                    "tooltip": [q("x", "% zone", ".1%"), q("y", "% chuyến", ".1%")],
                },
                [
                    {"calculate": src("zone_fraction"), "as": "x"},
                    {"calculate": src("lorenz_share"), "as": "y"},
                ],
            ),
            width=12,
            height=22,
        ),
        Panel(
            "Tỷ trọng chuyến theo borough mỗi năm (%)",
            "Phần ngoài Manhattan có tăng theo năm không?",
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
                    "x": {"field": "year", "type": "ordinal", "title": "Năm"},
                    "y": {
                        "field": "value",
                        "type": "quantitative",
                        "stack": "normalize",
                        "title": "% chuyến",
                        "axis": {"format": ".0%"},
                    },
                    "color": n("borough", "Borough"),
                    "tooltip": [
                        {"field": "year"},
                        n("borough", "Borough"),
                        q("value", "Chuyến", ",.0f"),
                    ],
                },
                [
                    {"calculate": "year(datum.key)", "as": "year"},
                    *flat("b.buckets", borough="datum.b.key", value="datum.b.m.value"),
                ],
            ),
            width=12,
            height=22,
        ),
        Panel(
            "Phụ phí congestion 2019: chuyến/tuần nhóm xử lý vs đối chứng (log)",
            "Trước/sau phí, nhóm nội Manhattan có giảm so với nhóm đối chứng?",
            chart(
                data(
                    es(
                        "analytics-policy",
                        size=500,
                        where=[term("view", "a7_policy_weekly")],
                    ),
                    HITS,
                ),
                {"type": "line", "point": {"size": 10}},
                {
                    "x": q("week", "Tuần so với ngày áp dụng"),
                    "y": {**q("log_trips", "log(chuyến/tuần)"), "scale": {"zero": False}},
                    "color": n("group", "Nhóm"),
                    "strokeDash": n("policy", "Chính sách"),
                    "tooltip": [
                        n("policy", "Chính sách"),
                        n("group", "Nhóm"),
                        {"field": "week"},
                        q("trips", "Chuyến", ",.0f"),
                    ],
                },
                [
                    {"calculate": src("week"), "as": "week"},
                    {"calculate": src("log_trips"), "as": "log_trips"},
                    {"calculate": src("trips"), "as": "trips"},
                    {"calculate": src("group"), "as": "group"},
                    {"calculate": src("policy"), "as": "policy"},
                ],
            ),
            width=24,
        ),
        Panel(
            "Kết quả DiD của các chính sách giá (A7)",
            "Phí có làm giảm chuyến, đổi giá, đổi tốc độ không?",
            table(
                data(es("analytics-policy", size=50, where=[term("view", "a7_policy_did")]), HITS),
                [
                    ("policy", "Chính sách", 0, 16),
                    ("metric", "Chỉ số", 110, 14),
                    ("effect", "Tác động", 210, 10),
                    ("p", "p-value", 290, 8),
                    ("trend", "Song song", 360, 9),
                    ("status", "Trạng thái", 440, 18),
                ],
                [
                    {"calculate": src("policy"), "as": "policy"},
                    {"calculate": f"{src('metric')} || '—'", "as": "metric"},
                    {
                        "calculate": f"isValid({src('effect_pct')})"
                        f" ? format({src('effect_pct')}, '+.1f') + '%' : '—'",
                        "as": "effect",
                    },
                    {
                        "calculate": f"isValid({src('p_value')})"
                        f" ? format({src('p_value')}, '.3f') : '—'",
                        "as": "p",
                    },
                    {
                        "calculate": f"isValid({src('parallel_trends')})"
                        f" ? ({src('parallel_trends')} ? 'đạt' : 'không') : '—'",
                        "as": "trend",
                    },
                    {"calculate": src("status"), "as": "status"},
                ],
                sort=[{"field": "policy"}, {"field": "metric"}],
            ),
            width=24,
        ),
    ],
)


# ---------- K2: real-time ----------
K2 = Dashboard(
    2,
    "Real-time: nhu cầu hiện tại",
    [
        notes(
            "- Time field là `processed_at` (giờ thật); mặc định 15 phút gần nhất, tự làm mới"
            " 10 s.",
            "- Bản đồ: lượt đón mỗi zone trong cửa sổ 5 phút (S2). Cung sắp có = lượt trả khách.",
            "- Cảnh báo S3: z-score cùng thứ × giờ (8 tuần), giờ ảo New York.",
            "- Bộ lọc borough phía trên áp dụng cho mọi panel có trường `borough`.",
            height=22,
        ),
        Panel(
            "Bản đồ lượt đón theo zone, cửa sổ 5 phút (chuyến)",
            "Zone nào đang có nhiều khách?",
            zone_map(
                es(
                    "realtime-zone-demand",
                    {"chart": terms("zone_id", 300, metric=total("pickups"))},
                    where=[term("grain", "5m")],
                ),
                "datum.m.metric.value",
                "Chuyến",
                "oranges",
            ),
            width=32,
            height=22,
        ),
        Panel(
            "Lượt đón theo zone (chuyến)",
            "Zone nào bận nhất?",
            bars(
                es(
                    "realtime-zone-demand",
                    {"chart": terms("zone_name", 15, m=total("pickups"))},
                    where=[term("grain", "5m")],
                ),
                "Chuyến",
                "datum.m.value",
                "Zone",
            ),
            height=22,
        ),
        Panel(
            "Cung sắp có: lượt trả khách theo zone (chuyến)",
            "Xe trống sắp tập trung ở đâu?",
            bars(
                es(
                    "realtime-zone-demand",
                    {"chart": terms("zone_name", 15, m=total("dropoffs"))},
                    where=[term("grain", "5m")],
                ),
                "Chuyến",
                "datum.m.value",
                "Zone",
            ),
        ),
        Panel(
            "Cảnh báo nhu cầu bất thường mới nhất (S3)",
            "Zone nào đang lệch khỏi mức bình thường?",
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
                    ("when", "Giờ ảo", 0, 16),
                    ("zone", "Zone", 110, 24),
                    ("dir", "Chiều", 270, 6),
                    ("z", "z", 320, 6),
                    ("pk", "Đón / kỳ vọng", 370, 14),
                ],
                [
                    {
                        "calculate": f"replace(substring({src('window_start')}, 0, 16), 'T', ' ')",
                        "as": "when",
                    },
                    {"calculate": src("zone_name"), "as": "zone"},
                    {"calculate": src("direction"), "as": "dir"},
                    {"calculate": f"format({src('z_score')}, '.1f')", "as": "z"},
                    {
                        "calculate": f"{src('pickups')} + ' / ' + format({src('expected')}, '.1f')",
                        "as": "pk",
                    },
                ],
            ),
        ),
        Panel(
            "Độ trễ pipeline speed layer (giây)",
            "Pipeline có đang chậm không?",
            line(
                es("stream-metrics", size=1000, sort=[{"@timestamp": "desc"}], context=False),
                "_source.@timestamp",
                "_source.lag_s",
                "Độ trễ (giây)",
                HITS,
            ),
        ),
    ],
    time_from="now-15m",
    refresh=True,
    controls=[("realtime-zone-demand", "borough", "Borough")],
)


# ---------- K3: điều phối và dự báo ----------
# lý do suy ra từ các trường của A4 (không có thời tiết/ngày bất thường trong index)
REASONS = (
    "replace("
    f"(indexof({list(AIRPORTS)}, {src('zone_id')}) >= 0 ? 'sân bay, ' : '')"
    f" + (indexof(['07','08','09','16','17','18','19'], substring({src('window_start')}, 11, 13))"
    " >= 0 ? 'giờ cao điểm, ' : '')"
    f" + ({src('supply_30m')} < 0.5 * {src('predicted')} ? 'cung 30 phút thấp, ' : '')"
    f" + ({src('predicted')} > 1.2 * {src('last_hour')} ? 'cầu tăng so với giờ trước, ' : '')"
    f" + ({src('predicted')} > 1.2 * {src('baseline')} ? 'cao hơn mức 4 tuần, ' : ''),"
    " /, $/, '')"
)
LATEST = "datum.m.top.hits.hits[0]._source"
K3 = Dashboard(
    3,
    "Điều phối & dự báo",
    [
        notes(
            "- Cầu = dự báo h+1 của model A2 (O8), cung = lượt trả khách 30 phút gần nhất (proxy,"
            " TLC"
            " không có vị trí xe trống). Chênh lệch = cầu − cung.",
            "- Lý do trong bảng Top 10 suy ra từ chính các trường của khuyến nghị: sân bay, giờ cao"
            " điểm (7–9h, 16–19h), cung thấp, cầu tăng so với giờ trước, cao hơn trung bình 4"
            " tuần.",
            "- Precision@10: tỷ lệ zone khuyến nghị nằm trong top 10 thực tế 1 giờ sau (O6).",
            height=22,
        ),
        Panel(
            "Bản đồ chênh lệch cung–cầu giờ tới (chuyến)",
            "Nên điều xe tới đâu?",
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
                "Thiếu xe",
                "reds",
            ),
            width=32,
            height=22,
        ),
        Panel(
            "Top 10 zone nên điều xe, lượt khuyến nghị mới nhất",
            "Điều xe tới đâu và vì sao?",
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
                    ("rank", "#", 0, 3),
                    ("zone", "Zone", 25, 26),
                    ("when", "Giờ ảo", 200, 16),
                    ("pred", "Dự báo", 310, 7),
                    ("supply", "Cung 30'", 370, 7),
                    ("gap", "Thiếu", 430, 7),
                    ("why", "Lý do", 490, 60),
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
            height=12,
        ),
        Panel(
            "Dự báo h+1 so với thực tế, toàn thành phố (chuyến/giờ)",
            "Model dự báo sát thực tế tới đâu so với baseline?",
            chart(
                data(
                    es(
                        "ml-demand-forecast",
                        {
                            "chart": histogram(
                                "window_start",
                                "hour",
                                m=terms(
                                    "model_name",
                                    5,
                                    p=total("predicted"),
                                    a=total("actual"),
                                    c={"value_count": {"field": "actual"}},
                                ),
                            )
                        },
                        where=[term("horizon", 1)],
                    )
                ),
                {"type": "point", "filled": True, "size": 60},
                {
                    "x": t("hour", "Giờ ảo"),
                    "y": q("value", "Chuyến/giờ", ",.0f"),
                    "color": {
                        **n("series", "Chuỗi"),
                        "scale": {
                            "domain": ["thực tế", "dự báo lightgbm", "dự báo baseline"],
                            "range": ["#222222", "#e45756", "#4c78a8"],
                        },
                    },
                    "tooltip": [t("hour"), n("series", "Chuỗi"), q("value", "Chuyến", ",.0f")],
                },
                [
                    {"flatten": ["m.buckets"], "as": ["b"]},
                    {"calculate": "datum.key", "as": "hour"},
                    {"fold": ["dự báo", "thực tế"], "as": ["kind", "_k"]},
                    # thực tế chỉ có ở giờ đã chấm điểm (O6)
                    {
                        "calculate": "datum.kind === 'dự báo' ? datum.b.p.value"
                        " : datum.b.c.value > 0 ? datum.b.a.value : null",
                        "as": "value",
                    },
                    {"filter": "isValid(datum.value)"},
                    {
                        "calculate": "datum.kind === 'thực tế' ? 'thực tế'"
                        " : 'dự báo ' + datum.b.key",
                        "as": "series",
                    },
                    {
                        "aggregate": [{"op": "max", "field": "value", "as": "value"}],
                        "groupby": ["hour", "series"],
                    },
                ],
            ),
        ),
        Panel(
            "Precision@10 của khuyến nghị theo giờ ảo",
            "Khuyến nghị trùng với nhu cầu thực tế bao nhiêu?",
            line(
                es(
                    "dispatch-recommendations",
                    {"chart": histogram("window_start", "hour", m=mean("precision_at_10"))},
                ),
                "key",
                "value",
                "Precision@10",
                transform=[
                    {"calculate": "datum.m.value", "as": "value"},
                    {"filter": "isValid(datum.value)"},
                ],
            ),
        ),
        Panel(
            "Sai số WAPE theo giờ ảo, h+1 (%, cắt ở 100)",
            "Sai số mô hình có vượt ngưỡng retrain không (O6)?",
            line(
                es(
                    "ml-forecast-error",
                    size=1000,
                    sort=[{"processed_at": "desc"}],
                    where=[term("horizon", 1)],
                ),
                "_source.window_start",
                "wape",
                "WAPE (%)",
                HITS,
                [
                    {"calculate": f"min({src('wape')} * 100, 100)", "as": "wape"},
                    {"calculate": src("model_name"), "as": "model"},
                ],
                series="model",
            ),
        ),
        Panel(
            "Cảnh báo drift O6: WAPE trượt 24 giờ (%)",
            "Model dự báo có đang xuống cấp?",
            line(
                es("ml-drift-alerts*", size=500, sort=[{"processed_at": "desc"}]),
                "_source.window_start",
                "wape",
                "WAPE 24h (%)",
                HITS,
                [{"calculate": f"{src('wape_24h')} * 100", "as": "wape"}],
            ),
        ),
    ],
    controls=[("dispatch-recommendations", "borough", "Borough")],
)


# ---------- K4: crawler và nguồn ----------
SOURCES = ["curb", "cmt", "mh", "portal"]
K4 = Dashboard(
    4,
    "Crawler & nguồn dữ liệu",
    [
        notes(
            "- Trục thời gian là giờ thật của crawler (`@timestamp`).",
            "- Lỗi 429/5xx/mạng là sự cố simulator chèn có chủ đích; crawler retry theo"
            " `Retry-After`.",
            "- Khoảng mất (C6) là phần đã quá hạn lưu của nguồn push, không thể lấy lại.",
            "- Sửa/huỷ (C7): bản ghi `voided` và bản có `record_version` > 1 ở speed layer.",
        ),
        Panel(
            "Chuyến nhận được theo nguồn (chuyến/giờ)",
            "Nguồn nào đang phát nhiều nhất, có nguồn nào ngừng?",
            chart(
                data(
                    es(
                        "realtime-trips",
                        {
                            "chart": histogram(
                                "processed_at",
                                "hour",
                                s=terms("source", 5),
                            )
                        },
                    )
                ),
                {"type": "line"},
                {
                    "x": t("key", "Giờ thật"),
                    "y": q("value", "Chuyến/giờ", ",.0f"),
                    "color": color("source", "Nguồn", SOURCES[:3]),
                    "tooltip": [t("key"), n("source", "Nguồn"), q("value", "Chuyến", ",.0f")],
                },
                flat("s.buckets", source="datum.b.key", value="datum.b.doc_count"),
            ),
            width=32,
        ),
        Panel(
            "Lỗi HTTP theo nguồn (lần)",
            "Nguồn nào đang giới hạn request hoặc lỗi server?",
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
                    "y": n("key", "Nguồn"),
                    "x": q("value", "Lần"),
                    "color": n("kind", "Loại lỗi"),
                    "tooltip": [n("key", "Nguồn"), n("kind", "Loại"), q("value", "Lần", ",.0f")],
                },
                [
                    {"fold": ["429", "5xx", "mạng"], "as": ["kind", "_k"]},
                    {
                        "calculate": "datum.kind === '429' ? datum.e429.value"
                        " : datum.kind === '5xx' ? datum.e5xx.value : datum.net.value",
                        "as": "value",
                    },
                ],
            ),
        ),
        Panel(
            "Độ trễ crawl theo nguồn (giây)",
            "Nguồn nào đang tụt lại so với đồng hồ ảo?",
            chart(
                data(
                    es(
                        "crawler-metrics",
                        {
                            "chart": histogram(
                                "@timestamp",
                                "hour",
                                s=terms("source", 5, m=mean("crawl_lag_seconds")),
                            )
                        },
                    )
                ),
                {"type": "line"},
                {
                    "x": t("key", "Giờ thật"),
                    "y": q("value", "Giây"),
                    "color": color("source", "Nguồn", SOURCES),
                    "tooltip": [t("key"), n("source", "Nguồn"), q("value", "Giây", ",.0f")],
                },
                [
                    *flat("s.buckets", source="datum.b.key", value="datum.b.m.value"),
                    {"filter": "isValid(datum.value)"},
                ],
            ),
        ),
        Panel(
            "Catch-up (C6): backlog còn phải kéo lại (giây ảo)",
            "Crawler đã bắt kịp sau sự cố chưa?",
            chart(
                data(
                    es(
                        "crawler-metrics",
                        {
                            "chart": histogram(
                                "@timestamp",
                                "hour",
                                s=terms(
                                    "source",
                                    5,
                                    m={"max": {"field": "catchup_backlog_seconds"}},
                                ),
                            )
                        },
                    )
                ),
                {"type": "area", "opacity": 0.7},
                {
                    "x": t("key", "Giờ thật"),
                    "y": q("value", "Giây backlog"),
                    "color": color("source", "Nguồn", SOURCES),
                    "tooltip": [t("key"), n("source", "Nguồn"), q("value", "Giây", ",.0f")],
                },
                [
                    *flat("s.buckets", source="datum.b.key", value="datum.b.m.value"),
                    {"filter": "isValid(datum.value)"},
                ],
            ),
        ),
        Panel(
            "Bản ghi hỏng vào DLQ theo nguồn và lý do (bản ghi)",
            "Nguồn nào gửi dữ liệu hỏng, hỏng kiểu gì?",
            chart(
                data(es("dlq-records", {"chart": terms("source", 5, r=terms("reason", 10))})),
                "bar",
                {
                    "y": n("key", "Nguồn"),
                    "x": q("value", "Bản ghi"),
                    "color": n("reason", "Lý do"),
                    "tooltip": [n("key", "Nguồn"), n("reason", "Lý do"), q("value", "Bản ghi")],
                },
                flat("r.buckets", reason="datum.b.key", value="datum.b.doc_count"),
            ),
        ),
        Panel(
            "Sửa/huỷ chuyến (C7) theo nguồn (chuyến)",
            "Nguồn nào hay gửi bản sửa hoặc huỷ?",
            chart(
                data(
                    es(
                        "realtime-trips",
                        {
                            "chart": terms(
                                "source",
                                5,
                                voided={"filter": term("record_status", "voided")},
                                fixed={"filter": {"range": {"record_version": {"gt": 1}}}},
                            )
                        },
                    )
                ),
                "bar",
                {
                    "y": n("key", "Nguồn"),
                    "x": q("value", "Chuyến"),
                    "color": n("kind", "Loại"),
                    "tooltip": [n("key", "Nguồn"), n("kind", "Loại"), q("value", "Chuyến")],
                },
                [
                    {"fold": ["huỷ (voided)", "sửa (version > 1)"], "as": ["kind", "_k"]},
                    {
                        "calculate": "datum.kind === 'huỷ (voided)'"
                        " ? datum.voided.doc_count : datum.fixed.doc_count",
                        "as": "value",
                    },
                ],
            ),
        ),
        Panel(
            "Đối soát C5: bản ghi thiếu/trùng/hỏng theo nguồn",
            "Dữ liệu crawl có khớp ground truth của simulator không?",
            chart(
                data(
                    es(
                        "crawler-reconcile",
                        {
                            "chart": terms(
                                "source",
                                5,
                                expected=total("expected"),
                                missing=total("missing"),
                                duplicates=total("duplicates"),
                                corrupt=total("corrupt_in_dlq"),
                                wrong=total("wrong_final_version"),
                            )
                        },
                    )
                ),
                "bar",
                {
                    "y": n("key", "Nguồn"),
                    "x": q("value", "Bản ghi"),
                    "color": n("kind", "Loại"),
                    "tooltip": [
                        n("key", "Nguồn"),
                        n("kind", "Loại"),
                        q("value", "Bản ghi"),
                        q("expected.value", "Kỳ vọng", ",.0f"),
                    ],
                },
                [
                    {"fold": ["missing", "duplicates", "corrupt", "wrong"], "as": ["kind", "_k"]},
                    {"calculate": "datum[datum.kind].value", "as": "value"},
                ],
            ),
        ),
        Panel(
            "Khoảng dữ liệu không thể phục hồi (C6)",
            "Nguồn nào đã mất dữ liệu, mất khoảng nào?",
            table(
                data(es("crawler-gaps", size=20, sort=[{"@timestamp": "desc"}]), HITS),
                [
                    ("source", "Nguồn", 0, 8),
                    ("start", "Từ (giờ ảo)", 60, 16),
                    ("end", "Đến", 180, 16),
                    ("reason", "Lý do", 300, 40),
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
    "Lambda & pipeline",
    [
        notes(
            "- Batch recompute toàn bộ lịch sử tới `batch_cutoff`; speed layer phục vụ phần sau"
            " cutoff. Alias `zone-demand` ghép hai phần, không trùng, không hụt.",
            "- Panel giữa: số chuyến mỗi giờ quanh mốc cutoff, tô màu theo tầng phục vụ.",
            "- Cổng DQ (DC6): batch chỉ được publish khi không có lỗi mức `error`.",
        ),
        Panel(
            "Các lần chạy batch (Airflow)",
            "Lần recompute gần nhất thành công hay lỗi, mất bao lâu?",
            table(
                data(es("batch-runs", size=10, sort=[{"started_at": "desc"}]), HITS),
                [
                    ("run_id", "Run", 0, 34),
                    ("status", "Trạng thái", 230, 9),
                    ("started_at", "Bắt đầu (UTC)", 300, 16),
                    ("minutes", "Phút", 410, 6),
                    ("batch_cutoff", "Cutoff", 460, 16),
                ],
                [
                    {"calculate": src("run_id"), "as": "run_id"},
                    {"calculate": src("status"), "as": "status"},
                    when("started_at"),
                    when("batch_cutoff"),
                    {
                        "calculate": f"isValid({src('finished_at')})"
                        f" ? format((toDate({src('finished_at')})"
                        f" - toDate({src('started_at')})) / 60000, '.1f') : '—'",
                        "as": "minutes",
                    },
                ],
            ),
            width=32,
            height=10,
        ),
        Panel(
            "Mốc cutoff và index đang phục vụ",
            "Phần nào phục vụ từ batch, phần nào từ real-time?",
            table(
                data(es("lambda-state", size=5, sort=[{"updated_at": "desc"}]), HITS),
                [("k", "Mục", 0, 12), ("v", "Giá trị", 90, 60)],
                [
                    {
                        "fold": [
                            "batch_cutoff",
                            "batch_index",
                            "realtime_index",
                            "kpi_index",
                            "updated_at",
                        ],
                        "as": ["k", "_k"],
                    },
                    {"calculate": "datum._source[datum.k]", "as": "v"},
                ],
                rows=5,
            ),
        ),
        Panel(
            "Chuyến mỗi giờ quanh batch_cutoff theo tầng phục vụ",
            "Bàn giao batch → real-time có liền mạch không?",
            handoff_chart(),
            width=32,
        ),
        Panel(
            "Cổng chất lượng DC6: lỗi và cảnh báo mới nhất",
            "Batch đã qua cổng chất lượng chưa, vướng ở đâu?",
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
                    ("level", "Mức", 0, 6),
                    ("period", "Kỳ", 50, 8),
                    ("check", "Kiểm tra", 110, 26),
                    ("value", "Giá trị", 270, 8),
                ],
                [
                    {"filter": f"{src('kind')} === 'issue'"},
                    {"calculate": src("level"), "as": "level"},
                    {"calculate": src("period"), "as": "period"},
                    {"calculate": src("check"), "as": "check"},
                    {"calculate": f"format({src('value')}, '.3f')", "as": "value"},
                    {"calculate": f"{src('level')} === 'error' ? 0 : 1", "as": "order"},
                ],
                rows=12,
                sort=[{"field": "order"}, {"field": "period"}],
            ),
            height=22,
        ),
        Panel(
            "Kết quả cổng DQ theo lần kiểm tra",
            "Bao nhiêu lần kiểm tra đạt/không đạt?",
            bars(es("dq-checks", {"chart": terms("status.keyword", 5)}), "Lần", group="Trạng thái"),
            width=16,
        ),
    ],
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
K6 = Dashboard(
    6,
    "Tài xế & tip",
    [
        notes(
            "- $/phút có khách = (fare + tip) / phút có khách (A9), cửa sổ tham chiếu 8 tuần trước"
            " cutoff; trung bình có trọng số theo số chuyến.",
            "- Chưa tính thời gian chờ khách hay xếp hàng ở sân bay.",
            "- Tốc độ và tip theo giờ lấy từ chuyến speed layer (9/2023); tip chỉ tính chuyến"
            " thanh toán thẻ.",
        ),
        Panel(
            "Thu nhập theo borough × giờ ($/phút có khách)",
            "Giờ nào, ở đâu sinh lợi nhất?",
            heatmap(
                data(
                    es(
                        "batch-earnings_zone_hour",
                        {
                            "chart": terms(
                                "borough", 10, h=terms("hour", 24, m=weighted("earn_per_min"))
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
                ("hour", "Giờ"),
                ("key", "Borough"),
                "value",
                "$/phút",
                flat("h.buckets", hour="datum.b.key", value="datum.b.m.value"),
                scheme="greens",
                xsort="ascending",
            ),
            width=32,
        ),
        Panel(
            "Sân bay so với nơi khác theo giờ ($/phút có khách)",
            "Chạy sân bay có đáng không?",
            chart(
                data(
                    es(
                        "batch-earnings_zone_hour",
                        {
                            "chart": {
                                "filters": {
                                    "filters": {
                                        "sân bay": {"terms": {"zone_id": list(AIRPORTS)}},
                                        "nơi khác": {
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
                    "x": {"field": "hour", "type": "ordinal", "title": "Giờ"},
                    "y": q("value", "$/phút", ".2f"),
                    "color": n("area", "Khu"),
                    "tooltip": [{"field": "hour"}, n("area", "Khu"), q("value", "$/phút", ".2f")],
                },
                [
                    {"fold": ["sân bay", "nơi khác"], "as": ["area", "bucket"]},
                    *flat("bucket.h.buckets", hour="datum.b.key", value="datum.b.m.value"),
                ],
            ),
        ),
        Panel(
            "Top zone thu nhập chắc chắn: cận dưới khoảng tin cậy 95% ($/phút)",
            "Ô zone × giờ nào trả tốt và chắc chắn?",
            chart(
                data(
                    es(
                        "analytics-earnings",
                        size=15,
                        where=[term("reliable", True)],
                        sort=[{"ci_low": "desc"}],
                    ),
                    HITS,
                ),
                {"type": "bar", "opacity": 0.4},
                {
                    "y": n("label", "Zone · giờ · loại ngày", "-x"),
                    "x": q("low", "$/phút"),
                    "x2": {"field": "high"},
                    "tooltip": [
                        n("label", "Ô"),
                        q("low", "Cận dưới", ".2f"),
                        q("mid", "Ước lượng", ".2f"),
                        q("high", "Cận trên", ".2f"),
                        q("trips", "Chuyến"),
                    ],
                },
                [
                    {
                        "calculate": f"{src('zone_name')} + ' · ' + {src('hour')} + 'h · '"
                        f" + {src('day_type')}",
                        "as": "label",
                    },
                    {"calculate": src("ci_low"), "as": "low"},
                    {"calculate": src("ci_high"), "as": "high"},
                    {"calculate": src("earn_per_min"), "as": "mid"},
                    {"calculate": src("trips"), "as": "trips"},
                ],
            ),
            width=24,
        ),
        Panel(
            "Tốc độ trung bình theo giờ đón, speed layer (mph)",
            "Giờ nào đường thông, chạy được nhiều chuyến?",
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
                    "x": {"field": "hour", "type": "ordinal", "title": "Giờ"},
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
            width=24,
        ),
        Panel(
            "Tip % theo giờ đón, chuyến thẻ (% fare)",
            "Giờ nào khách tip hào phóng hơn?",
            chart(
                data(by_hour([CARD], tip=total("tip_amount"), fare=total("fare_amount"))),
                {"type": "line", "point": True},
                {
                    "x": {"field": "hour", "type": "ordinal", "title": "Giờ"},
                    "y": q("pct", "% fare", ".1f"),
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
            "Tỷ lệ chuyến thẻ không tip theo borough đón (%)",
            "Ở đâu khách hay không tip?",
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
                ],
                "datum.borough",
                "100 * datum.none / datum.trips",
                "% không tip",
                ".1f",
            ),
        ),
        Panel(
            "Tip % theo ngày, batch (% fare)",
            "Tỷ lệ tip thay đổi ra sao theo thời gian?",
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
                        "x": t("key", "Tháng"),
                        "y": q("value", "% fare", ".1f"),
                        "tooltip": [t("key"), q("value", "Tip %", ".1f")],
                    },
                    [{"calculate": "datum.m.value * 100", "as": "value"}],
                )
            ),
        ),
    ],
    controls=[("batch-earnings_zone_hour", "borough", "Borough")],
)


# ---------- K7: gian lận và bất thường ----------
TRIP_ALERT = term("kind.keyword", "trip")
K7 = Dashboard(
    7,
    "Kiểm soát gian lận & bất thường",
    [
        notes(
            "- Model giá bất thường A3 (`ml-fraud-scores`) chưa có; điểm hiện tại = **số luật DQ"
            " vi phạm** của chuyến do S3 phát hiện real-time (tốc độ, số tiền, quãng đường…).",
            "- Lịch ngày bất thường (A5): z-score cấp thành phố theo ngày; màu = nguyên nhân (ngày"
            " lễ, thời tiết xấu, mốc chính sách, chưa giải thích).",
            height=18,
        ),
        Panel(
            "Chuyến nghi vấn real-time có điểm cao nhất (điểm = số luật vi phạm)",
            "Chuyến nào cần kiểm tra trước?",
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
                    ("score", "Điểm", 0, 4),
                    ("trip", "Chuyến", 40, 18),
                    ("when", "Giờ ảo", 160, 16),
                    ("zone", "Zone đón", 270, 22),
                    ("rules", "Luật", 420, 50),
                ],
                [
                    {"calculate": f"length({src('rules')})", "as": "score"},
                    {"calculate": src("trip_uid"), "as": "trip"},
                    {
                        "calculate": f"replace(substring({src('window_start')}, 0, 16), 'T', ' ')",
                        "as": "when",
                    },
                    {"calculate": f"join({src('rules')}, ', ')", "as": "rules"},
                    {"calculate": src("zone_id"), "as": "key"},
                    zone_lookup(),
                    {"calculate": "datum.z ? datum.z._source.zone : datum.key", "as": "zone"},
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
            "Tỷ lệ chuyến bị gắn cờ theo hãng/nguồn (%)",
            "Hãng nào có tỷ lệ chuyến nghi vấn cao hơn?",
            bars(
                es(
                    "realtime-trips",
                    {"chart": terms("source", 5, f={"filter": {"exists": {"field": "dq_flags"}}})},
                ),
                "% chuyến",
                "100 * datum.f.doc_count / datum.doc_count",
                "Nguồn",
                SOURCES,
            ),
            height=18,
        ),
        Panel(
            "Chuyến nghi vấn theo zone đón, top 15 (chuyến)",
            "Gian lận tập trung ở zone nào?",
            zone_bars(
                es("realtime-alerts", {"chart": terms("zone_id", 15)}, where=[TRIP_ALERT]),
                [zone_lookup()],
                "datum.z ? datum.z._source.zone : 'zone ' + datum.key",
                "datum.doc_count",
                "Chuyến",
            ),
        ),
        Panel(
            "Chuyến nghi vấn theo giờ ảo (chuyến)",
            "Gian lận có theo khung giờ không?",
            line(
                es(
                    "realtime-alerts",
                    {"chart": histogram("window_start", "hour")},
                    where=[TRIP_ALERT],
                ),
                "key",
                "doc_count",
                "Chuyến",
            ),
            width=32,
        ),
        Panel(
            "Lịch ngày bất thường cấp thành phố (z-score theo ngày)",
            "Ngày nào nhu cầu lệch mạnh, vì sao?",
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
                    "x": t("_source.window_start", "Ngày"),
                    "y": q("_source.z_score", "z-score"),
                    "color": n("cause", "Nguyên nhân"),
                    "tooltip": [
                        t("_source.window_start", "Ngày"),
                        n("_source.reason", "Nhãn"),
                        q("_source.z_score", "z", ".1f"),
                        q("_source.pickups", "Chuyến", ",.0f"),
                        q("_source.expected", "Kỳ vọng", ",.0f"),
                    ],
                },
                [
                    {
                        "calculate": f"{src('reason')} === 'unexplained' ? 'chưa giải thích'"
                        f" : test(/severe_weather/, {src('reason')}) ? 'thời tiết xấu'"
                        f" : test(/fare_increase|congestion/, {src('reason')}) ? 'mốc chính sách'"
                        " : 'ngày lễ'",
                        "as": "cause",
                    }
                ],
            ),
            width=32,
        ),
        Panel(
            "Ngày bất thường chưa giải thích, |z| lớn nhất",
            "Ngày nào cần điều tra thêm?",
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
                [("day", "Ngày", 0, 10), ("z", "z", 90, 6), ("pk", "Chuyến / kỳ vọng", 150, 22)],
                [
                    {"calculate": f"substring({src('window_start')}, 0, 10)", "as": "day"},
                    {"calculate": f"format({src('z_score')}, '.1f')", "as": "z"},
                    {
                        "calculate": f"format({src('pickups')}, ',.0f') + ' / '"
                        f" + format({src('expected')}, ',.0f')",
                        "as": "pk",
                    },
                ],
            ),
        ),
        Panel(
            "Cảnh báo nhu cầu real-time (S3) theo chiều lệch",
            "Cảnh báo nhu cầu tăng hay giảm nhiều hơn?",
            chart(
                data(
                    es(
                        "realtime-alerts",
                        {"chart": histogram("window_start", "hour", d=terms("direction", 2))},
                        where=[term("kind.keyword", "demand")],
                    )
                ),
                "bar",
                {
                    "x": t("key", "Giờ ảo"),
                    "y": q("value", "Cảnh báo"),
                    "color": n("dir", "Chiều"),
                    "tooltip": [t("key"), n("dir", "Chiều"), q("value", "Cảnh báo")],
                },
                flat("d.buckets", dir="datum.b.key", value="datum.b.doc_count"),
            ),
            width=48,
        ),
    ],
)


# ---------- K8: nền tảng dashboard ----------
CONVENTIONS = "\n".join(
    [
        "**Dashboard-as-code**: mọi saved object sinh từ `scripts/kibana_sync.py` →"
        " `kibana/taxi.ndjson`; dựng lại bằng `make dashboards`.",
        "",
        "**Time field**: index batch dùng event time (`month`, `window_start`); index real-time"
        " dùng `processed_at` (giờ thật), riêng `realtime-alerts` chỉ có `window_start` (giờ ảo).",
        "",
        "**Màu cố định**: Curb/`curb` xanh dương, CMT/`cmt` cam, Myle/`mh` xanh lá, `portal`"
        " tím; batch xanh dương, realtime đỏ.",
        "",
        "**Quy ước panel**: đơn vị trong tiêu đề, câu hỏi panel trả lời và index ở phần mô tả;"
        " mỗi dashboard có một panel *Nhận xét chính*; vạch dọc = mốc trong bảng bên cạnh.",
        "",
        "**Drill-down**: Discover trên `realtime-trips` (chuyến speed layer kèm `dq_flags`).",
    ]
)
K8 = Dashboard(
    8,
    "Nền tảng dashboard & drill-down",
    [
        Panel(
            "Quy ước chung",
            "Các dashboard thống nhất ra sao?",
            markdown=CONVENTIONS,
            width=16,
            height=22,
        ),
        Panel(
            "Mốc sự kiện dùng làm annotation",
            "Những mốc nào được vẽ trên biểu đồ thời gian?",
            table(
                {"values": [{"date": d, "label": label} for d, label in EVENTS]},
                [("date", "Ngày", 0, 10), ("label", "Sự kiện", 90, 30)],
            ),
            width=12,
        ),
        Panel(
            "Nhãn nguyên nhân bất thường trong index events (A5)",
            "Nhóm nguyên nhân nào thường gặp?",
            bars(es("events", {"chart": terms("reason", 15)}), "Sự kiện", group="Nguyên nhân"),
            width=20,
        ),
        Panel(
            "Chuyến speed layer bị gắn cờ (drill-down)",
            "Chi tiết từng chuyến bị gắn cờ DQ?",
            search={
                "index": "realtime-trips",
                "query": "dq_flags:*",
                "columns": [
                    "trip_uid",
                    "source",
                    "pickup_datetime",
                    "pu_location_id",
                    "do_location_id",
                    "fare_amount",
                    "trip_distance",
                    "dq_flags",
                    "record_status",
                ],
                "sort": [["processed_at", "desc"]],
            },
            width=48,
            height=20,
        ),
    ],
)

DASHBOARDS = [K0, K1, K2, K3, K4, K5, K6, K7, K8]


# ---------- saved objects ----------
def view_id(index):
    return "nyc-taxi-" + index.replace("*", "")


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
    used = {}
    for board in DASHBOARDS:
        panels, refs = [], []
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
                    "gridData": {**grid, "i": str(position)},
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
            "refreshInterval": {"pause": not board.refresh, "value": 10000},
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
            "title": "Log dịch vụ (cả cụm)",
            "description": "Log stdout/stderr mọi container; lọc service, node, source:stderr",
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


def screenshot(base, since, until, boards):
    """Chụp PNG từng dashboard bằng Playwright, nén palette (< 300 KB); trả về panel lỗi."""
    from PIL import Image
    from playwright.sync_api import sync_playwright

    FIGURES.mkdir(parents=True, exist_ok=True)
    problems = {}
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1600, "height": 1000}, timezone_id=NY)
        for board in (b for b in DASHBOARDS if not boards or b.number in boards):
            page.set_viewport_size({"width": 1600, "height": 1000})
            page.goto(
                f"{base}/app/dashboards#/view/nyc-taxi-k{board.number}"
                f"?_g=(time:(from:'{since}',to:'{until}'))",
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
            image = Image.open(path).convert("RGB")
            image.thumbnail((1400, 4000))
            image.quantize(colors=128).save(path, optimize=True)
            print(f"K{board.number}: {path.stat().st_size // 1024} KB, {len(errors)} panel lỗi")
        browser.close()
    return problems


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["generate", "import", "export", "screenshot"])
    parser.add_argument("--url", default=os.environ.get("KIBANA_URL", "http://127.0.0.1:5601"))
    parser.add_argument(
        "--since", default="2016-01-01T00:00:00.000Z", help="mốc thời gian khi chụp"
    )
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
