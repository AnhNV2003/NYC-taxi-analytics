"""Sinh và đồng bộ saved objects Kibana cho K0–K8."""

import argparse
import json
import os
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
OBJECTS = ROOT / "kibana/taxi.ndjson"

# Tiêu đề, câu hỏi, index, trường thời gian, trường phân nhóm, phép đo.
DASHBOARDS = [
    (
        "Dữ liệu và 3V",
        [
            (
                "Chuyến theo tháng",
                "Volume thay đổi ra sao?",
                "batch-monthly_trend",
                "month",
                None,
                "trips",
            ),
            (
                "Tốc độ thu thập theo nguồn",
                "Nguồn nào đang phát nhiều nhất?",
                "crawler-metrics",
                "@timestamp",
                "source",
                "records",
            ),
            (
                "Cờ chất lượng",
                "Cờ nào xuất hiện thường xuyên?",
                "batch-dq_monthly",
                None,
                "flag",
                None,
            ),
        ],
    ),
    (
        "Thị trường và chính sách",
        [
            (
                "Doanh thu taxi theo tháng",
                "Doanh thu thay đổi như thế nào?",
                "batch-monthly_trend",
                "month",
                None,
                "revenue",
            ),
            (
                "Thị phần hãng",
                "Hãng nào chiếm nhiều chuyến nhất?",
                "analytics-trend",
                None,
                "vendor",
                "trips",
            ),
            (
                "Giờ đón khách",
                "Giờ nào đông nhất?",
                "analytics-trend",
                None,
                "pickup_hour",
                "trips",
            ),
        ],
    ),
    (
        "Nhu cầu thời gian thực",
        [
            (
                "Lượt đón theo zone",
                "Zone nào bận nhất?",
                "realtime-zone-demand",
                "processed_at",
                "zone_name",
                "pickups",
            ),
            (
                "Lượt trả theo zone",
                "Xe trống tập trung ở đâu?",
                "realtime-zone-demand",
                "processed_at",
                "zone_name",
                "dropoffs",
            ),
            (
                "Độ trễ xử lý (giây)",
                "Pipeline có chậm không?",
                "stream-metrics",
                "@timestamp",
                None,
                "lag_s",
            ),
        ],
    ),
    (
        "Điều phối và dự báo",
        [
            (
                "Chênh lệch cung cầu",
                "Nên điều xe tới đâu?",
                "dispatch-recommendations",
                "processed_at",
                "zone_name",
                "expected_gap",
            ),
            (
                "Sai số WAPE",
                "Dự báo sát thực tế tới đâu?",
                "ml-forecast-error",
                "processed_at",
                None,
                "wape",
            ),
            (
                "Precision@10",
                "Khuyến nghị trùng với nhu cầu thực tế bao nhiêu?",
                "dispatch-recommendations",
                "processed_at",
                None,
                "precision_at_10",
            ),
        ],
    ),
    (
        "Crawler và nguồn",
        [
            (
                "Lỗi HTTP 429",
                "Nguồn nào đang giới hạn request?",
                "crawler-metrics",
                "@timestamp",
                "source",
                "errors_429",
            ),
            (
                "Độ trễ crawler (giây)",
                "Nguồn nào cần bắt kịp?",
                "crawler-metrics",
                "@timestamp",
                "source",
                "crawl_lag_seconds",
            ),
            (
                "Khoảng không thể phục hồi",
                "Nguồn nào đã hết hạn lưu?",
                "crawler-gaps",
                "@timestamp",
                "source",
                None,
            ),
        ],
    ),
    (
        "Lambda và pipeline",
        [
            (
                "Trạng thái batch",
                "Lần recompute thành công hay lỗi?",
                "batch-runs",
                "started_at",
                "status",
                None,
            ),
            ("Kết quả DQ", "Batch đã qua cổng chất lượng chưa?", "dq-checks", None, "status", None),
            (
                "Chuyến theo tầng",
                "Tầng nào phục vụ đang có dữ liệu?",
                "zone-demand",
                "window_start",
                "layer",
                "pickups",
            ),
        ],
    ),
    (
        "Tài xế và tip",
        [
            (
                "Thu nhập theo giờ ($/phút)",
                "Giờ nào sinh lợi nhất?",
                "batch-earnings_zone_hour",
                None,
                "hour",
                "earn_per_min",
            ),
            (
                "Giá trung bình theo ngày ($)",
                "Giá thay đổi ra sao?",
                "batch-daily_kpi",
                "window_start",
                None,
                "avg_fare",
            ),
            (
                "Tỷ lệ tip",
                "Tỷ lệ tip theo ngày là bao nhiêu?",
                "batch-daily_kpi",
                "window_start",
                None,
                "tip_pct",
            ),
        ],
    ),
    (
        "Bất thường và chất lượng",
        [
            (
                "Sự kiện bất thường",
                "Nhóm nguyên nhân nào thường gặp?",
                "events",
                "window_start",
                "reason",
                None,
            ),
            (
                "Cảnh báo trực tuyến",
                "Cảnh báo nào cần theo dõi?",
                "realtime-alerts",
                "processed_at",
                "kind.keyword",
                None,
            ),
            (
                "Bản ghi lỗi",
                "Nguồn nào có lỗi adapter?",
                "dlq-records",
                "processed_at",
                "source",
                None,
            ),
        ],
    ),
]

DASHBOARDS[0][1].append(
    (
        "Tỷ lệ null theo cột",
        "Cột nào cần xử lý dữ liệu thiếu?",
        "eda-column-profile",
        "month",
        "column",
        "null_rate",
    )
)
DASHBOARDS[4][1].append(
    (
        "Bản ghi thiếu qua đối soát",
        "Nguồn nào chưa đủ dữ liệu?",
        "crawler-reconcile",
        "run_at",
        "source",
        "missing",
    )
)

DASHBOARDS[1][1].append(
    (
        "Tác động phụ phí congestion 2019 (DiD, %)",
        "Phí có làm giảm chuyến nội Manhattan không?",
        "analytics-policy",
        None,
        "metric",
        "effect_pct",
    )
)
DASHBOARDS[3][1].append(
    (
        "WAPE trượt 24 giờ khi vượt ngưỡng (O6)",
        "Model dự báo có đang xuống cấp?",
        "ml-drift-alerts",
        "window_start",
        None,
        "wape_24h",
    )
)
DASHBOARDS[6][1].append(
    (
        "Thu nhập tối thiểu chắc chắn theo borough (A9, cận dưới 95%)",
        "Khu nào trả tốt, chắc chắn tới đâu?",
        "analytics-earnings",
        None,
        "borough",
        "ci_low",
    )
)

KEYWORD_FIELDS = {
    ("crawler-metrics", "source"): "source.keyword",
    ("eda-column-profile", "column"): "column.keyword",
    ("crawler-gaps", "source"): "source.keyword",
    ("batch-runs", "status"): "status",
    ("dq-checks", "status"): "status.keyword",
    ("analytics-trend", "vendor"): "vendor.keyword",
    ("analytics-policy", "metric"): "metric.keyword",
    ("analytics-earnings", "borough"): "borough.keyword",
}


def visualization(number, position, panel):
    title, question, index, time_field, group, metric = panel
    group_field = KEYWORD_FIELDS.get((index, group), group)
    bucket = (
        {"terms": {"field": group_field, "size": 15}}
        if group
        else {
            "date_histogram": {
                "field": time_field,
                "calendar_interval": "month" if time_field == "month" else "day",
            },
        }
    )
    if metric:
        average = metric in {
            "lag_s",
            "crawl_lag_seconds",
            "wape",
            "precision_at_10",
            "earn_per_min",
            "avg_fare",
            "tip_pct",
            "null_rate",
            "effect_pct",
            "wape_24h",
            "ci_low",
        }
        bucket["aggs"] = {"metric": {"avg" if average else "sum": {"field": metric}}}
    url = {"index": index, "body": {"size": 0, "aggs": {"chart": bucket}}}
    if index in {"realtime-zone-demand", "zone-demand"}:
        grain = "5m" if index == "realtime-zone-demand" else "1h"
        url["body"]["query"] = {
            "bool": {
                "must": ["%dashboard_context-must_clause%"],
                "must_not": ["%dashboard_context-must_not_clause%"],
                "filter": [
                    "%dashboard_context-filter_clause%",
                    {"range": {time_field: {"%timefilter%": True}}},
                    {"term": {"grain": grain}},
                ],
            }
        }
    elif index == "analytics-earnings":
        # chỉ ô đủ chuyến để khoảng tin cậy có nghĩa
        url["body"]["query"] = {"term": {"reliable": True}}
    elif time_field:
        url["%context%"] = True
        url["%timefield%"] = time_field
    spec = {
        "$schema": "https://vega.github.io/schema/vega-lite/v5.json",
        "data": {"url": url, "format": {"property": "aggregations.chart.buckets"}},
        "mark": "bar" if group else {"type": "line", "point": True},
        "encoding": {
            "x": {
                "field": "key",
                "type": "nominal" if group else "temporal",
                "title": group or "Thời gian",
            },
            "y": {
                "field": "metric.value" if metric else "doc_count",
                "type": "quantitative",
                "title": title,
            },
            "tooltip": [
                {"field": "key", "type": "nominal"},
                {
                    "field": "metric.value" if metric else "doc_count",
                    "type": "quantitative",
                },
            ],
        },
    }
    vis = {"title": title, "type": "vega", "aggs": [], "params": {"spec": json.dumps(spec)}}
    return {
        "type": "visualization",
        "id": f"nyc-taxi-k{number}-p{position}",
        "attributes": {
            "title": title,
            "description": question,
            "visState": json.dumps(vis),
            "uiStateJSON": "{}",
            "version": 1,
            "kibanaSavedObjectMeta": {"searchSourceJSON": "{}"},
        },
        "references": [],
    }


def objects():
    views = {}
    for number, (name, entries) in enumerate(DASHBOARDS):
        panels, refs = [], []
        width = 24 if len(entries) == 4 else 16
        columns = 48 // width
        for position, entry in enumerate(entries):
            _, _, index, field, _, _ = entry
            views[index] = field
            vis = visualization(number, position, entry)
            yield vis
            ref = f"panel_{position}"
            refs.append({"type": "visualization", "id": vis["id"], "name": ref})
            panels.append(
                {
                    "type": "visualization",
                    "panelIndex": str(position),
                    "panelRefName": ref,
                    "embeddableConfig": {},
                    "version": "9.5.7",
                    "gridData": {
                        "x": width * (position % columns),
                        "y": 18 * (position // columns),
                        "w": width,
                        "h": 18,
                        "i": str(position),
                    },
                }
            )
        yield {
            "type": "dashboard",
            "id": f"nyc-taxi-k{number}",
            "references": refs,
            "attributes": {
                "title": f"K{number} | {name}",
                "description": f"NYC Taxi Analytics · {name}",
                "panelsJSON": json.dumps(panels),
                "optionsJSON": '{"useMargins":true}',
                "version": 1,
                "timeRestore": True,
                "timeFrom": "now-15m" if number == 2 else "2016-01-01T00:00:00.000Z",
                "timeTo": "now",
                "refreshInterval": {"pause": number != 2, "value": 10000},
                "kibanaSavedObjectMeta": {
                    "searchSourceJSON": '{"query":{"language":"kuery","query":""},"filter":[]}'
                },
            },
        }
    for index, time_field in views.items():
        attrs = {"title": index, "name": index}
        if time_field:
            attrs["timeFieldName"] = time_field
        yield {
            "type": "index-pattern",
            "id": f"nyc-taxi-{index}",
            "attributes": attrs,
            "references": [],
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["generate", "import", "export"])
    parser.add_argument("--url", default=os.environ.get("KIBANA_URL", "http://127.0.0.1:5601"))
    args = parser.parse_args()
    if args.action == "generate":
        OBJECTS.write_text(
            "".join(json.dumps(doc, ensure_ascii=False) + "\n" for doc in objects()),
            encoding="utf-8",
        )
        return
    url = args.url.rstrip("/") + "/api/saved_objects"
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
