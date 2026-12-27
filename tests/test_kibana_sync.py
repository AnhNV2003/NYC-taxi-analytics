"""Kiểm tra generator saved objects Kibana (không cần mạng)."""

import importlib.util
import json
from pathlib import Path

import pytest

PATH = Path(__file__).resolve().parents[1] / "scripts/kibana_sync.py"
spec = importlib.util.spec_from_file_location("kibana_sync", PATH)
ks = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ks)


@pytest.fixture(scope="module")
def docs():
    return list(ks.objects())


def by_type(docs, kind):
    return [d for d in docs if d["type"] == kind]


def test_object_ids_unique(docs):
    keys = [(d["type"], d["id"]) for d in docs]
    assert len(keys) == len(set(keys))


def test_nine_dashboards(docs):
    ids = [d["id"] for d in by_type(docs, "dashboard")]
    assert ids == [f"nyc-taxi-k{i}" for i in range(9)]


def test_references_resolve(docs):
    known = {(d["type"], d["id"]) for d in docs}
    for doc in docs:
        for ref in doc["references"]:
            assert (ref["type"], ref["id"]) in known, (doc["id"], ref)


def test_every_index_has_generated_data_view(docs):
    views = {d["attributes"]["title"]: d for d in by_type(docs, "index-pattern")}
    for board in ks.DASHBOARDS:
        for panel in board.panels:
            for index in ks.panel_indices(panel):
                assert index in ks.DATA_VIEWS, (panel.title, index)
                assert index in views, (panel.title, index)
                # bảng drill-down phải hiện giờ đón khách, không phải giờ xử lý
                expected = "pickup_datetime" if index == "realtime-trips" else ks.DATA_VIEWS[index]
                assert views[index]["attributes"].get("timeFieldName") == expected


def test_vega_specs_parse_and_use_known_indices(docs):
    for vis in by_type(docs, "visualization"):
        state = json.loads(vis["attributes"]["visState"])
        if state["type"] == "markdown":
            assert state["params"]["markdown"].strip()
            continue
        assert state["type"] == "vega"
        spec = json.loads(state["params"]["spec"])
        assert spec["$schema"] in {ks.SCHEMA, ks.VEGA}
        for url in ks.urls(spec):
            assert url["index"] in ks.DATA_VIEWS
            # truy vấn phải có body hợp lệ cho ES
            assert isinstance(url["body"], dict)


def test_dashboards_follow_conventions(docs):
    for board in ks.DASHBOARDS:
        # mỗi dashboard có panel markdown nhận xét/quy ước
        assert any(p.markdown for p in board.panels), board.title
        grids = list(ks.layout(board.panels))
        cells = set()
        for grid in grids:
            assert grid["x"] >= 0 and grid["x"] + grid["w"] <= 48
            for x in range(grid["x"], grid["x"] + grid["w"]):
                for y in range(grid["y"], grid["y"] + grid["h"]):
                    assert (x, y) not in cells, board.title
                    cells.add((x, y))


def test_maps_annotations_and_dispatch_reasons(docs):
    specs = {
        d["attributes"]["title"]: d["attributes"]["visState"]
        for d in by_type(docs, "visualization")
    }
    names = ("Pickup map", "Live pickup map", "Expected shortage")
    maps = [title for title in specs if title.startswith(names)]
    assert len(maps) >= 3
    for title in maps:
        spec = json.loads(json.loads(specs[title])["params"]["spec"])
        assert spec["config"]["kibana"]["type"] == "map"
    assert sum("COVID-19" in state for state in specs.values()) >= 4
    top10 = next(state for title, state in specs.items() if title.startswith("Top 10"))
    assert "airport" in top10 and "dispatch-recommendations" in top10


def test_time_field_convention():
    # real-time dùng giờ thật, batch dùng event time
    assert ks.DATA_VIEWS["realtime-zone-demand"] == "processed_at"
    assert ks.DATA_VIEWS["batch-monthly_trend"] == "month"
    k2 = ks.DASHBOARDS[2]
    assert k2.live and k2.time_from == "now-15m"


def test_es_query_has_context_and_time_filter():
    url = ks.es(
        "realtime-zone-demand", {"chart": ks.terms("zone_id")}, where=[ks.term("grain", "5m")]
    )
    filters = url["body"]["query"]["bool"]["filter"]
    assert filters[0] == "%dashboard_context-filter_clause%"
    assert {"range": {"processed_at": {"%timefilter%": True}}} in filters
    plain = ks.es("zones", time=False, context=False)
    assert plain["body"]["query"] == {"bool": {"filter": []}}


def test_vega_steps_converts_vega_lite_transforms():
    steps = ks.vega_steps(
        [
            {"calculate": "1", "as": "a"},
            {"filter": "datum.a"},
            {"fold": ["x"], "as": ["k", "v"]},
            ks.zone_lookup(),
        ]
    )
    assert [s["type"] for s in steps] == ["formula", "filter", "fold", "lookup"]
    with pytest.raises(ValueError):
        ks.vega_steps([{"window": []}])


def test_search_panel_points_to_data_view(docs):
    search = by_type(docs, "search")
    assert search
    source = json.loads(search[0]["attributes"]["kibanaSavedObjectMeta"]["searchSourceJSON"])
    assert source["indexRefName"] == search[0]["references"][0]["name"]


def test_crawler_source_is_plain_keyword():
    """Template ES khai `source` là keyword, không có trường con `.keyword` (panel sẽ rỗng)."""
    urls = [json.dumps(p.spec) for b in ks.DASHBOARDS for p in b.panels if p.spec]
    assert not [u for u in urls if "crawler-metrics" in u and "source.keyword" in u]


def test_handoff_chart_uses_one_query():
    """Hai lớp có truy vấn ES riêng trên cùng trục thời gian làm Kibana báo lỗi."""
    spec = ks.handoff_chart()
    assert spec["data"]["url"]["index"] == "zone-demand"
    assert all("data" not in layer for layer in spec["layer"])


def test_wape_panel_only_one_hour_ahead():
    k3 = next(b for b in ks.DASHBOARDS if b.number == 3)
    spec = next(p.spec for p in k3.panels if p.title.startswith("Forecast error"))
    assert {"term": {"horizon": 1}} in spec["data"]["url"]["body"]["query"]["bool"]["filter"]


def test_events_after_replay_not_drawn():
    # mốc 2025 sẽ kéo dài trục thời gian quá phần có dữ liệu
    spec = ks.annotate({"mark": "bar", "encoding": {}})
    labels = [v["label"] for v in spec["layer"][1]["data"]["values"]]
    assert "Live replay starts" in labels and "CBD toll" not in labels


def test_corrected_trips_exclude_cancelled():
    k4 = next(b for b in ks.DASHBOARDS if b.number == 4)
    spec = next(p.spec for p in k4.panels if p.title.startswith("Corrected"))
    fixed = spec["data"]["url"]["body"]["aggs"]["chart"]["aggs"]["fixed"]["filter"]["bool"]
    assert fixed["must_not"] == {"term": {"record_status": "voided"}}


def test_no_machine_time_on_dashboards(docs):
    text = "".join(json.dumps(doc) for doc in docs)
    for label in ("Real time", "Started (UTC)", "Updated (UTC)", "Processed at"):
        assert label not in text


def test_live_boards_show_simulated_clock(docs):
    boards = {d["id"]: d for d in by_type(docs, "dashboard")}
    for board in ks.DASHBOARDS:
        attributes = boards[f"nyc-taxi-k{board.number}"]["attributes"]
        panels = json.loads(attributes["panelsJSON"])
        assert (panels[0]["panelIndex"] == "clock") == board.live
        assert attributes["refreshInterval"]["pause"] != board.live


def test_k2_zones_use_dataset_time():
    # dữ liệu đến muộn ghi lại cửa sổ cũ: lọc theo processed_at sẽ lẫn giờ cũ
    url = ks.live_zones("pickups", "zone_id")
    assert "processed_at" not in json.dumps(url)
    assert url["body"]["aggs"]["chart"]["terms"]["field"] == "window_start"
    steps = ks.vega_steps(ks.LIVE_ZONES)
    assert [step["type"] for step in steps][-1] == "aggregate"
