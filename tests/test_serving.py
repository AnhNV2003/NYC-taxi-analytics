from datetime import datetime

from serving.api import split
from serving.handoff import alias_actions
from taxi.es import NY


def t(h):
    return datetime(2023, 9, 1, h, tzinfo=NY)


def test_split_around_cutoff():
    assert split(t(1), t(5), t(3)) == [("batch", t(1), t(3)), ("realtime", t(3), t(5))]
    assert split(t(1), t(3), t(3)) == [("batch", t(1), t(3))]
    assert split(t(3), t(5), t(3)) == [("realtime", t(3), t(5))]
    assert split(t(1), t(5), None) == [("realtime", t(1), t(5))]


def test_alias_filters_are_complementary():
    acts = alias_actions("zone-demand", "batch-x-r1", "realtime-x", "2023-09-01T00:00:00-04:00")
    assert "remove" in acts[0]
    batch, live = acts[1]["add"], acts[2]["add"]
    assert batch["filter"]["range"]["window_start"] == {"lt": "2023-09-01T00:00:00-04:00"}
    rng, grain = live["filter"]["bool"]["filter"]
    assert rng["range"]["window_start"] == {"gte": "2023-09-01T00:00:00-04:00"}
    # chỉ độ mịn 1h, khớp grain của batch, nên tổng trên alias không đếm trùng
    assert grain == {"term": {"grain": "1h"}}


def test_batch_kpi_does_not_sort_by_unmapped_zone():
    from unittest.mock import Mock

    from serving.api import _search

    es = Mock()
    es.search.return_value = {"hits": {"hits": []}}
    _search(es, "batch-daily_kpi", [], ["date", "trips"], 10)
    assert es.search.call_args.kwargs["sort"] == ["window_start"]
