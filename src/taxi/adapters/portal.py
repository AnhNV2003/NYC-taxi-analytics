"""G4 TLC portal: trang HTML tổng hợp zone x giờ, hai layout (table.summary / div.stats-grid).

Dùng `html.parser` của thư viện chuẩn; chỉ đọc vùng bảng tổng hợp nên menu, quảng cáo, `<script>`
và bảng "Recent trips" tự bị bỏ qua.
"""

from __future__ import annotations

from html.parser import HTMLParser

from taxi.adapters.common import AdapterError, AdapterResult, Context, to_float, to_int, to_ny

# layout 1: thứ tự cột trong table.summary; layout 2: class của span trong div.stat-row
TABLE_COLUMNS = ("zone", "trips", "revenue", "avg_fare", "avg_tip")
SPAN_FIELDS = {"rev": "revenue", "cnt": "trips", "fare": "avg_fare", "tip": "avg_tip"}
# thẻ không có thẻ đóng: không tính vào độ sâu
VOID_TAGS = {"meta", "link", "br", "hr", "img", "input", "source", "wbr", "col", "area", "base"}


class _PortalParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.layout: int | None = None
        self.hour: str | None = None
        self.current_page: str | None = None
        self.rows: list[dict] = []
        self._depth = 0  # độ sâu thẻ, để biết khi nào ra khỏi vùng tổng hợp
        self._area_depth: int | None = None
        self._row: dict | None = None
        self._cell: str | None = None
        self._text: list[str] = []
        self._in_current_page = False

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        classes = (a.get("class") or "").split()
        if tag in VOID_TAGS:
            return
        self._depth += 1
        if tag == "time" and self.hour is None and a.get("datetime"):
            self.hour = a["datetime"]
        elif tag == "a" and {"page", "current"} <= set(classes):
            self._in_current_page = True
        if self._area_depth is None:
            if tag == "table" and "summary" in classes:
                self.layout, self._area_depth = 1, self._depth
            elif tag == "div" and "stats-grid" in classes:
                self.layout, self._area_depth = 2, self._depth
            return
        if self.layout == 1:
            if tag == "tr":
                self._row = {"_cells": []}
            elif tag == "td" and self._row is not None:
                self._cell, self._text = "td", []
        elif tag == "div" and "stat-row" in classes:
            self._row = {"zone": a.get("data-location")}
        elif tag == "span" and self._row is not None:
            field = next((SPAN_FIELDS[c] for c in classes if c in SPAN_FIELDS), None)
            if field:
                self._cell, self._text = field, []

    def handle_endtag(self, tag):
        if tag in VOID_TAGS:
            return
        if self._area_depth is not None:
            if self._cell and tag in ("td", "span"):
                text = "".join(self._text).strip()
                if self.layout == 1:
                    self._row["_cells"].append(text)
                else:
                    self._row[self._cell] = text
                self._cell = None
            elif self._row is not None and (
                (self.layout == 1 and tag == "tr") or (self.layout == 2 and tag == "div")
            ):
                if self.layout == 1:
                    cells = self._row.pop("_cells")
                    # hàng tiêu đề chỉ có <th>
                    if cells:
                        self.rows.append(dict(zip(TABLE_COLUMNS, cells, strict=False)))
                else:
                    self.rows.append(self._row)
                self._row = None
            if self._depth == self._area_depth:
                self._area_depth = None
        if tag == "a":
            self._in_current_page = False
        self._depth -= 1

    def handle_data(self, data):
        if self._cell:
            self._text.append(data)
        elif self._in_current_page and self.current_page is None:
            self.current_page = data.strip()


def money(v: str | None, name: str) -> float | None:
    return to_float(None if v is None else v.replace("$", ""), name)


def compact(v: str | None) -> int | None:
    """`1.2k` -> 1200 (xấp xỉ do trang làm tròn), `950` -> 950."""
    if v is None:
        return None
    text = v.strip().lower()
    scale = 1000 if text.endswith("k") else 1
    f = to_float(text.removesuffix("k"), "trips")
    return None if f is None else int(round(f * scale))


def parse_row(raw: dict, hour, layout: int, page: int | None) -> dict:
    row = {
        "hour": hour,
        "zone": to_int(raw.get("zone"), "zone"),
        "trips": compact(raw.get("trips")),
        "revenue": money(raw.get("revenue"), "revenue"),
        "avg_fare": money(raw.get("avg_fare"), "avg_fare"),
        "avg_tip": money(raw.get("avg_tip"), "avg_tip"),
        "layout": layout,
        "page": page,
    }
    if row["zone"] is None or row["trips"] is None:
        raise AdapterError("missing_field", "zone/trips")
    return row


def parse(payload: str, ctx: Context, page: int | None, hour: str | None) -> AdapterResult:
    result = AdapterResult()
    parser = _PortalParser()
    try:
        parser.feed(payload)
        parser.close()
    except (AssertionError, ValueError) as exc:
        result.errors.append(ctx.error("invalid_html", str(exc), payload))
        return result
    if parser.layout is None:
        result.errors.append(ctx.error("unknown_layout", "không thấy bảng tổng hợp", payload))
        return result
    try:
        hour_ny = to_ny(parser.hour or hour)
        page_no = to_int(page if page is not None else parser.current_page, "page")
    except AdapterError as exc:
        result.errors.append(ctx.error(exc.reason, exc.detail, payload))
        return result
    if hour_ny is None:
        result.errors.append(ctx.error("missing_field", "hour", payload))
        return result
    for raw in parser.rows:
        try:
            result.portal_rows.append(parse_row(raw, hour_ny, parser.layout, page_no))
        except AdapterError as exc:
            result.errors.append(ctx.error(exc.reason, exc.detail, raw))
    return result
