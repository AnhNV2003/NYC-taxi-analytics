"""C1-C4: crawler cho từng nguồn giả lập."""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta

import requests

from crawler.base import SIM_URL, Crawler, envelope, virtual_now
from simulator.store import decode_cursor

API_KEY = os.environ.get("SIM_API_KEY", "dev-key")


class CurbCrawler(Crawler):
    """C1: poll REST theo cursor; 410 thì đổi API version; ghi nhận khoảng mất khi quá hạn lưu."""

    source = "curb"
    retention = timedelta(hours=72)

    def recover(self, start: datetime, end: datetime, *, corrections: bool = False) -> int:
        """Kéo bù một khoảng khép kín, độc lập với cursor của luồng chính."""
        version = self.state.get("api_version", "v2")
        lower = virtual_now(self.http) - self.retention
        if start < lower:
            self.gap(start, min(end, lower), "backfill outside retention")
            start = lower
        params = {"from": start.isoformat(), "to": end.isoformat(), "limit": 500}
        if corrections:
            params["updated_since"] = start.isoformat()
        count = 0
        while start <= end and not self.stop.is_set():
            url = f"{SIM_URL}/curb/{version}/trips"
            resp = self.http.get(url, params=params, headers={"X-API-Key": API_KEY})
            if resp.status_code == 410:
                version = resp.json()["detail"]["use"].split("/")[2]
                continue
            resp.raise_for_status()
            body = resp.json()
            if body["data"]:
                env = envelope(
                    self.source,
                    self.crawler_id,
                    resp,
                    resp.url,
                    resp.text,
                    "application/json",
                    {"backfill": True, "corrections_only": corrections},
                )
                self.sink.send(self.topic, body["next_cursor"], env)
                count += len(body["data"])
                self.sink.flush()
            if not body["has_more"]:
                return count
            params["cursor"] = body["next_cursor"]
        return count

    def poll(self) -> float:
        version = self.state.get("api_version", "v2")
        now = virtual_now(self.http)
        last_seen = self.state.get("last_crawl_virtual")
        if last_seen and now - datetime.fromisoformat(last_seen) > self.retention:
            self.gap(datetime.fromisoformat(last_seen), now - self.retention, "retention exceeded")
        pages = 0
        while not self.stop.is_set():
            params = {"limit": 500}
            if self.state.get("cursor"):
                params["cursor"] = self.state["cursor"]
            url = f"{SIM_URL}/curb/{version}/trips"
            resp = self.http.get(url, params=params, headers={"X-API-Key": API_KEY})
            if resp.status_code == 410:
                version = resp.json()["detail"]["use"].split("/")[2]
                self.state["api_version"] = version
                continue
            resp.raise_for_status()
            body = resp.json()
            if body["data"]:
                env = envelope(
                    self.source, self.crawler_id, resp, resp.url, resp.text, "application/json"
                )
                self.sink.send(self.topic, body["next_cursor"], env)
                self.metrics.inc("records", len(body["data"]))
                self.metrics.inc("payloads")
                last = body["data"][-1]
                updated = last.get("updated_at")
                if updated:
                    lag = now - datetime.fromisoformat(updated).replace(tzinfo=None)
                    self.metrics.set("crawl_lag_seconds", max(lag.total_seconds(), 0))
            self.state["cursor"] = body["next_cursor"]
            pages += 1
            if not body["has_more"]:
                break
            if pages % 20 == 0:
                self.commit()
        if last_seen and datetime.fromisoformat(last_seen) < now:
            # Các bản sửa mới có thể đến sau lượt poll chính.
            corrections = self.recover(datetime.fromisoformat(last_seen), now, corrections=True)
            self.metrics.inc("corrections", corrections)
        self.state["last_crawl_virtual"] = now.isoformat()
        self.metrics.set("virtual_now", now.isoformat())
        self.commit()
        return 2.0


class CmtCrawler(Crawler):
    """C2: theo dõi listing, tải file mới hoặc file nộp lại (revision mới), bỏ file `.tmp`."""

    source = "cmt"
    retention = timedelta(days=7)

    def poll(self) -> float:
        now = virtual_now(self.http)
        seen: dict[str, int] = self.state.setdefault("files", {})
        listing = self.http.get(f"{SIM_URL}/cmt/files")
        listing.raise_for_status()
        files = [f for f in listing.json() if not f["name"].endswith(".tmp")]
        names = {f["name"] for f in files}
        newest = self.state.get("newest")
        if newest and files and newest not in names and newest < min(names):
            self.gap(
                datetime.fromisoformat(self.state["newest_at"]),
                now - self.retention,
                "files expired",
            )
        for f in files:
            if seen.get(f["name"], 0) >= f["revision"]:
                continue
            url = f"{SIM_URL}/cmt/files/{f['name']}"
            resp = self.http.get(url)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            extra = {"file_name": f["name"], "revision": f["revision"]}
            env = envelope(
                self.source, self.crawler_id, resp, url, resp.content, "application/gzip", extra
            )
            self.sink.send(self.topic, f"{f['name']}#{f['revision']}", env)
            seen[f["name"]] = f["revision"]
            self.state["newest"], self.state["newest_at"] = f["name"], now.isoformat()
            self.metrics.inc("payloads")
            self.metrics.inc("bytes", len(resp.content))
        # chỉ nhớ file còn trong listing
        self.state["files"] = {n: r for n, r in seen.items() if n in names}
        self.metrics.set("virtual_now", now.isoformat())
        self.commit()
        return 5.0


class PushCrawler(Crawler):
    """C3: giữ kết nối SSE, nối lại bằng Last-Event-ID; bỏ event không phải chuyến đi."""

    source = "mh"

    def report_expired_replay(self, payload: str) -> None:
        if payload.startswith("{"):
            notice = json.loads(payload)
            start = datetime.fromisoformat(notice["gap_start"])
            end = datetime.fromisoformat(notice["gap_end"])
        elif cursor := self.state.get("last_event_id"):
            start = decode_cursor(cursor)[0].to_pydatetime()
            end = virtual_now(self.http) - timedelta(hours=1)
        else:
            return
        if start < end:
            self.gap(start, end, "push replay window exceeded")

    def poll(self) -> float:
        headers = {"Accept": "text/event-stream"}
        if self.state.get("last_event_id"):
            headers["Last-Event-ID"] = self.state["last_event_id"]
        url = f"{SIM_URL}/push/stream"
        self.metrics.inc("connections")
        event, data, event_id = "message", [], None
        last_commit = time.monotonic()
        try:
            with requests.get(url, headers=headers, stream=True, timeout=(10, 60)) as resp:
                resp.raise_for_status()
                for raw in resp.iter_lines(decode_unicode=True):
                    if self.stop.is_set():
                        break
                    if time.monotonic() - last_commit > 10:
                        # kết nối SSE kéo dài: commit + metrics định kỳ (heartbeat 2 giây/lần)
                        self.commit()
                        self.sink.index("crawler-metrics", self.metrics.snapshot())
                        last_commit = time.monotonic()
                    if raw:
                        field, _, value = raw.partition(":")
                        value = value[1:] if value.startswith(" ") else value
                        if field == "event":
                            event = value
                        elif field == "data":
                            data.append(value)
                        elif field == "id":
                            event_id = value
                        continue
                    # dòng trống: kết thúc một event
                    if event == "trip" and data:
                        extra = {"event": event, "event_id": event_id}
                        env = envelope(
                            self.source,
                            self.crawler_id,
                            resp,
                            url,
                            "\n".join(data),
                            "text/event-stream",
                            extra,
                        )
                        self.sink.send(self.topic, event_id or "", env)
                        self.state["last_event_id"] = event_id
                        self.metrics.inc("records")
                    elif event == "heartbeat" and event_id:
                        self.state["last_event_id"] = event_id
                        self.metrics.set("virtual_now", "".join(data))
                    elif event == "system_notice" and "replay window exceeded" in "".join(data):
                        self.report_expired_replay("".join(data))
                    else:
                        self.metrics.inc(f"ignored_{event}")
                    event, data, event_id = "message", [], None
        except requests.RequestException as exc:
            self.metrics.inc("disconnects")
            self.metrics.set("last_error", str(exc)[:200])
        self.commit()
        return 1.0


class PortalScraper(Crawler):
    """C4: mỗi giờ ảo cào các trang của giờ vừa xong; bù lại các giờ bị lỡ (tối đa 72 giờ)."""

    source = "portal"

    def poll(self) -> float:
        now = virtual_now(self.http)
        latest = now.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
        done = self.state.get("last_hour")
        start = datetime.fromisoformat(done) + timedelta(hours=1) if done else latest
        start = max(start, latest - timedelta(hours=71))
        hour = start
        while hour <= latest and not self.stop.is_set():
            page, pages = 1, 1
            while page <= pages:
                url = f"{SIM_URL}/portal/"
                resp = self.http.get(url, params={"page": page, "hour": hour.isoformat()})
                if resp.status_code == 404:
                    break
                resp.raise_for_status()
                pages = max(pages, resp.text.count("class='page"))
                extra = {"page": page, "hour": hour.isoformat()}
                env = envelope(
                    self.source, self.crawler_id, resp, resp.url, resp.text, "text/html", extra
                )
                self.sink.send(self.topic, f"{hour:%Y%m%d%H}-{page}", env)
                self.metrics.inc("payloads")
                page += 1
            self.state["last_hour"] = hour.isoformat()
            hour += timedelta(hours=1)
        self.metrics.set("virtual_now", now.isoformat())
        self.commit()
        return 5.0


CRAWLERS = {c.source: c for c in (CurbCrawler, CmtCrawler, PushCrawler, PortalScraper)}
