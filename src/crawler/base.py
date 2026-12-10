"""C0: khung crawler dùng chung.

- Envelope chung: {source, crawler_id, crawled_at, request{url, status, headers}, content_type,
  payload_encoding, payload}; payload giữ nguyên bản (gzip thì base64).
- Producer Kafka idempotent (acks=all); checkpoint chỉ lưu SAU khi Kafka xác nhận: restart có
  thể gửi lại lô cuối (trùng) nhưng không mất; trùng được khử theo trip_uid ở S2/B1.
- Checkpoint lưu trên object store (`state/crawler/<id>.json`), không ghi đĩa local.
- HTTP: retry + backoff, tôn trọng Retry-After của 429; metrics đẩy vào ES `crawler-metrics`.
"""

from __future__ import annotations

import base64
import json
import logging
import os
import socket
import threading
import time
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime

import requests
from confluent_kafka import Producer
from pyarrow import fs

from project_config import DEFAULT_ES_URL, DEFAULT_KAFKA_BOOTSTRAP
from taxi.storage import STATE, key, object_store

log = logging.getLogger("crawler")

SIM_URL = os.environ.get("SIM_URL", "http://localhost:8000")
SAFE_HEADERS = {"content-type", "x-revision", "retry-after", "last-event-id", "content-length"}

TOPICS = {
    "curb": "raw.curb.api",
    "cmt": "raw.cmt.files",
    "mh": "raw.mh.push",
    "portal": "raw.portal.html",
}


def utcnow() -> str:
    return datetime.now(UTC).isoformat()


def envelope(
    source: str,
    crawler_id: str,
    resp: requests.Response | None,
    url: str,
    payload: bytes | str,
    content_type: str,
    extra: dict | None = None,
) -> dict:
    if isinstance(payload, bytes):
        encoding, text = "base64", base64.b64encode(payload).decode()
    else:
        encoding, text = "utf-8", payload
    headers = {}
    status = None
    if resp is not None:
        status = resp.status_code
        headers = {k.lower(): v for k, v in resp.headers.items() if k.lower() in SAFE_HEADERS}
    env = {
        "source": source,
        "crawler_id": crawler_id,
        "crawled_at": utcnow(),
        "request": {"url": url, "status": status, "headers": headers},
        "content_type": content_type,
        "payload_encoding": encoding,
        "payload": text,
    }
    if extra:
        env.update(extra)
    return env


class Checkpoint:
    """Trạng thái crawler trên object store."""

    def __init__(self, crawler_id: str, s3: fs.S3FileSystem | None = None):
        self.path = key(STATE, "crawler", f"{crawler_id}.json")
        self.s3 = s3 or object_store()

    def load(self) -> dict:
        try:
            with self.s3.open_input_stream(self.path) as f:
                return json.loads(f.read().decode())
        except FileNotFoundError:
            return {}

    def save(self, state: dict) -> None:
        with self.s3.open_output_stream(self.path) as f:
            f.write(json.dumps(state).encode())


@dataclass
class Metrics:
    crawler_id: str
    source: str
    counters: dict = field(default_factory=dict)
    gauges: dict = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def inc(self, name: str, n: int = 1) -> None:
        with self.lock:
            self.counters[name] = self.counters.get(name, 0) + n

    def set(self, name: str, value) -> None:
        with self.lock:
            self.gauges[name] = value

    def snapshot(self) -> dict:
        with self.lock:
            doc = {
                "@timestamp": utcnow(),
                "crawler_id": self.crawler_id,
                "source": self.source,
                **self.counters,
                **self.gauges,
            }
            self.counters = {}
        return doc


class Sink:
    """Producer Kafka idempotent + gửi metrics/gap vào Elasticsearch."""

    def __init__(self, bootstrap: str = DEFAULT_KAFKA_BOOTSTRAP, es_url: str = DEFAULT_ES_URL):
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "enable.idempotence": True,
                "acks": "all",
                "compression.type": "lz4",
                "linger.ms": 50,
                "message.max.bytes": 4_000_000,
                "client.id": f"crawler-{socket.gethostname()}",
            }
        )
        self.es_url = es_url.rstrip("/")
        self.errors: list[str] = []

    def _report(self, err, _msg) -> None:
        if err is not None:
            self.errors.append(str(err))

    def send(self, topic: str, key_: str, env: dict) -> None:
        data = json.dumps(env, separators=(",", ":")).encode()
        while True:
            try:
                self.producer.produce(topic, data, key=key_.encode(), on_delivery=self._report)
                break
            except BufferError:
                self.producer.poll(0.5)
        self.producer.poll(0)

    def flush(self) -> None:
        """Chờ Kafka xác nhận hết; lỗi thì ném ngoại lệ để KHÔNG lưu checkpoint."""
        remaining = self.producer.flush(60)
        if remaining or self.errors:
            errors, self.errors = self.errors, []
            raise RuntimeError(f"Kafka delivery failed: {remaining} pending, {errors[:3]}")

    def index(
        self, index: str, doc: dict, doc_id: str | None = None, durable: bool = False
    ) -> None:
        """Ghi một document vào ES. `durable`: thử lại, vẫn lỗi thì ném ngoại lệ để caller
        không lưu checkpoint (lượt sau phát hiện lại và ghi lại, id cố định nên không trùng)."""
        url = f"{self.es_url}/{index}/_doc" + (f"/{doc_id}" if doc_id else "")
        attempts = 5 if durable else 1
        error = ""
        for attempt in range(attempts):
            try:
                resp = requests.post(url, json=doc, timeout=10)
                if resp.status_code < 300:
                    return
                error = f"HTTP {resp.status_code}: {resp.text[:200]}"
            except requests.RequestException as exc:
                error = str(exc)
            if attempt + 1 < attempts:
                time.sleep(min(2**attempt, 10))
        log.warning("ES %s: %s", index, error)
        if durable:
            raise RuntimeError(f"không ghi được {index}: {error}")


class HttpClient:
    """GET có retry/backoff; 429 chờ theo Retry-After; giới hạn tốc độ tối thiểu giữa 2 request."""

    def __init__(self, metrics: Metrics, min_interval: float = 0.05, max_retries: int = 8):
        self.session = requests.Session()
        self.metrics = metrics
        self.min_interval = min_interval
        self.max_retries = max_retries
        self._last = 0.0

    def get(self, url: str, **kwargs) -> requests.Response:
        kwargs.setdefault("timeout", 30)
        delay = 0.5
        for attempt in range(self.max_retries):
            wait = self.min_interval - (time.monotonic() - self._last)
            if wait > 0:
                time.sleep(wait)
            self._last = time.monotonic()
            self.metrics.inc("requests")
            try:
                resp = self.session.get(url, **kwargs)
            except requests.RequestException as exc:
                self.metrics.inc("errors_network")
                log.warning("network error %s (%s), retry %d", url, exc, attempt + 1)
                time.sleep(delay)
                delay = min(delay * 2, 30)
                continue
            if resp.status_code == 429:
                self.metrics.inc("errors_429")
                time.sleep(float(resp.headers.get("Retry-After", delay)))
                continue
            if resp.status_code >= 500:
                self.metrics.inc("errors_5xx")
                time.sleep(delay)
                delay = min(delay * 2, 30)
                continue
            return resp
        raise RuntimeError(f"giving up on {url} after {self.max_retries} attempts")


def virtual_now(http: HttpClient) -> datetime:
    return datetime.fromisoformat(http.get(f"{SIM_URL}/clock").json()["virtual_now"])


class Crawler:
    """Vòng lặp chung: `poll()` làm một lượt và trả về số giây nghỉ trước lượt sau."""

    source = ""

    def __init__(self, sink: Sink, crawler_id: str | None = None):
        self.crawler_id = crawler_id or f"{self.source}-1"
        self.sink = sink
        self.metrics = Metrics(self.crawler_id, self.source)
        self.http = HttpClient(self.metrics)
        self.checkpoint = Checkpoint(self.crawler_id)
        self._committed = self.checkpoint.load()
        self.state = deepcopy(self._committed)
        self.topic = TOPICS[self.source]
        self.stop = threading.Event()

    def poll(self) -> float:
        raise NotImplementedError

    def commit(self) -> None:
        """Kafka xác nhận xong mới lưu checkpoint."""
        try:
            self.sink.flush()
            self.checkpoint.save(self.state)
        except Exception:
            self.state = deepcopy(self._committed)
            raise
        self._committed = deepcopy(self.state)

    def gap(self, start: datetime, end: datetime, reason: str) -> None:
        """Ghi nhận khoảng dữ liệu đã mất (nguồn hết hạn lưu trước khi kịp crawl)."""
        log.warning("%s gap %s -> %s: %s", self.crawler_id, start, end, reason)
        doc = {
            "@timestamp": utcnow(),
            "crawler_id": self.crawler_id,
            "source": self.source,
            "gap_start": start.isoformat(),
            "gap_end": end.isoformat(),
            "reason": reason,
        }
        doc_id = f"{self.crawler_id}-{start:%Y%m%dT%H%M%S}"
        self.sink.index("crawler-gaps", doc, doc_id=doc_id, durable=True)

    def run(self, metrics_every: float = 15.0) -> None:
        last_metrics = time.monotonic()
        while not self.stop.is_set():
            try:
                pause = self.poll()
            except Exception:  # crawler không được chết: log rồi thử lại
                self.state = deepcopy(self._committed)
                log.exception("%s poll failed", self.crawler_id)
                self.metrics.inc("errors_poll")
                pause = 5.0
            if time.monotonic() - last_metrics >= metrics_every:
                self.sink.index("crawler-metrics", self.metrics.snapshot())
                last_metrics = time.monotonic()
            self.stop.wait(pause)
