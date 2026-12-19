"""Khởi tạo cấu hình và rút Spark worker sau khi công việc trên máy đã thoát."""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import secrets
import subprocess
import time
from pathlib import Path
from urllib.request import Request, urlopen

MAVEN = "https://repo1.maven.org/maven2"
UI_KEY = "spark.org.apache.spark.ui.JWSFilter.param.secretKey"
CONNECTORS = (
    "org.apache.hadoop_hadoop-aws-3.5.0.jar",
    "software.amazon.awssdk_bundle-2.35.4.jar",
    "software.amazon.s3.analyticsaccelerator_analyticsaccelerator-s3-1.3.1.jar",
    "org.wildfly.openssl_wildfly-openssl-2.2.5.Final.jar",
    "org.apache.spark_spark-sql-kafka-0-10_2.13-4.3.0.jar",
    "org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.3.0.jar",
    "org.apache.kafka_kafka-clients-3.9.2.jar",
    "org.apache.commons_commons-pool2-2.13.1.jar",
)


def init(path: Path) -> None:
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as file:
        file.write(
            f"""spark.authenticate true
spark.authenticate.secret {secrets.token_hex(32)}
spark.network.crypto.enabled true
spark.network.crypto.authEngineVersion 2
spark.master.rest.enabled false
spark.master.ui.decommission.allow.mode DENY
spark.ui.filters org.apache.spark.ui.JWSFilter
{UI_KEY} {secrets.token_urlsafe(32)}
spark.org.apache.spark.ui.JWSFilter.param.requireExpiration true
spark.decommission.enabled true
spark.storage.decommission.enabled true
spark.storage.decommission.shuffleBlocks.enabled true
spark.storage.decommission.rddBlocks.enabled true
spark.worker.cleanup.enabled true
spark.ui.enabled false
spark.ui.showConsoleProgress false
spark.driver.extraClassPath /opt/taxi-spark-jars/*
spark.executor.extraClassPath /opt/taxi-spark-jars/*
"""
        )


def maven_url(name: str) -> str:
    # tên file theo dạng Ivy: <group>_<artifact>-<version>.jar
    group, rest = name.removesuffix(".jar").split("_", 1)
    artifact, version = rest.rsplit("-", 1)
    return f"{MAVEN}/{group.replace('.', '/')}/{artifact}/{version}/{artifact}-{version}.jar"


def fetch_jars(output: Path) -> None:
    """Tải connector từ Maven Central, kiểm SHA-1; file đã có thì bỏ qua."""
    output.mkdir(parents=True, exist_ok=True)
    for name in CONNECTORS:
        target = output / name
        if target.is_file():
            continue
        url = maven_url(name)
        with urlopen(url + ".sha1", timeout=60) as response:
            expected = response.read().decode().split()[0]
        temporary = target.with_suffix(".tmp")
        digest = hashlib.sha1()
        with urlopen(url, timeout=600) as response, temporary.open("wb") as file:
            while chunk := response.read(1 << 20):
                digest.update(chunk)
                file.write(chunk)
        if digest.hexdigest() != expected:
            temporary.unlink()
            raise RuntimeError(f"Sai SHA-1: {url}")
        temporary.replace(target)
        print("đã tải", name)


def encoded(data: bytes) -> bytes:
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def spark_status(url: str, properties: Path) -> dict:
    key = next(
        line.split(maxsplit=1)[1]
        for line in properties.read_text().splitlines()
        if line.split()[:1] == [UI_KEY]
    )
    secret = base64.urlsafe_b64decode(key + "=" * (-len(key) % 4))
    header = encoded(b'{"alg":"HS256","typ":"JWT"}')
    claims = encoded(json.dumps({"exp": int(time.time()) + 30}).encode())
    body = header + b"." + claims
    signature = encoded(hmac.digest(secret, body, hashlib.sha256))
    token = (body + b"." + signature).decode()
    request = Request(url.rstrip("/") + "/json/", headers={"Authorization": "Bearer " + token})
    with urlopen(request, timeout=5) as response:
        return json.load(response)


def worker_container_host(container: str) -> str:
    [inspection] = json.loads(
        subprocess.check_output(["docker", "inspect", "--type=container", container], text=True)
    )
    labels = inspection["Config"]["Labels"] or {}
    if (
        labels.get("com.docker.compose.project") != "nyc-taxi-spark"
        or labels.get("com.docker.compose.service") != "worker"
        or not inspection["State"]["Running"]
    ):
        raise RuntimeError("Cần truyền container worker đang chạy của project nyc-taxi-spark.")
    environment = dict(value.split("=", 1) for value in inspection["Config"]["Env"])
    return environment["SPARK_LOCAL_IP"]


def drain(args: argparse.Namespace) -> None:
    container_host = worker_container_host(args.container)
    worker = spark_status(args.worker_ui, args.config)
    master = spark_status(args.master_ui, args.config)
    active_workers = [item for item in master["workers"] if item["state"] == "ALIVE"]
    matches = [item for item in master["workers"] if item["id"] == worker["id"]]
    if not matches or matches[0]["host"] != container_host:
        raise RuntimeError("Địa chỉ worker không khớp container đã chọn.")
    if matches[0]["state"] not in {"ALIVE", "DECOMMISSIONED"}:
        raise RuntimeError("Master chưa ghi nhận worker này.")
    if matches[0]["state"] == "ALIVE":
        if (master["activeapps"] or master["activedrivers"]) and len(active_workers) < 2:
            raise RuntimeError("Đang có job chạy và cụm chỉ còn một worker.")
        subprocess.run(["docker", "kill", "--signal=PWR", args.container], check=True)

    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        master = spark_status(args.master_ui, args.config)
        worker = spark_status(args.worker_ui, args.config)
        states = {item["id"]: item["state"] for item in master["workers"]}
        if (
            states.get(worker["id"]) == "DECOMMISSIONED"
            and worker["coresused"] == 0
            and worker["memoryused"] == 0
            and not worker["executors"]
        ):
            subprocess.run(["docker", "stop", args.container], check=True)
            print("Master đã rút worker và container đã dừng.")
            return
        time.sleep(1)
    raise RuntimeError("Hết thời gian chờ rút worker. Container vẫn đang chạy để hoàn tất job.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    init_parser = commands.add_parser("init")
    init_parser.add_argument("--config", required=True, type=Path)
    jars_parser = commands.add_parser("fetch-jars")
    jars_parser.add_argument("--output", required=True, type=Path)
    status_parser = commands.add_parser("status")
    status_parser.add_argument("--config", required=True, type=Path)
    status_parser.add_argument("--master-ui", required=True)
    drain_parser = commands.add_parser("drain")
    for name in ("master-ui", "worker-ui", "container"):
        drain_parser.add_argument("--" + name, required=True)
    drain_parser.add_argument("--config", required=True, type=Path)
    drain_parser.add_argument("--timeout", type=int, default=120)
    args = parser.parse_args()
    if args.action == "init":
        init(args.config)
    elif args.action == "fetch-jars":
        fetch_jars(args.output)
    elif args.action == "status":
        print(json.dumps(spark_status(args.master_ui, args.config), indent=2))
    else:
        drain(args)


if __name__ == "__main__":
    main()
