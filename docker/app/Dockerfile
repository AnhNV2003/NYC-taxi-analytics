# Image chung cho simulator, crawler, streaming job và query API (Python + Java cho Spark).
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless curl libgomp1 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/project
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Code và cấu hình được mount vào khi chạy dev; COPY để image chạy được độc lập trên cụm.
COPY src /opt/project/src
COPY conf /opt/project/conf
ENV PYTHONPATH=/opt/project/src \
    PROJECT_ROOT=/opt/project \
    PYTHONUNBUFFERED=1
