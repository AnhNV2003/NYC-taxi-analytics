FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

RUN pip install --no-cache-dir fastapi==0.165.2 uvicorn==0.55.0 paramiko==5.1.0 \
    confluent-kafka==2.16.2 pyyaml==6.0.4

COPY src/serving/cluster*.py serving/
COPY src/serving/static serving/static

EXPOSE 8010
CMD ["uvicorn", "serving.cluster:app", "--host", "0.0.0.0", "--port", "8010"]
