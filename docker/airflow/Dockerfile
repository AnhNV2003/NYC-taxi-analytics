# Image Airflow = image chính thức + Java + PySpark để task chạy được job Spark của project.
ARG AIRFLOW_IMAGE=apache/airflow:3.4.0-python3.12
FROM ${AIRFLOW_IMAGE}

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless libgomp1 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow
COPY docker/airflow/requirements.txt /tmp/requirements-airflow.txt
# Ghim phiên bản Airflow để pip không tự đổi khi cài thêm gói.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt

USER root
# Tạo lại trust store cho Java để Spark tải connector từ Maven qua HTTPS.
RUN if ! command -v which >/dev/null; then \
        update-alternatives --install /usr/bin/which which /usr/bin/which.debianutils 10; \
    fi \
    && update-ca-certificates --fresh \
    && dpkg-reconfigure ca-certificates-java \
    && test -s /etc/ssl/certs/java/cacerts

USER airflow
