FROM apache/airflow:2.11.2

USER root
RUN mkdir -p /app/models && chown -R airflow:0 /app

USER airflow
COPY requirements.txt /tmp/requirements.txt
ENV PIP_DEFAULT_TIMEOUT=300 \
    PIP_RETRIES=10 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Re-pin apache-airflow in the same command so pip never upgrades/downgrades Airflow itself
RUN --mount=type=cache,target=/home/airflow/.cache/pip,uid=50000,gid=0 \
    pip install "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt
