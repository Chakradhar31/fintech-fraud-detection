FROM python:3.10.16-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=UTF-8 \
    PIP_DEFAULT_TIMEOUT=300 \
    PIP_RETRIES=10 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# confluent-kafka ships prebuilt wheels with librdkafka (SSL + SASL) bundled,
# so there is no need to compile librdkafka from source any more.
COPY requirements.txt /app/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r /app/requirements.txt

COPY main.py kafka_settings.py check_eventhubs.py /app/

ENTRYPOINT ["python3", "main.py"]
