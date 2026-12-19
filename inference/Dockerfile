# ---------- Stage 1: builder ----------
FROM python:3.10.16-slim-bookworm AS builder

RUN apt-get update && \
    apt-get install -y --no-install-recommends wget ca-certificates && \
    rm -rf /var/lib/apt/lists/*

ENV SPARK_VERSION=3.5.4 \
    HADOOP_VERSION=3 \
    SCALA_VERSION=2.12 \
    KAFKA_CLIENTS_VERSION=3.4.1
# dlcdn.apache.org only hosts the newest releases; older ones live on archive.apache.org
ENV SPARK_FILENAME=spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz

RUN wget -q -c --tries=20 --timeout=120 --waitretry=10 --retry-connrefused "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${SPARK_FILENAME}" && \
    tar xzf "${SPARK_FILENAME}" -C /tmp && rm "${SPARK_FILENAME}" && \
    mv "/tmp/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}" /spark

# Kafka connector + its runtime deps (versions match what spark-sql-kafka 3.5.4 was built against)
ENV WGET="wget -q -c --tries=20 --timeout=120 --waitretry=10 --retry-connrefused"
RUN M=https://repo1.maven.org/maven2 && cd /spark/jars && \
    $WGET $M/org/apache/spark/spark-sql-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar && \
    $WGET $M/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_VERSION}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_VERSION}-${SPARK_VERSION}.jar && \
    $WGET $M/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar && \
    $WGET $M/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

RUN python -m venv /opt/venv
ENV PIP_DEFAULT_TIMEOUT=300 \
    PIP_RETRIES=10 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
ENV PATH="/opt/venv/bin:$PATH"
COPY requirements.txt /tmp/requirements.txt
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install -r /tmp/requirements.txt

# ---------- Stage 2: runtime ----------
FROM python:3.10.16-slim-bookworm AS runtime

RUN apt-get update && \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /spark /spark
COPY --from=builder /opt/venv /opt/venv

ENV SPARK_HOME=/spark \
    PATH="/spark/bin:/opt/venv/bin:$PATH" \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    PYTHONUNBUFFERED=1

RUN cp /spark/conf/log4j2.properties.template /spark/conf/log4j2.properties && \
    sed -i 's/rootLogger.level = info/rootLogger.level = warn/' /spark/conf/log4j2.properties

WORKDIR /app
COPY main.py kafka_settings.py /app/

RUN useradd -m sparkuser && mkdir -p /app/checkpoints && chown -R sparkuser:sparkuser /app /spark
USER sparkuser

# Arrow (pandas_udf) needs these JVM flags on Java 17
CMD ["spark-submit", "--driver-memory", "1g", \
     "--conf", "spark.driver.extraJavaOptions=-Dio.netty.tryReflectionSetAccessible=true --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED", \
     "/app/main.py"]
