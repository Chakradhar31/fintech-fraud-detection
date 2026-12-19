# Real-Time Fraud Detection (Kafka · Airflow · MLflow · Spark)

An end-to-end fraud detection system. It's an updated version of the *"Fraud Detection Solution from Scratch"* tutorial that runs on current tooling.

```
producer (x2) ──► Azure Event Hubs "transactions" ──► Airflow DAG: features → SMOTE + XGBoost → MLflow (+ MinIO)
                          │                                                   │
                          └──► Spark Structured Streaming ◄── models/fraud_detection_model.pkl
                                         │
                                         └──► Azure Event Hubs "fraud_predictions"
```

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | airflow / airflow |
| MLflow | http://localhost:5500 | – |
| MinIO console | http://localhost:9001 | minio / minio123 |
| Event Hubs | Azure portal → your namespace | – |

## Requirements
- Docker Desktop (or Docker Engine + Compose v2) with **at least 8 GB RAM and 4 CPUs** allocated
- ~15 GB free disk space

## 1. Azure Event Hubs (already set up)
This project is configured for the namespace **`fraud-detection-eh`** (resource group `rg-fraud-detection`, Central India):

| Event hub (= Kafka topic) | Partitions | Retention | Used by |
|---|---|---|---|
| `transactions` | 6 | 24 h | producer writes · training + Spark read |
| `fraud_predictions` | 2 | 24 h | Spark writes fraud alerts |

Before the first run, check two things in the portal:
- **Pricing tier:** namespace → Overview → *Pricing tier* must be **Standard** or higher. Basic has no Kafka endpoint, and its retention is capped at 24 h.
- **Networking:** if *Public network access* is "Selected networks", add your current IP. The containers connect out on port **9093**.

Because retention is 24 h, training only sees the last 24 hours of transactions. Run training within a day of producing data.

## 2. Run

```bash
# 1. Create .env and paste ONE value: EVENTHUBS_SAS_KEY
#    (portal → fraud-detection-eh → Shared access policies → RootManageSharedAccessKey → Primary key)
cp .env.example .env
#    Linux only: also set AIRFLOW_UID to the output of `id -u`

# 2. Build the images (first build takes 10–20 min)
docker compose build

# 3. Pre-flight: test key, network, both event hubs, and send/receive
docker compose run --rm --no-deps --entrypoint python producer check_eventhubs.py
#    Every line must show [OK]. If one shows [FAIL], it prints the likely cause.

# 4. Start the platform
docker compose up -d
docker compose ps                 # wait until the airflow-* services show "healthy"
docker compose logs -f producer   # expect "Kafka: fraud-detection-eh.servicebus.windows.net:9093
                                  #  (SASL_SSL, Azure Event Hubs)", then "Produced 1000 transactions"...
                                  # Portal → transactions → Overview: Incoming Messages rises

# 5. After ~30 min of data, train
#    http://localhost:8080 (airflow / airflow) → unpause "fraud_detection_training" → ▶ Trigger DAG
#    Result: models/fraud_detection_model.pkl + _meta.json, and the run in MLflow (localhost:5500)

# 6. Start real-time inference
docker compose --profile inference up -d --build inference
docker compose logs -f inference
```

**Seeing the fraud alerts:** the pre-flight check leaves one `{"preflight": true}` test message here, which you can ignore. Open the `fraud_predictions` event hub in the portal → **Data Explorer** → View events. Incoming Messages on that hub shows the alert rate.

Stop everything with `docker compose --profile inference down`. Add `-v` to wipe the local databases and artifacts. Your Event Hubs data isn't affected.

### Running without Azure (local Kafka)
In `.env`, empty `EVENTHUBS_SAS_KEY` and uncomment the three local-Kafka lines at the bottom. Then add `--profile local-kafka` to every `docker compose` command. Read alerts with:
`docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic fraud_predictions`

### Troubleshooting
- **`Read timed out` / `ReadTimeoutError` during `--build`**: your internet connection was too slow or dropped, not a bug in the code. Builds now retry, and already-downloaded packages are cached, so a rerun continues where it stopped. On slow Wi-Fi, build one image at a time:
  ```bash
  for s in mlflow-server producer airflow-webserver; do docker compose --profile local-kafka build $s; done
  docker compose --profile inference build inference
  docker compose --profile local-kafka up -d
  ```
- **Run the pre-flight check first** (step 3). It catches almost every Azure problem with a specific message.
- **`SASL authentication error` / `Authentication failed`**: wrong or regenerated key. Copy the *Primary key* again. Alternatively, you can paste a full namespace connection string into `KAFKA_EVENTHUBS_CONNECTION_STRING`. A string from inside an event hub (contains `EntityPath=`) is rejected with a clear error.
- **Producer: `Connect to ... :9093 failed` / timeouts**: namespace Networking blocks your IP, or your network blocks outbound port 9093.
- **Training: `Topic/event hub "transactions" not found`**: create the event hub (step 1). Event hub names are the topic names.
- **Messages "sent" but the hub stays empty**: you set `KAFKA_COMPRESSION=gzip` on a Standard tier namespace. Set it to `none`.
- **`Unsupported Kafka feature` / connection refused right away**: the namespace is Basic tier. Kafka needs Standard or higher.
- **`No model at /app/models/...`**: inference started before training. Run step 4 first.
- **Training: `No positive samples` / low recall**: not enough data yet. Let the producer run longer.
- **Permission denied on `models/` or `logs/` (Linux)**: `AIRFLOW_UID` in `.env` must match `id -u`.
- **Postgres: database "mlflow" does not exist**: `docker compose down -v`, then start again.
- **Exit code 137**: Docker is out of memory. Give it more RAM.

**Costs:** a Standard namespace bills per throughput unit per hour whether or not anything is running, plus a small per-million-events charge. The default producer rate (~40 events/s) fits in 1 TU. Stop the producer (`docker compose stop producer`) when you aren't using it.

## What was changed from the tutorial code (and why)

**Dependencies (the main source of the errors)**
- Every `requirements.txt` was unpinned, so installs now pull pandas 3, numpy 2.5, scikit-learn 1.10, PySpark 4.3 and MLflow 3.18, which the code wasn't written for. Everything is now pinned to a set that was tested together: numpy 1.26.4, pandas 2.2.3, scikit-learn 1.5.2, imbalanced-learn 0.12.4, xgboost 2.1.4, MLflow 3.1.4.
- Training and inference use **identical** ML versions, so the pickled model loads correctly in Spark.
- `pyspark` is pinned to 3.5.4 to match the Spark 3.5.4 runtime in the inference image. An unpinned install gives PySpark 4.x, which doesn't match.
- `imblearn` (a deprecated shim package) was replaced with `imbalanced-learn`. Unused heavy packages were removed (catboost, lightgbm, pyspark in Airflow, grpcio, dill, and others).

**Infrastructure**
- **Airflow 2.10.5 → 2.11.2** (the last 2.x release). Airflow is re-pinned in the same `pip install` so it can't be silently upgraded. MLflow 3.1.4 is used because Airflow 2.11's dependencies (`packaging>=25`) are incompatible with every MLflow 2.x release.
- **Azure Event Hubs support.** The original pointed at the tutorial author's Confluent Cloud clusters (two *different* ones in `.env` and `config.yaml`) with credentials that no longer work. All three components share `kafka_settings.py`, which builds the connection from `EVENTHUBS_NAMESPACE` + `EVENTHUBS_SAS_KEY` (or a full `KAFKA_EVENTHUBS_CONNECTION_STRING`). `config.yaml` defaults to `fraud-detection-eh`. `producer/check_eventhubs.py` is a pre-flight connectivity check. The Spark sink disables idempotent producing on Event Hubs. The bootstrap server, SASL_SSL/PLAIN and the `$ConnectionString` username are derived from it, so no `$` goes in `.env`, where docker compose would expand it. Event Hubs-recommended timeouts are applied (`request.timeout.ms` ≥ 60s, keepalive, metadata age). Compression is configurable and defaults to none, because Kafka gzip on Event Hubs is documented only for Premium/Dedicated.
- **Optional local Kafka** (`apache/kafka:3.9.1`, KRaft) behind the `local-kafka` profile, for running without Azure.
- **MinIO**: the `minio/minio` and `minio/mc` images are no longer published. MinIO now uses `cgr.dev/chainguard/minio`, and the MLflow container creates the bucket itself (`mlflow/create_bucket.py`). The `mc` service and `wait-for-it.sh` were removed. `platform: linux/amd64` was removed so it runs natively on Apple Silicon.
- **Producer image**: it no longer compiles librdkafka from source. The `confluent-kafka` wheel already bundles it with SSL and SASL.
- **Inference image**: Spark is downloaded from `archive.apache.org` (the `dlcdn` link only serves the newest releases). Kafka connector JARs match Spark 3.5.4's own versions (kafka-clients 3.4.1). JVM flags were added so Arrow / `pandas_udf` works on Java 17. The fake healthcheck (nothing listened on port 8000) was removed.
- **docker-compose**: fixed the `./env:/app/.env` typo in the inference volume (it should be `./.env`). Services now wait for healthy dependencies. Inference is behind a profile so it only starts after a model exists. One Airflow worker instead of two, to save RAM.

**Training code (`dags/fraud_detection_training.py`)**
- Removed `from numpy.array_api import astype`. That module no longer exists, so the import crashed immediately.
- `pd.to_datetime(..., format='ISO8601')`: fixes the `time data ... doesn't match format` crash in your logs. Python's `isoformat()` drops the microseconds when they're 0, so the timestamps come in mixed formats.
- The Kafka consumer moved from `kafka-python` to `confluent-kafka`, the Python client Microsoft documents for Event Hubs. Connection settings come from `.env`, and credentials never live in `config.yaml`.
- **Training never finished while the producer was running.** It stopped only after 10 s with no messages, which never happens with a live stream. It now snapshots each partition's end offset and reads exactly up to it. The read is also capped (`max_messages`) to protect the worker's memory.
- Matplotlib uses the headless `Agg` backend. Plots and the pipeline cache go to temp directories.
- MLflow 3: `log_model(name=...)`, and the registered model name comes from config.
- The tuned decision threshold is saved to `models/fraud_detection_model_meta.json`, so inference uses it instead of a hard-coded 0.60.

**DAG**
- `schedule_interval` → `schedule`. `provide_context` was removed. `max_active_runs` moved from `default_args` to the DAG.

**Inference code (`inference/main.py`)**
- **The model was being fed the wrong columns.** Inference passed 12 columns in a different order from the 8 the model was trained on. It now uses the exact training feature list.
- Placeholder values for `user_activity_24h` (1000) and the rolling average (1000) were far outside anything seen in training. They now match what training produces for a user's first transaction (0 and 1.0). See the limitation below.
- Timestamps are parsed by casting from a string, which handles microseconds and timezone offsets.
- SASL options are only set when SASL is used. Malformed messages are dropped instead of crashing. The output uses append mode and includes `fraud_probability`.

**Producer**
- Shutdown now actually flushes. Before, `running` was already `False`, so the flush was skipped, and `Producer.close()` doesn't exist.
- Throughput is configurable (`PRODUCER_INTERVAL`), and a full local queue is handled.

**Repo hygiene**
- Secrets moved out of the repo: `.env` is git-ignored and `.env.example` documents it.
- Old `logs/`, `__pycache__`, and the stale model file (trained with scikit-learn 1.6.1, so it won't load with the pinned versions) were removed.

## Known limitations (inherited from the tutorial's design)
- The behavioural features (`user_activity_24h`, `amount_to_avg_ratio`) are computed from history during training, but the streaming job is stateless, so they're constants at inference time. A real system would use Spark stateful streaming or a feature store.
- The fraud labels come from a simulator, and some of its patterns can't be learned from the features. For example, `merchant` is random company names, so the "merchant collusion" pattern never triggers. Expect a modest precision/recall.
