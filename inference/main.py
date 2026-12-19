"""
Real-time Fraud Detection Inference Pipeline

This script consumes transaction data from Kafka, processes it using Spark Streaming,
applies a pre-trained machine learning model to detect fraudulent transactions,
and writes predictions back to Kafka.
"""

# Standard library imports
import json
import logging
import os

# Third-party imports
import joblib  # For loading serialized ML models
import yaml  # For parsing YAML configuration files
from dotenv import load_dotenv  # For loading environment variables from .env file
from kafka_settings import resolve_kafka_settings

# PySpark imports
from pyspark.sql import SparkSession
from pyspark.sql.functions import (from_json, col, hour, dayofmonth,
                                   dayofweek, when, lit)
from pyspark.sql.pandas.functions import pandas_udf  # For Pandas vectorized UDFs
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType)

# Configure logging to track pipeline operations and errors
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

# Must match FEATURE_COLUMNS in dags/fraud_detection_training.py (same names, same order)
DEFAULT_FEATURE_COLUMNS = [
    "amount", "is_night", "is_weekend", "transaction_day", "user_activity_24h",
    "amount_to_avg_ratio", "merchant_risk", "merchant",
]
DEFAULT_THRESHOLD = 0.60
ARROW_JAVA_OPTS = ("-Dio.netty.tryReflectionSetAccessible=true "
                   "--add-opens=java.base/java.nio=ALL-UNNAMED "
                   "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")

# Incoming transaction JSON. timestamp is read as a string and cast afterwards, because
# from_json's default timestamp pattern can't parse microseconds + offset reliably.
TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("merchant", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("location", StringType(), True),
])


class FraudDetectionInference:
    """
    Fraud detection inference pipeline: config loading, Spark session management,
    Kafka stream processing, feature engineering, model inference and publishing results.
    """

    def __init__(self, config_path="/app/config.yaml"):
        load_dotenv(dotenv_path=os.getenv("ENV_FILE", "/app/.env"))

        self.config = self._load_config(config_path)
        self.kafka = self._kafka_settings()
        self.spark = self._init_spark_session()

        model_path = self.config["model"]["path"]
        self.model = self._load_model(model_path)
        self.feature_columns, self.threshold = self._load_model_meta(model_path)
        self.broadcast_model = self.spark.sparkContext.broadcast(self.model)

    # ------------------------------------------------------------------ setup
    @staticmethod
    def _load_config(config_path):
        try:
            with open(config_path, "r") as f:
                return yaml.safe_load(f)
        except Exception as e:
            logger.error("Error loading config: %s", e)
            raise

    def _kafka_settings(self):
        """Kafka settings: .env overrides config.yaml. Supports local Kafka, Azure Event Hubs
        (KAFKA_EVENTHUBS_CONNECTION_STRING) and Confluent Cloud."""
        return resolve_kafka_settings(os.environ, self.config.get("kafka", {}))

    def _kafka_options(self):
        """Connection options shared by the Kafka source and sink."""
        opts = {
            "kafka.bootstrap.servers": self.kafka["bootstrap_servers"],
            "kafka.security.protocol": self.kafka["security_protocol"],
        }
        if self.kafka["security_protocol"].startswith("SASL"):
            opts["kafka.sasl.mechanism"] = self.kafka["sasl_mechanism"]
            opts["kafka.sasl.jaas.config"] = (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'username="{self.kafka["username"]}" password="{self.kafka["password"]}";'
            )
        if self.kafka.get("event_hubs"):
            # Timeouts recommended by Microsoft for Spark on Event Hubs' Kafka endpoint
            opts["kafka.request.timeout.ms"] = "60000"
            opts["kafka.session.timeout.ms"] = "30000"
        return opts

    def _init_spark_session(self):
        """Kafka connector JARs are baked into the image, so no runtime Maven download is needed."""
        try:
            spark_cfg = self.config.get("spark", {})
            builder = (SparkSession.builder
                       .appName(spark_cfg.get("app_name", "FraudDetectionInference"))
                       .config("spark.sql.shuffle.partitions", spark_cfg.get("shuffle_partition", 2))
                       # Arrow (used by pandas_udf) needs this on Java 17+
                       .config("spark.driver.extraJavaOptions", ARROW_JAVA_OPTS)
                       .config("spark.executor.extraJavaOptions", ARROW_JAVA_OPTS))
            if spark_cfg.get("packages"):
                builder = builder.config("spark.jars.packages", spark_cfg["packages"])
            spark = builder.getOrCreate()
            spark.sparkContext.setLogLevel("WARN")
            logger.info("Spark Session initialized (Spark %s).", spark.version)
            return spark
        except Exception as e:
            logger.error("Error initializing Spark Session: %s", e)
            raise

    @staticmethod
    def _load_model(model_path):
        if not os.path.exists(model_path):
            raise FileNotFoundError(
                f"No model at {model_path}. Run the 'fraud_detection_training' DAG in Airflow first."
            )
        model = joblib.load(model_path)
        logger.info("Model loaded from %s", model_path)
        return model

    @staticmethod
    def _load_model_meta(model_path):
        """Read the threshold tuned during training (falls back to 0.60 for older models)."""
        meta_path = os.path.splitext(model_path)[0] + "_meta.json"
        try:
            with open(meta_path) as f:
                meta = json.load(f)
            logger.info("Using tuned threshold %.4f from %s", meta["threshold"], meta_path)
            return meta.get("features", DEFAULT_FEATURE_COLUMNS), float(meta["threshold"])
        except FileNotFoundError:
            logger.warning("%s not found, using default threshold %.2f", meta_path, DEFAULT_THRESHOLD)
            return DEFAULT_FEATURE_COLUMNS, DEFAULT_THRESHOLD

    # --------------------------------------------------------------- pipeline
    def read_from_kafka(self):
        """Read streaming data from Kafka topic and parse JSON payload."""
        logger.info("Reading data from Kafka topic %s at %s",
                    self.kafka["topic"], self.kafka["bootstrap_servers"])
        reader = (self.spark.readStream.format("kafka")
                  .option("subscribe", self.kafka["topic"])
                  .option("startingOffsets", "latest")
                  .option("failOnDataLoss", "false"))
        for key, value in self._kafka_options().items():
            reader = reader.option(key, value)
        return self.parse_transactions(reader.load())

    @staticmethod
    def parse_transactions(raw_df):
        """Kafka value bytes -> typed transaction columns."""
        return (raw_df.selectExpr("CAST(value AS STRING) AS value")
                .select(from_json(col("value"), TRANSACTION_SCHEMA).alias("data"))
                .select("data.*")
                .withColumn("timestamp", col("timestamp").cast("timestamp"))
                .filter(col("transaction_id").isNotNull()))

    def add_features(self, df):
        """Add the same engineered features the model was trained on."""
        df = df.withColumn("transaction_hour", hour(col("timestamp")))
        df = df.withColumn("is_night",
                           when((col("transaction_hour") >= 22) | (col("transaction_hour") < 5), 1).otherwise(0))
        # Spark dayofweek: 1=Sunday, 7=Saturday
        df = df.withColumn("is_weekend",
                           when(dayofweek(col("timestamp")).isin(1, 7), 1).otherwise(0))
        df = df.withColumn("transaction_day", dayofmonth(col("timestamp")))

        # Behavioural features need per-user history, which a stateless stream doesn't have.
        # These defaults are the values training produces for a user's first transaction
        # (no prior activity in 24h, amount equal to its own rolling average), so they stay
        # inside the training distribution. A production system would compute them with
        # stateful streaming or a feature store.
        df = df.withColumn("user_activity_24h", lit(0.0))
        df = df.withColumn("amount_to_avg_ratio", lit(1.0))

        high_risk_merchants = self.config.get("high_risk_merchants",
                                              ["QuickCash", "GlobalDigital", "FastMoneyX"])
        df = df.withColumn("merchant_risk", col("merchant").isin(high_risk_merchants).cast("int"))
        return df

    def build_predictions(self, feature_df):
        """Attach model predictions (column `prediction`) and fraud probability."""
        import pandas as pd

        broadcast_model = self.broadcast_model
        feature_columns = list(self.feature_columns)
        threshold = self.threshold

        @pandas_udf("double")
        def fraud_proba_udf(*cols: pd.Series) -> pd.Series:
            input_df = pd.concat(cols, axis=1)
            input_df.columns = feature_columns
            proba = broadcast_model.value.predict_proba(input_df)[:, 1]
            return pd.Series(proba)

        return (feature_df
                .withColumn("fraud_probability", fraud_proba_udf(*[col(c) for c in feature_columns]))
                .withColumn("prediction", (col("fraud_probability") >= lit(threshold)).cast("int")))

    def run_inference(self):
        """Main pipeline execution flow: process stream and run predictions."""
        df = self.read_from_kafka()
        prediction_df = self.build_predictions(self.add_features(df))

        # Only publish suspected fraud
        fraud_predictions = prediction_df.filter(col("prediction") == 1)

        checkpoint = self.config.get("spark", {}).get("checkpoint_location", "/app/checkpoints")
        writer = (fraud_predictions
                  .selectExpr("CAST(transaction_id AS STRING) AS key", "to_json(struct(*)) AS value")
                  .writeStream.format("kafka")
                  .option("topic", self.kafka["output_topic"])
                  .option("checkpointLocation", checkpoint)
                  .outputMode("append"))
        for key, value in self._kafka_options().items():
            writer = writer.option(key, value)
        if self.kafka.get("event_hubs"):
            # kafka-clients 3.x turns idempotent producing on by default; Event Hubs' Kafka
            # endpoint doesn't need it and Microsoft/Databricks advise disabling it for Spark sinks
            writer = writer.option("kafka.enable.idempotence", "false")

        logger.info("Streaming fraud predictions to topic %s", self.kafka["output_topic"])
        writer.start().awaitTermination()


if __name__ == "__main__":
    inference = FraudDetectionInference(os.getenv("CONFIG_PATH", "/app/config.yaml"))
    inference.run_inference()
