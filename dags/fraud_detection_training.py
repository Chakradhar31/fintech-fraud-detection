"""
Fraud Detection Model Training Pipeline

This implementation represents a production-grade ML training system for fraud detection with
the following architectural considerations:

1. Environment Agnostic Configuration
   - Uses YAML config for environment-specific parameters
   - Strict separation of secrets vs configuration
   - Multi-environment support via .env files

2. Observability
   - Structured logging with multiple sinks
   - MLflow experiment tracking
   - Artifact storage with MinIO (S3-compatible)

3. Production Readiness
   - Kafka integration for real-time data ingestion
   - Automated hyperparameter tuning
   - Model serialization/registry
   - Comprehensive metrics tracking
   - Class imbalance mitigation

4. Operational Safety
   - Environment validation checks
   - Data quality guards
   - Comprehensive error handling
   - Model performance baselining
"""

import json
import logging
import os
import tempfile

import boto3
import matplotlib
matplotlib.use('Agg')  # headless backend: Airflow workers have no display
import matplotlib.pyplot as plt
import mlflow
import numpy as np
import pandas as pd
import yaml
from dotenv import load_dotenv
from imblearn.over_sampling import SMOTE
import certifi
from confluent_kafka import Consumer, KafkaError, KafkaException, OFFSET_BEGINNING, TopicPartition
from mlflow.models import infer_signature
from sklearn.compose import ColumnTransformer
from sklearn.metrics import make_scorer, fbeta_score, precision_recall_curve, average_precision_score, precision_score, \
    recall_score, f1_score, confusion_matrix
from sklearn.model_selection import train_test_split, RandomizedSearchCV, StratifiedKFold
from sklearn.preprocessing import OrdinalEncoder
from xgboost import XGBClassifier
from imblearn.pipeline import Pipeline as ImbPipeline
import joblib

from kafka_settings import resolve_kafka_settings

# Airflow already configures logging handlers; only add our format when run standalone
logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(module)s - %(message)s",
    level=logging.INFO,
)
logger = logging.getLogger(__name__)

# Single source of truth for the model's input columns (inference uses the same list, same order)
FEATURE_COLUMNS = [
    'amount', 'is_night', 'is_weekend', 'transaction_day', 'user_activity_24h',
    'amount_to_avg_ratio', 'merchant_risk', 'merchant'
]


class FraudDetectionTraining:
    """
    End-to-end fraud detection training system implementing MLOps best practices.

    Key Architecture Components:
    - Configuration Management: Centralized YAML config with environment overrides
    - Data Ingestion: Kafka consumer with SASL/SSL authentication
    - Feature Engineering: Temporal, behavioral, and monetary feature constructs
    - Model Development: XGBoost with SMOTE for class imbalance
    - Hyperparameter Tuning: Randomized search with stratified cross-validation
    - Model Tracking: MLflow integration with metrics/artifact logging
    - Deployment Prep: Model serialization and registry

    The system is designed for horizontal scalability and cloud-native operation.
    """

    def __init__(self, config_path='/app/config.yaml'):
        # Environment hardening for containerized deployments
        os.environ['GIT_PYTHON_REFRESH'] = 'quiet'
        os.environ['GIT_PYTHON_GIT_EXECUTABLE'] = '/usr/bin/git'

        # Load environment variables before config to allow overrides
        load_dotenv(dotenv_path='/app/.env')

        # Configuration lifecycle management
        self.config = self._load_config(config_path)
        self._apply_env_overrides()

        # Security-conscious credential handling
        os.environ.update({
            'AWS_ACCESS_KEY_ID': os.getenv('AWS_ACCESS_KEY_ID', ''),
            'AWS_SECRET_ACCESS_KEY': os.getenv('AWS_SECRET_ACCESS_KEY', ''),
            'AWS_S3_ENDPOINT_URL': self.config['mlflow']['s3_endpoint_url'],
            # MLflow's S3 client reads this one; set it if compose didn't
            'MLFLOW_S3_ENDPOINT_URL': os.getenv('MLFLOW_S3_ENDPOINT_URL', self.config['mlflow']['s3_endpoint_url']),
        })

        # Pre-flight system checks
        self._validate_environment()

        # MLflow configuration for experiment tracking
        mlflow.set_tracking_uri(os.getenv('MLFLOW_TRACKING_URI', self.config['mlflow']['tracking_uri']))
        mlflow.set_experiment(self.config['mlflow']['experiment_name'])

    def _load_config(self, config_path: str) -> dict:
        """
        Load and validate hierarchical configuration with fail-fast semantics.

        Implements:
        - YAML configuration parsing
        - Early validation of critical parameters
        - Audit logging of configuration loading
        """
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            logger.info('Configuration loaded successfully')
            return config
        except Exception as e:
            logger.error('Failed to load configuration: %s', str(e))
            raise

    def _apply_env_overrides(self):
        """Kafka connection settings come from .env (secrets never live in config.yaml).
        Supports local Kafka, Azure Event Hubs (KAFKA_EVENTHUBS_CONNECTION_STRING) and Confluent Cloud."""
        self.config['kafka'] = resolve_kafka_settings(os.environ, self.config.get('kafka', {}))

    def _validate_environment(self):
        """
        System integrity verification with defense-in-depth checks:
        1. Required environment variables
        2. Object storage connectivity
        3. Credential validation

        Fails early to prevent partial initialization states.
        """
        kafka = self.config['kafka']
        if not kafka.get('bootstrap_servers'):
            raise ValueError('Kafka bootstrap servers not configured (KAFKA_BOOTSTRAP_SERVERS)')
        if kafka['security_protocol'].startswith('SASL') and not (kafka.get('username') and kafka.get('password')):
            raise ValueError('SASL Kafka requires KAFKA_USERNAME and KAFKA_PASSWORD in .env')

        self._check_minio_connection()

    def _check_minio_connection(self):
        """
        Validate object storage connectivity and bucket configuration.

        Implements:
        - S3 client initialization with error handling
        - Bucket existence check
        - Automatic bucket creation (if configured)

        Maintains separation of concerns between configuration and infrastructure setup.
        """
        try:
            s3 = boto3.client(
                's3',
                endpoint_url=self.config['mlflow']['s3_endpoint_url'],
                aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
                aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY')
            )

            buckets = s3.list_buckets()
            bucket_names = [b['Name'] for b in buckets.get('Buckets', [])]
            logger.info('Minio connection verified. Buckets: %s', bucket_names)

            mlflow_bucket = self.config['mlflow'].get('bucket', 'mlflow')

            if mlflow_bucket not in bucket_names:
                s3.create_bucket(Bucket=mlflow_bucket)
                logger.info('Created missing MLFlow bucket: %s', mlflow_bucket)
        except Exception as e:
            logger.error('Minio connection failed: %s', str(e))

    def read_from_kafka(self) -> pd.DataFrame:
        """
        Secure Kafka consumer implementation with enterprise features:

        - SASL/SSL authentication
        - Auto-offset reset for recovery scenarios
        - Data quality checks:
          - Schema validation
          - Fraud label existence
          - Fraud rate monitoring

        Implements graceful shutdown on timeout/error conditions.
        """
        try:
            topic = self.config['kafka']['topic']
            logger.info('Connecting to kafka topic %s', topic)

            kafka_cfg = self.config['kafka']
            conf = {
                'bootstrap.servers': kafka_cfg['bootstrap_servers'],
                'security.protocol': kafka_cfg['security_protocol'],
                'group.id': kafka_cfg.get('group_id', 'fraud-detection-training'),
                'enable.auto.commit': False,      # partitions are assigned explicitly from offset 0
                'auto.offset.reset': 'earliest',
                'request.timeout.ms': 60000,      # Event Hubs requires > 20s
                'session.timeout.ms': 30000,
            }
            if kafka_cfg['security_protocol'].startswith('SASL'):
                conf.update({
                    'sasl.mechanism': kafka_cfg.get('sasl_mechanism', 'PLAIN'),
                    'sasl.username': kafka_cfg['username'],
                    'sasl.password': kafka_cfg['password'],
                    'ssl.ca.location': certifi.where(),
                })
            consumer = Consumer(conf)

            # Snapshot the end offset of every partition NOW and read up to it. The original
            # "stop after N seconds of silence" never stopped while the producer kept running.
            metadata = consumer.list_topics(topic, timeout=30)
            if topic not in metadata.topics or metadata.topics[topic].error is not None:
                raise ValueError(f'Topic/event hub "{topic}" not found at {kafka_cfg["bootstrap_servers"]}')
            end_offsets, assignments = {}, []
            for p in metadata.topics[topic].partitions:
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30)
                if high > low:
                    end_offsets[p] = high
                    assignments.append(TopicPartition(topic, p, OFFSET_BEGINNING))
            logger.info('Partitions with data: %s', {p: end_offsets[p] for p in sorted(end_offsets)})
            consumer.assign(assignments)

            max_messages = int(kafka_cfg.get('max_messages', 500000))
            idle_limit_s = kafka_cfg.get('timeout', 10000) / 1000
            messages, remaining, idle_s = [], set(end_offsets), 0.0
            while remaining and len(messages) < max_messages:
                msg = consumer.poll(1.0)
                if msg is None:
                    idle_s += 1.0
                    if idle_s >= idle_limit_s * 6:  # safety net if a partition never catches up
                        logger.warning('No data for %.0fs, stopping read early', idle_s)
                        break
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        remaining.discard(msg.partition())
                        continue
                    raise KafkaException(msg.error())
                idle_s = 0.0
                try:
                    messages.append(json.loads(msg.value().decode('utf-8')))
                except (ValueError, AttributeError):
                    logger.warning('Skipping malformed message at offset %s', msg.offset())
                if msg.offset() >= end_offsets[msg.partition()] - 1:
                    remaining.discard(msg.partition())
            consumer.close()
            logger.info('Read %d messages from %s', len(messages), topic)

            df = pd.DataFrame(messages)
            if df.empty:
                raise ValueError('No messages received from Kafka.')

            # Temporal data standardization
            # ISO8601 handles mixed precision (isoformat() drops microseconds when they are 0),
            # which crashed pandas 2.x format inference before
            df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True, format='ISO8601')
            df['amount'] = df['amount'].astype(float)

            if 'is_fraud' not in df.columns:
                raise ValueError('Fraud label (is_fraud) missing from Kafka data')

            # Data quality monitoring point
            fraud_rate = df['is_fraud'].mean() * 100
            logger.info('Kafka data read successfully with fraud rate: %.2f%%', fraud_rate)

            return df
        except Exception as e:
            logger.error('Failed to read data from Kafka: %s', str(e), exc_info=True)
            raise

    def create_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Feature engineering pipeline implementing domain-driven fraud detection concepts:

        1. Temporal Features:
           - Transaction hour
           - Night/weekend indicators

        2. Behavioral Features:
           - 24h user activity window

        3. Monetary Features:
           - Amount to historical average ratio

        4. Merchant Risk:
           - Predefined high-risk merchant list

        Maintains immutability via DataFrame.copy() and validates feature set integrity.
        """
        df = df.sort_values(['user_id', 'timestamp']).copy()

        # ---- Temporal Feature Engineering ----
        # Captures time-based fraud patterns (e.g., nighttime transactions)
        df['transaction_hour'] = df['timestamp'].dt.hour
        df['is_night'] = ((df['transaction_hour'] >= 22) | (df['transaction_hour'] < 5)).astype(int)
        df['is_weekend'] = (df['timestamp'].dt.dayofweek >= 5).astype(int)
        df['transaction_day'] = df['timestamp'].dt.day

        # -- Behavioral Feature Engineering --
        # Rolling window captures recent user activity patterns
        df['user_activity_24h'] = df.groupby('user_id', group_keys=False)[['timestamp', 'amount']].apply(
            lambda g: g.rolling('24h', on='timestamp', closed='left')['amount'].count().fillna(0)
        )

        # -- Monetary Feature Engineering --
        # Relative amount detection compared to user's historical pattern
        df['amount_to_avg_ratio'] = df.groupby('user_id', group_keys=False)['amount'].transform(
            lambda a: (a / a.rolling(7, min_periods=1).mean()).fillna(1.0)
        )

        # -- Merchant Risk Profiling --
        # External risk intelligence integration point
        high_risk_merchants = self.config.get('high_risk_merchants', ['QuickCash', 'GlobalDigital', 'FastMoneyX'])
        df['merchant_risk'] = df['merchant'].isin(high_risk_merchants).astype(int)

        feature_cols = FEATURE_COLUMNS

        # Schema validation guard
        if 'is_fraud' not in df.columns:
            raise ValueError('Missing target column "is_fraud"')

        return df[feature_cols + ['is_fraud']]

    def train_model(self):
        """
        End-to-end training pipeline implementing ML best practices:

        1. Data Quality Checks
        2. Stratified Data Splitting
        3. Class Imbalance Mitigation (SMOTE)
        4. Hyperparameter Optimization
        5. Threshold Tuning
        6. Model Evaluation
        7. Artifact Logging
        8. Model Registry

        Implements MLflow experiment tracking for full reproducibility.
        """
        try:
            logger.info('Starting model training process')

            # Data ingestion and feature engineering
            df = self.read_from_kafka()
            data = self.create_features(df)

            # Train/Test split with stratification
            X = data.drop(columns=['is_fraud'])
            y = data['is_fraud']

            # Class imbalance safeguards
            if y.sum() == 0:
                raise ValueError('No positive samples in training data')
            if y.sum() < 10:
                logger.warning('Low positive samples: %d. Consider additional data augmentation', y.sum())

            X_train, X_test, y_train, y_test = train_test_split(
                X, y,
                test_size=self.config['model'].get('test_size', 0.2),
                stratify=y,
                random_state=self.config['model'].get('seed', 42)
            )

            # MLflow experiment tracking context
            with mlflow.start_run():
                # Dataset metadata logging
                mlflow.log_metrics({
                    'train_samples': X_train.shape[0],
                    'positive_samples': int(y_train.sum()),
                    'class_ratio': float(y_train.mean()),
                    'test_samples': X_test.shape[0]
                })

                # Categorical feature preprocessing
                preprocessor = ColumnTransformer([
                    ('merchant_encoder', OrdinalEncoder(
                        handle_unknown='use_encoded_value', unknown_value=-1, dtype=np.float32
                    ), ['merchant'])
                ], remainder='passthrough')

                # XGBoost configuration with efficiency optimizations
                xgb = XGBClassifier(
                    eval_metric='aucpr',  # Optimizes for precision-recall area
                    random_state=self.config['model'].get('seed', 42),
                    reg_lambda=1.0,
                    n_estimators=self.config['model']['params']['n_estimators'],
                    n_jobs=-1,
                    tree_method=self.config['model']['params'].get('tree_method', 'hist')
                )

                # Imbalanced learning pipeline
                pipeline = ImbPipeline([
                    ('preprocessor', preprocessor),
                    ('smote', SMOTE(random_state=self.config['model'].get('seed', 42))),
                    ('classifier', xgb)
                ], memory=os.path.join(tempfile.gettempdir(), 'fraud_pipeline_cache'))

                # Hyperparameter search space design
                param_dist = {
                    'classifier__max_depth': [3, 5, 7],  # Depth control for regularization
                    'classifier__learning_rate': [0.01, 0.05, 0.1],  # Conservative range
                    'classifier__subsample': [0.6, 0.8, 1.0],  # Stochastic gradient boosting
                    'classifier__colsample_bytree': [0.6, 0.8, 1.0],  # Feature randomization
                    'classifier__gamma': [0, 0.1, 0.3],  # Complexity control
                    'classifier__reg_alpha': [0, 0.1, 0.5]  # L1 regularization
                }

                # Optimizing for F-beta score (beta=2 emphasizes recall)
                searcher = RandomizedSearchCV(
                    pipeline,
                    param_dist,
                    n_iter=self.config['model'].get('n_iter', 20),
                    scoring=make_scorer(fbeta_score, beta=2, zero_division=0),
                    cv=StratifiedKFold(n_splits=3, shuffle=True),
                    n_jobs=-1,
                    refit=True,
                    error_score='raise',
                    random_state=self.config['model'].get('seed', 42)
                )

                logger.info('Starting hyperparameter tuning...')
                searcher.fit(X_train, y_train)
                best_model = searcher.best_estimator_
                best_params = searcher.best_params_
                logger.info('Best hyperparameters: %s', best_params)

                # Threshold optimization using training data
                train_proba = best_model.predict_proba(X_train)[:, 1]
                precision_arr, recall_arr, thresholds_arr = precision_recall_curve(y_train, train_proba)
                f1_scores = [2 * (p * r) / (p + r) if (p + r) > 0 else 0 for p, r in
                             zip(precision_arr[:-1], recall_arr[:-1])]
                best_threshold = thresholds_arr[np.argmax(f1_scores)]
                logger.info('Optimal threshold determined: %.4f', best_threshold)

                # Model evaluation
                X_test_processed = best_model.named_steps['preprocessor'].transform(X_test)
                test_proba = best_model.named_steps['classifier'].predict_proba(X_test_processed)[:, 1]
                y_pred = (test_proba >= best_threshold).astype(int)

                # Comprehensive metrics suite
                metrics = {
                    'auc_pr': float(average_precision_score(y_test, test_proba)),
                    'precision': float(precision_score(y_test, y_pred, zero_division=0)),
                    'recall': float(recall_score(y_test, y_pred, zero_division=0)),
                    'f1': float(f1_score(y_test, y_pred, zero_division=0)),
                    'threshold': float(best_threshold)
                }

                mlflow.log_metrics(metrics)
                mlflow.log_params(best_params)

                # Confusion matrix visualization
                cm = confusion_matrix(y_test, y_pred)
                plt.figure(figsize=(6, 4))
                plt.imshow(cm, interpolation='nearest', cmap=plt.cm.Blues)
                plt.title('Confusion Matrix')
                plt.colorbar()
                tick_marks = np.arange(2)
                plt.xticks(tick_marks, ['Not Fraud', 'Fraud'])
                plt.yticks(tick_marks, ['Not Fraud', 'Fraud'])

                for i in range(2):
                    for j in range(2):
                        plt.text(j, i, format(cm[i, j], 'd'), ha='center', va='center', color='red')

                plt.tight_layout()
                artifact_dir = tempfile.mkdtemp()
                cm_filename = os.path.join(artifact_dir, 'confusion_matrix.png')
                plt.savefig(cm_filename)
                mlflow.log_artifact(cm_filename)
                plt.close()

                # Precision-Recall curve documentation
                plt.figure(figsize=(10, 6))
                plt.plot(recall_arr, precision_arr, marker='.', label='Precision-Recall Curve')
                plt.xlabel('Recall')
                plt.ylabel('Precision')
                plt.title('Precision-Recall Curve')
                plt.legend()
                pr_filename = os.path.join(artifact_dir, 'precision_recall_curve.png')
                plt.savefig(pr_filename)
                mlflow.log_artifact(pr_filename)
                plt.close()

                # Model packaging and registry
                signature = infer_signature(X_train, best_model.predict(X_train))
                mlflow.sklearn.log_model(
                    sk_model=best_model,
                    name='model',  # MLflow 3: `artifact_path` is deprecated in favour of `name`
                    signature=signature,
                    registered_model_name=self.config['mlflow'].get('registered_model_name', 'fraud_detection_model')
                )

                # Model serialization for deployment (+ tuned threshold so inference uses the same cut-off)
                model_path = self.config['model'].get('path', '/app/models/fraud_detection_model.pkl')
                os.makedirs(os.path.dirname(model_path), exist_ok=True)
                joblib.dump(best_model, model_path)
                with open(os.path.splitext(model_path)[0] + '_meta.json', 'w') as f:
                    json.dump({'threshold': float(best_threshold), 'features': FEATURE_COLUMNS,
                               'metrics': metrics}, f, indent=2)

                logger.info('Training successfully completed with metrics: %s', metrics)

                return best_model, metrics

        except Exception as e:
            logger.error('Training failed: %s', str(e), exc_info=True)
            raise