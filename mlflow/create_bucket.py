"""Create the MLflow artifact bucket in MinIO before the tracking server starts.
(Replaces the old minio/mc container, whose image is no longer published.)"""
import os
import time

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError

bucket = os.getenv("MLFLOW_BUCKET", "mlflow")
s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["MLFLOW_S3_ENDPOINT_URL"],
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
)

for attempt in range(30):
    try:
        names = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
        if bucket not in names:
            s3.create_bucket(Bucket=bucket)
            print(f"Created bucket '{bucket}'")
        else:
            print(f"Bucket '{bucket}' already exists")
        break
    except (EndpointConnectionError, ClientError) as e:
        print(f"MinIO not ready ({e.__class__.__name__}), retrying in 2s...")
        time.sleep(2)
else:
    raise SystemExit("Could not reach MinIO to create the MLflow bucket")
