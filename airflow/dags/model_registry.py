"""Promote a weekly anomaly model only when its recorded F1 improves."""

import json
import os

import boto3
from botocore.config import Config


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        region_name="us-east-1",
    )


def read_candidate_metrics(s3, version):
    prefix = f"anomaly/evaluations/{version}/"
    keys = s3.list_objects_v2(Bucket="models", Prefix=prefix).get("Contents", [])
    for item in keys:
        if item["Key"].endswith(".json") and "/part-" in item["Key"]:
            rows = s3.get_object(Bucket="models", Key=item["Key"])["Body"].read().decode("utf-8").splitlines()
            if rows:
                return json.loads(rows[0])
    raise RuntimeError(f"No evaluation JSON found for model version {version}")


def branch_model_promotion(model_version, **_):
    s3 = client()
    candidate = read_candidate_metrics(s3, model_version)
    active = None
    try:
        active = json.loads(s3.get_object(Bucket="models", Key="anomaly/registry/active.json")["Body"].read())
    except s3.exceptions.NoSuchKey:
        pass
    candidate_score = float(candidate.get("kmeans_f1", 0.0))
    active_score = float(active.get("kmeans_f1", -1.0)) if active else -1.0
    print(f"Candidate F1={candidate_score:.4f}; active F1={active_score:.4f}")
    return "promote_candidate" if candidate_score > active_score else "keep_current_model"


def promote_model(model_version, **_):
    s3 = client()
    metrics = read_candidate_metrics(s3, model_version)
    source_prefix = f"anomaly/{model_version}/"
    target_prefix = "anomaly/active/"
    objects = s3.list_objects_v2(Bucket="models", Prefix=source_prefix).get("Contents", [])
    if not objects:
        raise RuntimeError(f"Candidate model objects are missing at s3://models/{source_prefix}")
    for item in objects:
        suffix = item["Key"][len(source_prefix):]
        s3.copy_object(
            Bucket="models",
            Key=f"{target_prefix}{suffix}",
            CopySource={"Bucket": "models", "Key": item["Key"]},
        )
    registry = {**metrics, "model_version": model_version, "model_path": "s3://models/anomaly/active/"}
    s3.put_object(
        Bucket="models",
        Key="anomaly/registry/active.json",
        Body=json.dumps(registry, indent=2).encode("utf-8"),
        ContentType="application/json",
    )
    print(f"Promoted {model_version} with KMeans F1={metrics.get('kmeans_f1', 0.0):.4f}")
