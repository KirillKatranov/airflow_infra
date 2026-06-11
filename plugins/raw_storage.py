"""
Generic raw-layer storage helpers for S3/MinIO.

Marketplace-agnostic: a boto3 S3 client factory, bucket bootstrap, Hive-style
partition prefixes, and writers for gzip-compressed JSON, plain JSON and the
`_SUCCESS` marker — shared by all "raw layer" ETL DAGs (see CLAUDE.md
"Marketplace ETL pattern").

Resulting key layout (build_prefix):

  marketplace=<>/entity=<>/api_version=<>/schema_version=<>
    /[<extra_parts...>/]seller_id=<>/date=<>/run_id=<safe_run_id>
      /part-000001.json.gz
      /_metadata.json
      /_SUCCESS
"""

from __future__ import annotations

import gzip
import json
import os
from io import BytesIO

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
S3_BUCKET = os.getenv("S3_BUCKET", "raw")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT_URL,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket(client) -> None:
    try:
        client.head_bucket(Bucket=S3_BUCKET)
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code in ("404", "NoSuchBucket"):
            client.create_bucket(Bucket=S3_BUCKET)
        else:
            raise


def build_prefix(
    *,
    marketplace: str,
    entity: str,
    api_version: str,
    schema_version: str,
    seller_id: str,
    date_str: str,
    run_id: str,
    extra_parts: dict[str, str] | None = None,
) -> str:
    """
    Hive-style raw-layer prefix:

      marketplace=<>/entity=<>/api_version=<>/schema_version=<>
        /[<extra_parts...>/]seller_id=<>/date=<>/run_id=<safe_run_id>

    extra_parts — доп. сегменты партиционирования между schema_version и
    seller_id (например {"params": "all"} для разных наборов параметров).
    """
    safe_run_id = run_id.replace(":", "-").replace("+", "Z")
    parts = [
        f"marketplace={marketplace}",
        f"entity={entity}",
        f"api_version={api_version}",
        f"schema_version={schema_version}",
    ]
    if extra_parts:
        parts.extend(f"{key}={value}" for key, value in extra_parts.items())
    parts.extend(
        [
            f"seller_id={seller_id}",
            f"date={date_str}",
            f"run_id={safe_run_id}",
        ]
    )
    return "/".join(parts)


def put_gzip_json(client, key: str, data: list) -> None:
    buf = BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        gz.write(json.dumps(data, ensure_ascii=False).encode())
    buf.seek(0)
    client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=buf,
        ContentEncoding="gzip",
        ContentType="application/json",
    )


def put_json(client, key: str, data: dict) -> None:
    client.put_object(
        Bucket=S3_BUCKET,
        Key=key,
        Body=json.dumps(data, ensure_ascii=False, indent=2).encode(),
        ContentType="application/json",
    )


def put_success(client, key: str) -> None:
    client.put_object(Bucket=S3_BUCKET, Key=key, Body=b"", ContentType="text/plain")
