"""
Load layer: write a DataFrame to the data lake (MinIO) and the warehouse (Postgres).

Uses Airflow Connections via Hooks, so no credentials appear in code. Each
function handles a SINGLE object so the Lesson 3 DAG can map them per-object.
"""

from __future__ import annotations

from io import BytesIO

import pandas as pd
import pendulum
import pyarrow as pa
import pyarrow.parquet as pq
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.postgres.hooks.postgres import PostgresHook

from .config import (
    AWS_CONN_ID,
    BUCKET,
    ENVIRONMENT,
    POSTGRES_CONN_ID,
    RAW_SCHEMA,
    SOURCE_SYSTEM,
)


def _ensure_bucket(hook: S3Hook) -> None:
    """Create the lake bucket on first run (idempotent)."""
    client = hook.get_conn()
    names = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
    if BUCKET not in names:
        client.create_bucket(Bucket=BUCKET)


def load_to_lake(object_name: str, df: pd.DataFrame) -> str:
    """Write one object to MinIO as Parquet. Returns the s3 key written."""
    hook = S3Hook(aws_conn_id=AWS_CONN_ID)
    _ensure_bucket(hook)

    buf = BytesIO()
    pq.write_table(pa.Table.from_pandas(df), buf)

    date_path = pendulum.now("UTC").format("YYYYMMDD")
    key = f"{ENVIRONMENT}/{SOURCE_SYSTEM}/{object_name}/output_{date_path}.parquet"
    hook.load_bytes(buf.getvalue(), key=key, bucket_name=BUCKET, replace=True)
    return f"s3://{BUCKET}/{key}"


def load_to_raw(object_name: str, df: pd.DataFrame) -> int:
    """Replace-load one object into the raw schema. Returns row count."""
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    hook.run(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
    engine = hook.get_sqlalchemy_engine()
    df.to_sql(object_name, engine, schema=RAW_SCHEMA, if_exists="replace", index=False)
    return len(df)
