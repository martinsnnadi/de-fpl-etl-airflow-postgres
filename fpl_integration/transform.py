"""
Transform layer: turn raw records into a clean, flat DataFrame.

Pure pandas, no Airflow and no I/O — which is exactly why tests/test_transform.py
can exercise it in milliseconds without spinning up a scheduler.
"""

from __future__ import annotations

from datetime import datetime as dt

import pandas as pd

from .config import NESTED_COLS_TO_DROP


def transform_object(object_name: str, records: list[dict]) -> pd.DataFrame:
    """Flatten records, drop nested columns, and add audit columns."""
    if object_name == "league":
        df = pd.json_normalize(records, sep="_")
    else:
        df = pd.DataFrame(records)

    # Drop nested columns that won't store flat
    df = df.drop(columns=[c for c in NESTED_COLS_TO_DROP if c in df.columns])

    # Audit columns (the "deng sauce")
    now = dt.utcnow()
    df["DOWNLOAD_DATE"] = now.strftime("%Y-%m-%d")
    df["RUN_TIME_STAMP"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    return df
