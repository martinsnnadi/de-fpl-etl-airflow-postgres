"""
FPL pipeline DAG (Lesson 2, modular).

This file is intentionally THIN: it defines the tasks and their order, but the
real work lives in the fpl_integration package (extract / transform / load).
That separation is what makes the code testable and what lets Lesson 3 simply
re-wire these same functions with dynamic task mapping.
"""

from __future__ import annotations

import sys
from datetime import timedelta
from io import StringIO
from pathlib import Path

import pendulum
from airflow.decorators import dag, task

# The project folder name has a hyphen (not importable), so put the project
# root on sys.path, then import the uniquely-named package normally.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fpl_integration import extract as E      # noqa: E402
from fpl_integration import load as L          # noqa: E402
from fpl_integration import transform as T     # noqa: E402

default_args = {
    "owner": "martins",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


@dag(
    dag_id="fpl_pipeline",
    description="FPL API -> MinIO (lake) + Postgres (raw). Modular, thin DAG.",
    schedule=None,                 # manual for teaching; Lesson 3 -> "@daily"
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    default_args=default_args,
    tags=["fpl", "integration"],
)
def fpl_pipeline():

    @task()
    def extract() -> dict:
        data = E.extract_bootstrap()
        data["league"] = E.extract_league()
        return data

    @task()
    def transform(raw: dict) -> dict:
        # DataFrames aren't XCom-safe, so serialise to JSON at the task boundary.
        return {
            obj: T.transform_object(obj, records).to_json(orient="records")
            for obj, records in raw.items()
        }

    @task()
    def load_lake(payloads: dict) -> None:
        import pandas as pd
        for obj, payload in payloads.items():
            df = pd.read_json(StringIO(payload), orient="records")
            print("[Lake]", L.load_to_lake(obj, df))

    @task()
    def load_raw(payloads: dict) -> None:
        import pandas as pd
        for obj, payload in payloads.items():
            df = pd.read_json(StringIO(payload), orient="records")
            rows = L.load_to_raw(obj, df)
            print(f"[Raw] raw.{obj}: {rows} rows")

    raw_data = extract()
    clean = transform(raw_data)
    load_lake(clean)
    load_raw(clean)


fpl_pipeline()
