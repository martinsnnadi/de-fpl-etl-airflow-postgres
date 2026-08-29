"""
Extract layer: pull raw JSON from the FPL API.

These functions are deliberately Airflow-free and side-effect-light so they
can be reused by any DAG (Lesson 2 or the Lesson 3 dynamically-mapped version)
and tested in isolation.
"""

from __future__ import annotations

import requests

from .config import BASE_URL, SIMPLE_OBJECTS, LEAGUE_ID


def extract_bootstrap() -> dict:
    """Return {object_name: records} for the bootstrap-static objects."""
    boot = requests.get(f"{BASE_URL}bootstrap-static/", timeout=60).json()
    return {obj: boot.get(obj, []) for obj in SIMPLE_OBJECTS}


def extract_league(league_id: int = LEAGUE_ID) -> list[dict]:
    """Return league standings rows, with league metadata folded into each row."""
    resp = requests.get(
        f"{BASE_URL}leagues-classic/{league_id}/standings/", timeout=60
    ).json()
    results = resp.get("standings", {}).get("results", [])
    league_info = resp.get("league", {})
    last_updated = resp.get("last_updated_data")
    return [
        {**row, "last_updated_data": last_updated, "league": league_info}
        for row in results
    ]
