"""
Central configuration for the FPL integration.

Keep all the 'knobs' here so the extract/transform/load modules and the DAG
stay clean. Nothing secret lives here — credentials come from Airflow
Connections (referenced below by their conn_id only).
"""

# --- Source API ---
BASE_URL = "https://fantasy.premierleague.com/api/"
LEAGUE_ID = 1005920

# Objects that all come from the single bootstrap-static/ endpoint
SIMPLE_OBJECTS = ["chips", "events", "phases", "teams"]

# Nested/array columns that don't store cleanly as flat columns
NESTED_COLS_TO_DROP = ["overrides", "chip_plays", "top_element_info"]

# --- Destinations ---
SOURCE_SYSTEM = "fpl"
ENVIRONMENT = "dev"
BUCKET = "fpl-data-lake"      # MinIO bucket (the local data lake)
RAW_SCHEMA = "raw"            # Postgres schema for raw landed tables

# --- Airflow Connections (defined in airflow/.env, not here) ---
AWS_CONN_ID = "aws_default"            # -> MinIO
POSTGRES_CONN_ID = "postgres_warehouse"  # -> warehouse Postgres
