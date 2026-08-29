# FPL ETL Pipeline — Airflow, S3 and Postgres

An Airflow pipeline that ingests Fantasy Premier League data from a public API, cleans it in pandas, and lands it in two destinations: a Parquet data lake and a Postgres warehouse.

Built as a study in **separation of concerns** — the DAG defines order and nothing else, and the logic lives in an importable, unit-testable package.

![Architecture](docs/architecture.png)

---

## Why ETL here

Transformation happens *before* the warehouse. That's a deliberate choice, not a default.

Postgres is a capable database but it has nowhere near the transformational power of a Snowflake or a BigQuery. When the destination has limited compute, doing the work in Python keeps the warehouse clean and puts the logic somewhere you can test it in milliseconds.

The counterpart to this project — [an ELT pipeline on Snowflake with dbt](https://github.com/YOUR-USERNAME/fpl-elt-snowflake-dbt) — takes the opposite approach against a warehouse that *can* do the heavy lifting. Same source, opposite architecture.

---

## The pipeline

| Stage | Module | Responsibility |
|---|---|---|
| Extract | `fpl_integration/extract.py` | HTTP calls only. Returns raw dicts. No cleaning, no writing. |
| Transform | `fpl_integration/transform.py` | Flatten, drop unstorable nested columns, add audit columns. Pure pandas. |
| Load | `fpl_integration/load.py` | Write Parquet to the lake, write tables to the warehouse. No business logic. |
| Orchestrate | `dags/fpl_pipeline.py` | Task definitions and dependencies. Nothing else. |

Data comes from two endpoints — `bootstrap-static/`, which returns teams, events, phases and chips in a single response, and `leagues-classic/{id}/standings/`, which returns league standings nested two levels deep inside the payload.

---

## Decisions worth explaining

**The DAG is deliberately thin.** It imports functions and wires them together. No requests, no pandas, no SQL. That means the pipeline logic can be tested without a scheduler running, and the same functions could be re-wired for dynamic task mapping without touching the business logic.

**`json_normalize` for the league object, `DataFrame` for everything else.** Standings carry league metadata as a nested dict on every row. `pd.DataFrame()` would store that as an unqueryable object column; `json_normalize(sep="_")` flattens `league.name` into a `league_name` column that SQL can actually reach.

**Nested columns are dropped, not wrestled with.** `overrides`, `chip_plays` and `top_element_info` are arrays of objects. They'd need their own tables to store properly. Rather than fail or produce garbage, the transform drops them explicitly — and defensively, with an `if c in df.columns` guard, so a future API change that removes a column doesn't crash the run.

**Audit columns on every table.** `DOWNLOAD_DATE` and `RUN_TIME_STAMP` are captured once per run so every row from a single run agrees. When someone asks "was this row loaded before or after the outage", there's an answer.

**Two destinations, two purposes.** The lake holds Parquet — compressed, typed, durable, re-loadable into any warehouse. Postgres holds query-ready tables. Losing the warehouse means a reload, not a re-extraction.

**Parquet over CSV.** CSV stores everything as text, so every read has to re-infer types. Parquet preserves them, compresses far better, and is what every serious analytical engine reads natively.

**No credentials in code, anywhere.** Both destinations are reached through Airflow Connections via Hooks. `config.py` holds connection *identifiers* — never secrets.

---

## Layout

```
fpl-etl-airflow-postgres/
├── dags/
│   └── fpl_pipeline.py        # thin DAG — task order only
├── fpl_integration/           # importable, testable package
│   ├── config.py              # endpoints, bucket, connection ids
│   ├── extract.py             # pull from the API
│   ├── transform.py           # flatten + audit columns
│   └── load.py                # write to lake + warehouse
├── sql/                       # DDL and curated transforms
├── tests/
│   └── test_transform.py      # runs without Airflow
├── docs/
└── requirements.txt
```

The folder name contains a hyphen, so it isn't importable as a package. The DAG puts the project root on `sys.path` and imports the uniquely-named inner package instead — a small piece of plumbing that keeps the layout readable.

---

## Running it

**Prerequisites:** Airflow 2.x, an S3-compatible object store (MinIO locally, or real S3), and a Postgres instance.

Two Airflow Connections are required:

| conn_id | Points to |
|---|---|
| `aws_default` | MinIO or S3 — the data lake |
| `postgres_warehouse` | The Postgres warehouse |

```bash
cp .env.example .env      # fill in your own values
pip install -r requirements.txt
```

Trigger `fpl_pipeline` from the Airflow UI. Then verify:

```sql
SELECT COUNT(*) FROM raw.teams;
SELECT DOWNLOAD_DATE, RUN_TIME_STAMP FROM raw.events LIMIT 5;
```

and check the lake bucket for `dev/fpl/{object}/output_YYYYMMDD.parquet`.

---

## Tests

```bash
pytest tests/
```

The transform layer has no I/O and no Airflow imports, which is precisely why it can be tested this fast. That property was designed in, not discovered.

---

## Known limitations

- **Full refresh only.** `if_exists="replace"` rewrites each table every run. Correct for this dataset size and volatility; wrong for anything large, where an incremental merge strategy would be needed.
- **Player data is not extracted.** The `elements` object is large and deeply nested. It belongs in its own pipeline with its own transformation strategy rather than being bolted onto this one.
- **No alerting beyond Airflow retries.** A production version would page on failure and on anomalous row counts.
- **Lake writes use `replace=True`.** Re-running the same day overwrites rather than versioning.

---

## Stack

Python · pandas · PyArrow · Apache Airflow · MinIO / Amazon S3 · PostgreSQL · Parquet · pytest · Docker Compose

---

*Data from the Fantasy Premier League public API. This project is not affiliated with or endorsed by the Premier League.*
