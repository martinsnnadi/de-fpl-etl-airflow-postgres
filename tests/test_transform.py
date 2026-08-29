"""
Unit tests for the transform layer.

Note there is NO Airflow here — because the logic lives in plain functions,
we can test it instantly:  `pytest projects/fpl-integration/tests`
"""

from fpl_integration.transform import transform_object


def test_adds_audit_columns():
    df = transform_object("teams", [{"id": 1, "name": "Arsenal"}])
    assert "DOWNLOAD_DATE" in df.columns
    assert "RUN_TIME_STAMP" in df.columns
    assert df.shape[0] == 1


def test_drops_nested_columns():
    records = [{"id": 1, "name": "Chip", "overrides": {"a": 1}}]
    df = transform_object("chips", records)
    assert "overrides" not in df.columns
    assert "name" in df.columns
