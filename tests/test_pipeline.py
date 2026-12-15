from pathlib import Path

import duckdb
import polars as pl
import pytest

from taxi_pipeline.fixtures import write_fixture
from taxi_pipeline.ingestion import parse_month, sha256, write_json
from taxi_pipeline.reporting import report
from taxi_pipeline.warehouse import load, normalized_trips

PROJECT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("value", ["2025-1", "2025-13", "../cache", "2025-01-01"])
def test_month_validation(value):
    with pytest.raises(ValueError):
        parse_month(value)


def test_schema_drift_and_rejection(tmp_path):
    for month in ["2024-12", "2025-01"]:
        write_fixture(tmp_path, month)
    december = normalized_trips(tmp_path / "raw/2024-12/trips.parquet", "2024-12").collect()
    january = normalized_trips(tmp_path / "raw/2025-01/trips.parquet", "2025-01").collect()
    assert december["congestion_fee"].to_list() == [None, None, None]
    assert january["congestion_fee"].to_list() == [0.75, 0.0, None]
    assert january["rejection_reason"].to_list() == [None, None, "nonpositive_duration"]


def test_replay_and_reporting(tmp_path):
    expected = {"input": 3, "accepted": 2, "rejected": 1}
    for month in ["2024-12", "2025-01", "2024-12"]:
        write_fixture(tmp_path, month)
        assert load(tmp_path, month) == {"month": month, **expected}
    report(tmp_path, PROJECT)
    with duckdb.connect(str(tmp_path / "taxi.duckdb"), read_only=True) as conn:
        assert conn.execute("select count(*) from fact_trip").fetchone() == (4,)
        assert conn.execute("select sum(trip_count) from mart_daily_zone").fetchone() == (4,)
        assert conn.execute(
            "select source_month, accepted_rows from load_audit order by source_month"
        ).fetchall() == [("2024-12", 2), ("2025-01", 2)]
    assert (tmp_path / "output/daily_zone.csv").read_text().count("\n") == 5
    assert "NYC yellow taxi analytics" in (tmp_path / "output/dashboard.html").read_text()


def test_failed_replacement_preserves_previous_month(tmp_path):
    month = "2024-12"
    write_fixture(tmp_path, month)
    load(tmp_path, month)
    raw = tmp_path / "raw" / month
    trip_file = raw / "trips.parquet"
    zones = raw / "zones.csv"
    pl.read_parquet(trip_file).with_columns(pl.lit(999).alias("PULocationID")).write_parquet(trip_file)
    write_json(raw / "manifest.json", {
        "month": month,
        "trips": {"source": "synthetic fixture", "sha256": sha256(trip_file)},
        "zones": {"source": "synthetic fixture", "sha256": sha256(zones)},
    })
    with pytest.raises(ValueError, match="no accepted trips"):
        load(tmp_path, month)
    with duckdb.connect(str(tmp_path / "taxi.duckdb"), read_only=True) as conn:
        assert conn.execute(
            "select count(*) from staged_trips where rejection_reason is null"
        ).fetchone() == (2,)
