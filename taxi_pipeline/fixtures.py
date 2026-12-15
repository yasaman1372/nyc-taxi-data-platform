"""Generate two deterministic synthetic source months for offline demos and CI."""

import json
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl

from .ingestion import parse_month, sha256, write_json

DEMO_MONTHS = ("2024-12", "2025-01")


def write_fixture(data_dir: Path, month: str) -> None:
    month = parse_month(month)
    raw = data_dir / "raw" / month
    raw.mkdir(parents=True, exist_ok=True)
    if (raw / "manifest.json").exists():
        previous = json.loads((raw / "manifest.json").read_text())
        if previous["trips"]["source"] != "synthetic fixture":
            raise ValueError("Choose a separate data directory for synthetic inputs")
    start = datetime.fromisoformat(f"{month}-01T08:00:00")
    second = start + timedelta(days=1, hours=2)
    trips = {
        "tpep_pickup_datetime": [start, second, second],
        "tpep_dropoff_datetime": [
            start + timedelta(minutes=15), second + timedelta(minutes=25), second
        ],
        "PULocationID": [1, 2, 1],
        "DOLocationID": [2, 1, 2],
        "trip_distance": [2.5, 6.0, 0.0],
        "fare_amount": [12.0, 22.0, 0.0],
        "total_amount": [16.0, 28.0, 0.0],
    }
    if month >= "2025-01":
        trips["cbd_congestion_fee"] = [0.75, 0.0, None]
    pl.DataFrame(trips).write_parquet(raw / "trips.parquet")
    (raw / "zones.csv").write_text(
        "LocationID,Borough,Zone,service_zone\n"
        "1,Manhattan,Example Central,Yellow Zone\n"
        "2,Queens,Example East,Boro Zone\n"
    )
    write_json(raw / "manifest.json", {
        "month": month,
        "trips": {"source": "synthetic fixture", "sha256": sha256(raw / "trips.parquet")},
        "zones": {"source": "synthetic fixture", "sha256": sha256(raw / "zones.csv")},
    })
