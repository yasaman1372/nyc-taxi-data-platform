"""Download immutable source snapshots and track their checksums."""

import hashlib
import json
import logging
import shutil
import tempfile
from datetime import date
from pathlib import Path
from urllib.request import urlopen

LOG = logging.getLogger(__name__)
TRIP_BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def parse_month(value: str) -> str:
    """Validate the canonical month used in URLs and warehouse partitions."""
    try:
        parsed = date.fromisoformat(f"{value}-01")
    except ValueError as exc:
        raise ValueError(f"Expected a month in YYYY-MM format, got {value!r}") from exc
    if parsed.strftime("%Y-%m") != value:
        raise ValueError(f"Expected a month in YYYY-MM format, got {value!r}")
    return value


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path: Path, payload: dict) -> None:
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        temp = Path(stream.name)
        try:
            json.dump(payload, stream, indent=2)
            stream.write("\n")
        except Exception:
            temp.unlink(missing_ok=True)
            raise
    try:
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def fetch_one(url: str, dest: Path, *, refresh: bool, parquet: bool) -> dict:
    if refresh or not dest.exists():
        with tempfile.NamedTemporaryFile(dir=dest.parent, delete=False) as stream:
            temp = Path(stream.name)
            try:
                with urlopen(url, timeout=90) as response:
                    shutil.copyfileobj(response, stream)
            except Exception:
                temp.unlink(missing_ok=True)
                raise
        try:
            with temp.open("rb") as received:
                header = received.read(4 if parquet else 512)
            valid = header == b"PAR1" if parquet else b"LocationID" in header
            if not valid:
                raise ValueError(f"Unexpected format from {url}")
            temp.replace(dest)
        finally:
            temp.unlink(missing_ok=True)
        LOG.info("Downloaded %s", dest)
    else:
        LOG.info("Using cached source %s", dest)
    return {"source": url, "file": dest.name, "sha256": sha256(dest)}


def fetch(data_dir: Path, month: str, *, refresh: bool = False) -> dict:
    month = parse_month(month)
    raw = data_dir / "raw" / month
    raw.mkdir(parents=True, exist_ok=True)
    previous_manifest = raw / "manifest.json"
    if previous_manifest.exists():
        previous = json.loads(previous_manifest.read_text())
        if previous["trips"]["source"] == "synthetic fixture":
            raise ValueError("Choose a separate data directory for public inputs")
    manifest = {
        "month": month,
        "trips": fetch_one(
            f"{TRIP_BASE}/yellow_tripdata_{month}.parquet",
            raw / "trips.parquet",
            refresh=refresh,
            parquet=True,
        ),
        "zones": fetch_one(ZONE_URL, raw / "zones.csv", refresh=refresh, parquet=False),
    }
    write_json(raw / "manifest.json", manifest)
    return manifest
