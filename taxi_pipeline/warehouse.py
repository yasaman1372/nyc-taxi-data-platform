"""Stage Parquet with Polars and replace a single DuckDB month transactionally."""

import json
import logging
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import polars as pl

from .ingestion import parse_month, sha256

LOG = logging.getLogger(__name__)
TRIP_COLUMNS = {
    "tpep_pickup_datetime": ("pickup_at", pl.Datetime("us")),
    "tpep_dropoff_datetime": ("dropoff_at", pl.Datetime("us")),
    "PULocationID": ("pickup_zone_id", pl.Int32),
    "DOLocationID": ("dropoff_zone_id", pl.Int32),
    "trip_distance": ("distance_miles", pl.Float64),
    "fare_amount": ("fare_amount", pl.Float64),
    "total_amount": ("total_amount", pl.Float64),
}
TABLE_DEFINITIONS = """
create table if not exists raw_zones (
    zone_id integer primary key, borough varchar not null, zone_name varchar not null
);
create table if not exists staged_trips (
    source_month varchar not null, source_row bigint not null,
    pickup_at timestamp, dropoff_at timestamp,
    pickup_zone_id integer, dropoff_zone_id integer,
    distance_miles double, fare_amount double, total_amount double,
    congestion_fee double, rejection_reason varchar,
    primary key (source_month, source_row)
);
create table if not exists load_audit (
    source_month varchar primary key, source_sha256 varchar not null,
    zone_sha256 varchar not null, input_rows bigint not null,
    accepted_rows bigint not null, rejected_rows bigint not null,
    loaded_at timestamp with time zone not null
);
"""


def normalized_trips(path: Path, month: str) -> pl.LazyFrame:
    month = parse_month(month)
    trips = pl.scan_parquet(path, row_index_name="source_row")
    columns = trips.collect_schema().names()
    missing = set(TRIP_COLUMNS) - set(columns)
    if missing:
        raise ValueError(f"Required source columns are missing: {sorted(missing)}")

    fee = (
        pl.col("cbd_congestion_fee").cast(pl.Float64, strict=False)
        if "cbd_congestion_fee" in columns
        else pl.lit(None, dtype=pl.Float64)
    )
    normalized = trips.select(
        pl.lit(month).alias("source_month"),
        pl.col("source_row").cast(pl.Int64),
        *(pl.col(name).cast(dtype, strict=False).alias(alias)
          for name, (alias, dtype) in TRIP_COLUMNS.items()),
        fee.alias("congestion_fee"),
    )
    return normalized.with_columns(
        pl.when(pl.col("pickup_at").is_null() | pl.col("dropoff_at").is_null())
        .then(pl.lit("missing_timestamp"))
        .when(pl.col("pickup_at").dt.strftime("%Y-%m") != month)
        .then(pl.lit("outside_source_month"))
        .when(pl.col("dropoff_at") <= pl.col("pickup_at"))
        .then(pl.lit("nonpositive_duration"))
        .when(pl.col("pickup_zone_id").is_null() | pl.col("dropoff_zone_id").is_null())
        .then(pl.lit("missing_zone"))
        .when(
            pl.col("distance_miles").is_null()
            | ~pl.col("distance_miles").is_finite()
            | (pl.col("distance_miles") < 0)
        )
        .then(pl.lit("invalid_distance"))
        .when(pl.any_horizontal(
            pl.col("fare_amount", "total_amount").is_null()
            | ~pl.col("fare_amount", "total_amount").is_finite()
        ))
        .then(pl.lit("invalid_amount"))
        .otherwise(pl.lit(None, dtype=pl.String))
        .alias("rejection_reason")
    )


def load(data_dir: Path, month: str) -> dict:
    month = parse_month(month)
    raw = data_dir / "raw" / month
    source = raw / "trips.parquet"
    zones = raw / "zones.csv"
    manifest_file = raw / "manifest.json"
    manifest = json.loads(manifest_file.read_text())
    source_hash = sha256(source)
    zone_hash = sha256(zones)
    if manifest["month"] != month or (
        source_hash, zone_hash
    ) != (manifest["trips"]["sha256"], manifest["zones"]["sha256"]):
        raise ValueError("Source files do not match the recorded manifest")

    database = data_dir / "taxi.duckdb"
    with TemporaryDirectory(dir=data_dir) as temp:
        staged = Path(temp) / "trips.parquet"
        normalized_trips(source, month).sink_parquet(staged)
        with duckdb.connect(str(database)) as conn:
            conn.execute(TABLE_DEFINITIONS)
            conn.begin()
            try:
                conn.execute("""
                    create temporary table incoming_zones as
                    select LocationID::integer as zone_id,
                           coalesce(nullif(trim(Borough), ''), 'Unknown') as borough,
                           coalesce(nullif(trim(Zone), ''), 'Unknown') as zone_name
                    from read_csv_auto(?)
                """, [str(zones)])
                if not conn.execute("select count(*) from incoming_zones").fetchone()[0]:
                    raise ValueError("Zone lookup is empty")
                conn.execute("""
                    insert into raw_zones select * from incoming_zones
                    on conflict (zone_id) do update
                    set borough = excluded.borough, zone_name = excluded.zone_name
                """)
                conn.execute("delete from staged_trips where source_month = ?", [month])
                conn.execute("""
                    insert into staged_trips
                    select t.* replace (
                        case when t.rejection_reason is not null then t.rejection_reason
                             when p.zone_id is null or d.zone_id is null then 'unknown_zone'
                        end as rejection_reason
                    )
                    from read_parquet(?) as t
                    left join incoming_zones as p on t.pickup_zone_id = p.zone_id
                    left join incoming_zones as d on t.dropoff_zone_id = d.zone_id
                """, [str(staged)])
                total, accepted, rejected = conn.execute("""
                    select count(*), count(*) filter (where rejection_reason is null),
                           count(*) filter (where rejection_reason is not null)
                    from staged_trips where source_month = ?
                """, [month]).fetchone()
                if not accepted:
                    raise ValueError(f"{month} has no accepted trips. Prior load was preserved.")
                conn.execute("""
                    insert into load_audit values (?, ?, ?, ?, ?, ?, current_timestamp)
                    on conflict (source_month) do update set
                        source_sha256 = excluded.source_sha256,
                        zone_sha256 = excluded.zone_sha256,
                        input_rows = excluded.input_rows,
                        accepted_rows = excluded.accepted_rows,
                        rejected_rows = excluded.rejected_rows,
                        loaded_at = excluded.loaded_at
                """, [month, source_hash, zone_hash, total, accepted, rejected])
                conn.commit()
            except Exception:
                conn.rollback()
                raise
    counts = {"month": month, "input": total, "accepted": accepted, "rejected": rejected}
    LOG.info("Loaded %s", counts)
    return counts
