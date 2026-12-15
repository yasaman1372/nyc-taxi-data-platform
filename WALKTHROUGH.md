# Walkthrough

## 1. Follow one month through the pipeline

Start with `taxi_pipeline/cli.py`. The `run` command chains acquisition, load, and reporting. Airflow calls the same entry points individually to give each stage its own logs and retries.

Read `taxi_pipeline/ingestion.py` next. The source pair is stored by month and verified against a SHA-256 manifest before a load. Use the same raw files when reproducing a run. Revised inputs can be fetched on purpose with `--refresh`.

In `taxi_pipeline/warehouse.py`, Polars selects and casts a fixed schema. The load stores rejected rows and reasons alongside accepted rows. It replaces only the requested month and updates its audit entry in the same DuckDB transaction. If a replacement fails, the previous month's data is preserved.

## 2. Follow the SQL model

Read `models/fact_trip.sql`, then `models/dim_zone.sql` and `models/dim_date.sql`. A fact records the measurable event. Dimensions describe the event's context. The same zone dimension can describe where a trip started and where it ended.

Read `models/mart_daily_zone.sql`. It changes the grain from one trip to one pickup date, hour, and zone. It stores both fare sum and trip count so a consumer can calculate a weighted average instead of averaging averages.

Read `models/schema.yml` and `quality/`. pytest exercises behavior in Python. dbt checks data after the warehouse models are built. The reconciliation tests compare load counts with both the fact and the mart.

## 3. Try a warehouse query

After running the offline demo:

```bash
uv run python - <<'PY'
import duckdb

with duckdb.connect("data/demo/taxi.duckdb", read_only=True) as db:
    db.sql("""
        select source_month, count(*) as trips,
               count(congestion_fee) as trips_with_recorded_fee
        from fact_trip
        group by source_month
        order by source_month
    """).show()

    db.sql("""
        select source_month, rejection_reason, count(*) as rejected
        from staged_trips
        where rejection_reason is not null
        group by source_month, rejection_reason
        order by source_month
    """).show()
PY
```

December and January should have two accepted trips each after the three pipeline runs. December should have no recorded fees. Each month should have one rejection for a nonpositive duration.

## 4. Explain the tradeoffs

- **Why Airflow?** It handles scheduling, dependency order, retries, and task logs. Business logic stays in the CLI so it also works outside Airflow.
- **Why DuckDB?** It gives reviewers a local SQL warehouse they can run easily. A production deployment with many concurrent users could move the warehouse to a managed platform.
- **What happens when a month is rerun?** The loader replaces that source month in one transaction. Other months are untouched. The test replays December after January and checks that counts stay stable.
- **What happens if checks fail?** The failing task stops the run and existing report exports are preserved. DuckDB and dbt remain inspectable for troubleshooting.
- **Where would Tableau or Power BI connect?** Import `daily_zone.csv` as a first step. Use `trip_count` for pickup volume, `fare_sum / trip_count` for average fare in aggregates, and the date, hour, and zone as filters.
