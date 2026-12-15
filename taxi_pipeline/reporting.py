"""Build and validate dbt models, then export a CSV and a portable Plotly dashboard."""

import csv
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import plotly.graph_objects as go
from plotly.subplots import make_subplots

MART_QUERY = """
    select * from main.mart_daily_zone
    order by trip_date, pickup_hour, borough, zone_name, pickup_zone_id
"""


def build_models(data_dir: Path, project_dir: Path) -> None:
    dbt = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    env = dict(os.environ, TAXI_DUCKDB_PATH=str(data_dir / "taxi.duckdb"),
               DBT_SEND_ANONYMOUS_USAGE_STATS="false",
               DBT_TARGET_PATH=str(data_dir / "dbt-target"),
               DBT_LOG_PATH=str(data_dir / "dbt-logs"))
    subprocess.run(
        [str(dbt), "build", "--project-dir", str(project_dir),
         "--profiles-dir", str(project_dir)],
        env=env,
        check=True,
    )


def dashboard(conn: duckdb.DuckDBPyConnection, path: Path) -> None:
    trip_count, avg_fare, avg_duration = conn.execute("""
        select count(*), avg(fare_amount), avg(duration_minutes) from main.fact_trip
    """).fetchone()
    daily = conn.execute("""
        select trip_date, sum(trip_count) from main.mart_daily_zone
        group by trip_date order by trip_date
    """).fetchall()
    zones = conn.execute("""
        select zone_name, borough, sum(trip_count) as trips from main.mart_daily_zone
        group by zone_name, borough order by trips desc, zone_name, borough limit 10
    """).fetchall()[::-1]
    hours = conn.execute("""
        select pickup_hour, borough, sum(trip_count) from main.mart_daily_zone
        group by pickup_hour, borough order by borough, pickup_hour
    """).fetchall()

    fig = make_subplots(
        rows=3, cols=2, specs=[[{"colspan": 2}, None], [{}, {}], [{"colspan": 2}, None]],
        subplot_titles=("Daily trips", "Top pickup zones", "Pickups by hour and borough",
                        "Average fare by day"),
        vertical_spacing=0.1,
    )
    fig.add_trace(go.Scatter(x=[r[0] for r in daily], y=[r[1] for r in daily],
                             mode="lines+markers", showlegend=False), row=1, col=1)
    fig.add_trace(go.Bar(x=[r[2] for r in zones], y=[f"{r[0]} ({r[1]})" for r in zones],
                         orientation="h", showlegend=False), row=2, col=1)
    for borough in sorted({r[1] for r in hours}):
        rows = [r for r in hours if r[1] == borough]
        fig.add_trace(go.Bar(x=[r[0] for r in rows], y=[r[2] for r in rows],
                             name=borough), row=2, col=2)
    fares = conn.execute("""
        select trip_date, sum(fare_sum) / sum(trip_count)
        from main.mart_daily_zone group by trip_date order by trip_date
    """).fetchall()
    fig.add_trace(go.Scatter(x=[r[0] for r in fares], y=[r[1] for r in fares],
                             mode="lines+markers", showlegend=False), row=3, col=1)
    fig.update_xaxes(title_text="Local pickup hour", row=2, col=2)
    fig.update_yaxes(title_text="USD", row=3, col=1)
    fig.update_layout(
        template="plotly_white", height=1000, barmode="stack",
        title={"text": f"NYC yellow taxi analytics<br><sup>{trip_count:,} accepted trips"
                       f" · ${avg_fare:,.2f} mean fare · {avg_duration:,.1f} min mean duration</sup>"},
        margin={"l": 190, "r": 30, "t": 120, "b": 50},
    )
    fig.write_html(path, include_plotlyjs=True, full_html=True)


def report(data_dir: Path, project_dir: Path) -> None:
    build_models(data_dir, project_dir)
    output = data_dir / "output"
    output.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=output) as temp:
        temp_dir = Path(temp)
        with duckdb.connect(str(data_dir / "taxi.duckdb"), read_only=True) as conn:
            mart = conn.execute(MART_QUERY)
            with (temp_dir / "daily_zone.csv").open("w", newline="") as stream:
                writer = csv.writer(stream)
                writer.writerow(column[0] for column in mart.description)
                while rows := mart.fetchmany(2048):
                    writer.writerows(rows)
            dashboard(conn, temp_dir / "dashboard.html")
        for path in temp_dir.iterdir():
            path.replace(output / path.name)
