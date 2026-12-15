"""Airflow 3 orchestration for monthly TLC data."""

import os
import subprocess
from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

PROJECT = os.environ.get("TAXI_PROJECT_DIR", "/opt/taxi")
TAXI_CLI = f"{PROJECT}/.venv/bin/taxi-pipeline"
PRODUCTION_DATA = os.environ.get("TAXI_DATA_DIR", "/opt/airflow/taxi-data")


def run_cli(fixture: bool, command: str, *args: str) -> None:
    data_dir = f"{PRODUCTION_DATA}/fixture" if fixture else f"{PRODUCTION_DATA}/tlc"
    subprocess.run(
        [TAXI_CLI, "--project-dir", PROJECT, "--data-dir", data_dir, command, *args],
        cwd=PROJECT,
        check=True,
    )


@dag(
    dag_id="monthly_taxi_warehouse",
    schedule="0 8 15 * *",
    start_date=pendulum.datetime(2024, 12, 15, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    params={
        "month": Param("", type="string", pattern=r"^([0-9]{4}-(0[1-9]|1[0-2]))?$"),
        "fixture": Param(False, type="boolean"),
    },
    tags=["data-engineering", "nyc-taxi"],
)
def monthly_taxi_warehouse():
    @task
    def acquire() -> dict:
        context = get_current_context()
        params = context["params"]
        run_end = context.get("data_interval_end") or pendulum.now("UTC")
        month = params["month"] or pendulum.instance(run_end).subtract(months=3).format("YYYY-MM")
        run_cli(params["fixture"], "fixture" if params["fixture"] else "fetch", "--month", month)
        return {"month": month, "fixture": params["fixture"]}

    @task
    def load_month(run: dict) -> dict:
        run_cli(run["fixture"], "load", "--month", run["month"])
        return run

    @task
    def validate_and_publish(run: dict) -> None:
        run_cli(run["fixture"], "report")

    validate_and_publish(load_month(acquire()))


monthly_taxi_warehouse()
