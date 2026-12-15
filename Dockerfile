FROM ghcr.io/astral-sh/uv:0.9.15 AS uv
FROM apache/airflow:3.1.0-python3.12

COPY --from=uv /uv /usr/local/bin/uv
USER root
RUN mkdir -p /opt/taxi /opt/airflow/taxi-data && chown airflow:0 /opt/taxi /opt/airflow/taxi-data

WORKDIR /opt/taxi
COPY --chown=airflow:0 pyproject.toml README.md dbt_project.yml profiles.yml ./
COPY --chown=airflow:0 taxi_pipeline ./taxi_pipeline
COPY --chown=airflow:0 models ./models
COPY --chown=airflow:0 quality ./quality
COPY --chown=airflow:0 dags ./dags
USER airflow
RUN uv sync --no-dev
ENV AIRFLOW__CORE__DAGS_FOLDER=/opt/taxi/dags \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    TAXI_PROJECT_DIR=/opt/taxi \
    TAXI_DATA_DIR=/opt/airflow/taxi-data
