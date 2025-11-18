# dags/etl.py

from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.decorators import task  # keep legacy import; works without Task SDK
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import timedelta
import pendulum
from typing import Dict, Any

# ---- Config ----
START_DATE = pendulum.datetime(2025, 11, 17, tz="UTC")  # static, tz-aware start date
DAG_ID = "nasa_apod_postgres"

# Airflow Connections you must have in the UI:
# - nasa_api (Conn Type: HTTP, Host: https://api.nasa.gov, Extra: {"api_key": "YOUR_KEY"})
# - my_postgres_connection (Conn Type: Postgres; host/port/user/pass/db set appropriately)

with DAG(
    dag_id=DAG_ID,
    start_date=START_DATE,
    schedule="@daily",                    # Airflow 3.x: use `schedule`
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    doc_md="Fetch NASA APOD daily and store it in Postgres.",
) as dag:

    # 1) Create table if not exists
    @task
    def create_table() -> None:
        hook = PostgresHook(postgres_conn_id="my_postgres_connection")
        hook.run(
            """
            CREATE TABLE IF NOT EXISTS apod_data (
                id SERIAL PRIMARY KEY,
                title VARCHAR(255),
                explanation TEXT,
                url TEXT,
                date DATE,
                media_type VARCHAR(50)
            );
            """
        )

    # 2) Extract APOD JSON (HttpOperator returns JSON via response_filter)
    extract_apod = HttpOperator(
        task_id="extract_apod",
        http_conn_id="nasa_api",  # Host must be https://api.nasa.gov
        # Put the API key directly in the query string so it’s always sent
        endpoint="planetary/apod?api_key={{ conn.nasa_api.extra_dejson.api_key }}",
        method="GET",
        response_filter=lambda r: r.json(),  # push parsed dict to XCom
        log_response=True,
    )

    # 3) Transform (pick only the fields we need)
    @task
    def transform_apod_data(response: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "title": response.get("title", ""),
            "explanation": response.get("explanation", ""),
            "url": response.get("url", ""),
            "date": response.get("date", ""),  # YYYY-MM-DD from API
            "media_type": response.get("media_type", ""),
        }

    # 4) Load to Postgres
    @task
    def load_data_to_postgres(apod: Dict[str, Any]) -> None:
        hook = PostgresHook(postgres_conn_id="my_postgres_connection")
        hook.run(
            """
            INSERT INTO apod_data (title, explanation, url, date, media_type)
            VALUES (%s, %s, %s, %s, %s);
            """,
            parameters=(
                apod["title"],
                apod["explanation"],
                apod["url"],
                apod["date"],
                apod["media_type"],
            ),
        )

    # 5) Dependencies
    create_table() >> extract_apod
    load_data_to_postgres(transform_apod_data(extract_apod.output))
