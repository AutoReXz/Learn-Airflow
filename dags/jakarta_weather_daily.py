"""Airflow 3 DAG for scheduled and historical Jakarta weather loads."""

import json
import logging
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path

import pendulum
from airflow.sdk import Connection, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable

LOGGER = logging.getLogger(__name__)


@dag(
    dag_id="jakarta_weather_daily",
    schedule=CronDataIntervalTimetable("0 7 * * *", timezone="Asia/Jakarta"),
    start_date=pendulum.datetime(2025, 1, 1, 7, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"execution_timeout": timedelta(minutes=2)},
    tags=["open-meteo", "weather", "etl"],
)
def jakarta_weather_daily():
    @task(retries=3, retry_delay=timedelta(seconds=30), retry_exponential_backoff=True)
    def extract() -> dict:
        import requests

        from weather_etl.pipeline import ValidationError, choose_window, data_directory, fetch_weather, write_atomic

        context = get_current_context()
        run = context["dag_run"]
        manual_run = run.run_type == "manual"
        anchor = run.run_after if manual_run else context["data_interval_end"]
        try:
            window = choose_window(anchor, (run.conf or {}) if manual_run else {})
            body = fetch_weather(window)
        except ValidationError as exc:
            raise AirflowFailException(str(exc)) from exc
        except requests.HTTPError as exc:
            status = exc.response.status_code
            if 400 <= status < 500 and status not in (408, 429):
                raise AirflowFailException(f"Open-Meteo returned HTTP {status}") from exc
            raise

        run_key = sha256(run.run_id.encode("utf-8")).hexdigest()[:24]
        path = data_directory() / "raw" / run_key / "open-meteo.json"
        write_atomic(path, body)
        LOGGER.info("Extracted %s through %s into %s (%d bytes)", window.start, window.end, path, len(body))
        return {"path": str(path), "start": window.start.isoformat(), "end": window.end.isoformat()}

    @task
    def transform(raw: dict) -> dict:
        from weather_etl.pipeline import DateWindow, ValidationError, data_directory, transform_weather, write_atomic

        raw_path = Path(raw["path"])
        try:
            payload = json.loads(raw_path.read_bytes())
            window = DateWindow(date.fromisoformat(raw["start"]), date.fromisoformat(raw["end"]))
            frame = transform_weather(payload, window)
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError) as exc:
            raise AirflowFailException(f"Invalid Open-Meteo data in {raw_path.name}: {exc}") from exc

        path = data_directory() / "staging" / raw_path.parent.name / "weather_daily.csv"
        write_atomic(path, frame.to_csv(index=False).encode("utf-8"))
        LOGGER.info("Validated %d rows and staged %s", len(frame), path)
        return {"path": str(path), "row_count": len(frame)}

    @task(retries=2, retry_delay=timedelta(seconds=30), do_xcom_push=False)
    def load(staged: dict) -> None:
        from weather_etl.database import read_staged, upsert_weather

        try:
            rows = read_staged(Path(staged["path"]), staged["row_count"])
        except (ValueError, KeyError) as exc:
            raise AirflowFailException(f"Invalid staged CSV: {exc}") from exc
        connection = Connection.get("weather_postgres")
        changed = upsert_weather(
            rows,
            host=connection.host,
            port=connection.port,
            dbname=connection.schema,
            user=connection.login,
            password=connection.password,
        )
        LOGGER.info("Loaded %d rows (%d inserted or updated)", len(rows), changed)

    load(transform(extract()))


jakarta_weather_daily()
