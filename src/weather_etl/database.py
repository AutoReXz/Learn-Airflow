"""Stage validated rows and load them in a single PostgreSQL transaction."""

import csv
from datetime import date
from pathlib import Path

import psycopg

from weather_etl.pipeline import METRICS, ValidationError

UPSERT = """
INSERT INTO weather_daily (
    location_id, weather_date, temp_min_c, temp_max_c, precipitation_mm
) VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (location_id, weather_date) DO UPDATE SET
    temp_min_c = EXCLUDED.temp_min_c,
    temp_max_c = EXCLUDED.temp_max_c,
    precipitation_mm = EXCLUDED.precipitation_mm,
    ingested_at = CURRENT_TIMESTAMP
WHERE (weather_daily.temp_min_c, weather_daily.temp_max_c, weather_daily.precipitation_mm)
    IS DISTINCT FROM (EXCLUDED.temp_min_c, EXCLUDED.temp_max_c, EXCLUDED.precipitation_mm)
"""


def read_staged(path: Path, expected_count: int) -> list[tuple]:
    with path.open(newline="", encoding="utf-8") as handle:
        rows = [
            (
                row["location_id"],
                date.fromisoformat(row["weather_date"]),
                *(float(row[column]) if row[column] else None for column in METRICS),
            )
            for row in csv.DictReader(handle)
        ]
    if len(rows) != expected_count or len({row[:2] for row in rows}) != expected_count:
        raise ValidationError("Staged rows are missing or have duplicate keys")
    return rows


def upsert_weather(rows: list[tuple], **connection_params) -> int:
    with psycopg.connect(connect_timeout=10, **connection_params) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(UPSERT, rows)
            return cursor.rowcount
