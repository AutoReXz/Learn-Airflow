"""Date windows, source API, and tabular validation for Jakarta weather."""

import logging
import math
import os
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

import pandas as pd
import requests

LOGGER = logging.getLogger(__name__)
JAKARTA = ZoneInfo("Asia/Jakarta")
LOCATION_ID = "jakarta"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
SOURCE_METRICS = {
    "temperature_2m_min": ("temp_min_c", "°C"),
    "temperature_2m_max": ("temp_max_c", "°C"),
    "precipitation_sum": ("precipitation_mm", "mm"),
}
METRICS = [column for column, _ in SOURCE_METRICS.values()]


class ValidationError(ValueError):
    """The requested dates or the source payload violate the data contract."""


@dataclass(frozen=True)
class DateWindow:
    start: date
    end: date

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1


def choose_window(anchor: datetime, config: dict) -> DateWindow:
    if anchor.tzinfo is None:
        raise ValidationError("The run anchor must include a timezone")
    latest = anchor.astimezone(JAKARTA).date() - timedelta(days=7)
    if not config:
        return DateWindow(latest - timedelta(days=3), latest)
    if config == {"backfill_days": 30} and type(config["backfill_days"]) is int:
        return DateWindow(latest - timedelta(days=29), latest)
    if set(config) != {"start_date", "end_date"}:
        raise ValidationError("Use backfill_days=30 or both start_date and end_date")
    try:
        start = date.fromisoformat(config["start_date"])
        end = date.fromisoformat(config["end_date"])
    except (TypeError, ValueError) as exc:
        raise ValidationError("Use dates in YYYY-MM-DD format") from exc
    if start.isoformat() != config["start_date"] or end.isoformat() != config["end_date"]:
        raise ValidationError("Use dates in YYYY-MM-DD format")
    window = DateWindow(start, end)
    if not 1 <= window.days <= 30 or window.end > latest:
        raise ValidationError(f"Request 1 to 30 days ending no later than {latest}")
    return window


def fetch_weather(window: DateWindow) -> bytes:
    response = requests.get(
        ARCHIVE_URL,
        params={
            "latitude": -6.20,
            "longitude": 106.85,
            "start_date": window.start.isoformat(),
            "end_date": window.end.isoformat(),
            "daily": ",".join(SOURCE_METRICS),
            "timezone": JAKARTA.key,
            "models": "era5",
        },
        timeout=(5, 30),
    )
    response.raise_for_status()
    return response.content


def write_atomic(path: Path, content: bytes) -> None:
    """Keep incomplete files invisible when Airflow retries a task."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temporary = Path(handle.name)
        try:
            handle.write(content)
            handle.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def data_directory() -> Path:
    return Path(os.environ["WEATHER_DATA_DIR"])


def transform_weather(payload: dict, window: DateWindow) -> pd.DataFrame:
    if not isinstance(payload, dict) or payload.get("timezone") != JAKARTA.key:
        raise ValidationError("Expected an Open-Meteo response in Asia/Jakarta")
    daily = payload.get("daily")
    units = payload.get("daily_units")
    if not isinstance(daily, dict) or not isinstance(units, dict):
        raise ValidationError("Missing daily data or units")
    expected_dates = pd.date_range(window.start, window.end).strftime("%Y-%m-%d").tolist()
    if daily.get("time") != expected_dates or units.get("time") != "iso8601":
        raise ValidationError("Expected exactly one row per requested date, in order")

    frame = pd.DataFrame({"location_id": LOCATION_ID, "weather_date": pd.to_datetime(expected_dates).date})
    for source_field, (column, unit) in SOURCE_METRICS.items():
        values = daily.get(source_field)
        if units.get(source_field) != unit or not isinstance(values, list) or len(values) != window.days:
            raise ValidationError(f"Invalid length or unit for {source_field}")
        if any(value is not None and (type(value) not in (int, float) or not math.isfinite(value)) for value in values):
            raise ValidationError(f"Invalid numeric value for {source_field}")
        frame[column] = pd.array(values, dtype="Float64")

    if (frame["temp_min_c"] > frame["temp_max_c"]).any():
        raise ValidationError("Minimum temperature exceeds maximum")
    if frame["precipitation_mm"].lt(0).any():
        raise ValidationError("Precipitation cannot be negative")
    if frame[METRICS].isna().all(axis=1).any():
        raise ValidationError("At least one date has no weather values")
    null_count = int(frame[METRICS].isna().sum().sum())
    if null_count:
        LOGGER.warning("Preserving %d missing weather values as NULL", null_count)
    return frame
