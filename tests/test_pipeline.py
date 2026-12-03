import copy
import json
from datetime import date, datetime, timezone
from pathlib import Path

import pandas as pd
import pytest
import requests

from weather_etl.database import read_staged
from weather_etl.pipeline import (
    ARCHIVE_URL,
    DateWindow,
    ValidationError,
    choose_window,
    fetch_weather,
    transform_weather,
    write_atomic,
)

SAMPLE = Path(__file__).resolve().parents[1] / "data/samples/open-meteo-jakarta-2025-01-01_07.json"
SAMPLE_WINDOW = DateWindow(date(2025, 1, 1), date(2025, 1, 7))
RUN_ANCHOR = datetime(2025, 2, 1, 0, tzinfo=timezone.utc)


@pytest.fixture
def source_payload():
    return json.loads(SAMPLE.read_bytes())


def test_scheduled_window_uses_jakarta_date():
    anchor = datetime(2025, 1, 31, 19, tzinfo=timezone.utc)
    assert choose_window(anchor, {}) == DateWindow(date(2025, 1, 22), date(2025, 1, 25))


def test_backfill_ends_at_d_minus_seven_and_covers_thirty_days():
    window = choose_window(RUN_ANCHOR, {"backfill_days": 30})
    assert window == DateWindow(date(2024, 12, 27), date(2025, 1, 25))
    assert window.days == 30


def test_explicit_range_is_inclusive():
    assert choose_window(RUN_ANCHOR, {"start_date": "2025-01-01", "end_date": "2025-01-07"}) == SAMPLE_WINDOW


@pytest.mark.parametrize(
    "config",
    [
        {"backfill_days": 29},
        {"backfill_days": 30.0},
        {"start_date": "2025-01-01"},
        {"start_date": "20250101", "end_date": "2025-01-07"},
        {"start_date": "2025-01-02", "end_date": "2025-01-01"},
        {"start_date": "2024-12-26", "end_date": "2025-01-25"},
        {"start_date": "2025-01-25", "end_date": "2025-01-26"},
    ],
)
def test_reject_invalid_backfill(config):
    with pytest.raises(ValidationError):
        choose_window(RUN_ANCHOR, config)


def test_fetch_uses_pinned_model_jakarta_timezone_and_timeout(monkeypatch):
    def fake_get(url, *, params, timeout):
        assert url == ARCHIVE_URL
        assert params["start_date"] == "2025-01-01"
        assert params["end_date"] == "2025-01-07"
        assert params["models"] == "era5"
        assert params["timezone"] == "Asia/Jakarta"
        assert timeout == (5, 30)
        response = requests.Response()
        response.status_code = 200
        response._content = SAMPLE.read_bytes()
        return response

    monkeypatch.setattr(requests, "get", fake_get)
    assert fetch_weather(SAMPLE_WINDOW) == SAMPLE.read_bytes()


def test_fetch_propagates_http_rate_limit(monkeypatch):
    response = requests.Response()
    response.status_code = 429
    response.url = ARCHIVE_URL
    monkeypatch.setattr(requests, "get", lambda *_args, **_kwargs: response)
    with pytest.raises(requests.HTTPError) as error:
        fetch_weather(SAMPLE_WINDOW)
    assert error.value.response.status_code == 429


def test_sample_transform_and_csv_round_trip(source_payload, tmp_path):
    source_payload["daily"]["precipitation_sum"][0] = None
    frame = transform_weather(source_payload, SAMPLE_WINDOW)
    assert len(frame) == 7
    assert frame["weather_date"].iloc[0] == SAMPLE_WINDOW.start
    assert frame["location_id"].unique().tolist() == ["jakarta"]
    assert pd.isna(frame["precipitation_mm"].iloc[0])

    path = tmp_path / "stage" / "weather.csv"
    write_atomic(path, b"previous-content")
    write_atomic(path, frame.to_csv(index=False).encode())
    rows = read_staged(path, 7)
    assert rows[0] == ("jakarta", SAMPLE_WINDOW.start, frame["temp_min_c"].iloc[0], frame["temp_max_c"].iloc[0], None)
    assert list(path.parent.iterdir()) == [path]
    with pytest.raises(ValidationError):
        read_staged(path, 6)


@pytest.mark.parametrize(
    "section,field,value",
    [
        ("daily", "time", ["2025-01-01"] * 7),
        ("daily", "precipitation_sum", [0] * 6),
        ("daily", "precipitation_sum", [-1] * 7),
        ("daily", "temperature_2m_min", [99] * 7),
        ("daily", "temperature_2m_max", [float("inf")] * 7),
        ("daily", "temperature_2m_max", [True] * 7),
        ("daily", "temperature_2m_max", ["30"] * 7),
        ("daily_units", "precipitation_sum", "inch"),
    ],
)
def test_reject_bad_api_payload(source_payload, section, field, value):
    source_payload[section][field] = value
    with pytest.raises(ValidationError):
        transform_weather(source_payload, SAMPLE_WINDOW)


def test_reject_rows_with_no_measurements(source_payload):
    payload = copy.deepcopy(source_payload)
    for field in ("temperature_2m_min", "temperature_2m_max", "precipitation_sum"):
        payload["daily"][field][0] = None
    with pytest.raises(ValidationError, match="no weather values"):
        transform_weather(payload, SAMPLE_WINDOW)
