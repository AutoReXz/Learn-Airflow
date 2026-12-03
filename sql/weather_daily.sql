CREATE TABLE IF NOT EXISTS weather_daily (
    location_id TEXT NOT NULL,
    weather_date DATE NOT NULL,
    temp_min_c DOUBLE PRECISION,
    temp_max_c DOUBLE PRECISION,
    precipitation_mm DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (location_id, weather_date),
    CHECK (temp_min_c <= temp_max_c),
    CHECK (precipitation_mm >= 0),
    CHECK (num_nonnulls(temp_min_c, temp_max_c, precipitation_mm) > 0)
);
