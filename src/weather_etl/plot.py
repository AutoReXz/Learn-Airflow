"""Export an SVG of daily weather already loaded in PostgreSQL."""

import argparse
import os
import sys
from datetime import date

import matplotlib
import pandas as pd
import psycopg

from weather_etl.pipeline import LOCATION_ID, METRICS

matplotlib.use("Agg")

import matplotlib.dates as mdates
import matplotlib.pyplot as plt

LATEST_WEATHER = """
SELECT weather_date, temp_min_c, temp_max_c, precipitation_mm
FROM weather_daily
WHERE location_id = %s
ORDER BY weather_date DESC
LIMIT 30
"""
WEATHER_RANGE = """
SELECT weather_date, temp_min_c, temp_max_c, precipitation_mm
FROM weather_daily
WHERE location_id = %s AND weather_date BETWEEN %s AND %s
ORDER BY weather_date
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--output", default="-", help="SVG path or '-' for stdout")
    args = parser.parse_args()
    if (args.start is None) != (args.end is None) or (args.start and args.start > args.end):
        parser.error("Provide --start and --end together in ascending order")

    with psycopg.connect(os.environ["WEATHER_DATABASE_URL"], connect_timeout=10) as connection:
        if args.start:
            rows = connection.execute(WEATHER_RANGE, (LOCATION_ID, args.start, args.end)).fetchall()
        else:
            rows = connection.execute(LATEST_WEATHER, (LOCATION_ID,)).fetchall()
    if not rows:
        parser.exit(1, "Tidak ada data pada rentang tersebut. Jalankan DAG terlebih dahulu.\n")

    weather = pd.DataFrame(rows, columns=["weather_date", *METRICS]).sort_values("weather_date")
    dates = pd.to_datetime(weather["weather_date"])
    # Reindex kalender agar garis dan batang menunjukkan hari yang hilang.
    weather = weather.set_index(dates).reindex(pd.date_range(dates.min(), dates.max()))
    colors = {"high": "#B53D25", "low": "#12617B", "rain": "#3882A0", "text": "#192A38"}
    with plt.rc_context({"svg.fonttype": "none", "svg.hashsalt": "jakarta-weather", "font.family": "DejaVu Sans"}):
        fig, (temperature, precipitation) = plt.subplots(2, 1, figsize=(9, 5.6), sharex=True)
        fig.subplots_adjust(left=0.12, right=0.96, top=0.79, bottom=0.16, hspace=0.4)
        fig.text(0.12, 0.93, "Cuaca harian Jakarta", size=23, weight="bold", color=colors["text"])
        fig.text(0.12, 0.87, f"{dates.min():%d/%m/%Y} – {dates.max():%d/%m/%Y}  •  {len(rows)} hari dengan data",
                 size=11, color=colors["text"])

        temperature.plot(weather.index, weather["temp_max_c"], label="Maksimum", color=colors["high"], linewidth=2)
        temperature.plot(weather.index, weather["temp_min_c"], label="Minimum", color=colors["low"], linewidth=2)
        temperature.set_ylabel("Suhu (°C)")
        temperature.legend(loc="upper left", ncol=2, frameon=False, bbox_to_anchor=(0, 1.24), borderaxespad=0)
        precipitation.bar(weather.index, weather["precipitation_mm"], color=colors["rain"], width=0.75)
        precipitation.set_ylabel("Presipitasi (mm)")
        precipitation.set_ylim(bottom=0)
        locator = mdates.AutoDateLocator(minticks=3, maxticks=8)
        precipitation.xaxis.set_major_locator(locator)
        precipitation.xaxis.set_major_formatter(mdates.DateFormatter("%d/%m"))

        for axis in (temperature, precipitation):
            axis.spines[["top", "right"]].set_visible(False)
            axis.grid(axis="y", color="#D9E2E8")
            axis.set_axisbelow(True)
        fig.text(0.12, 0.045, "Sumber: Open-Meteo Historical Weather API / ERA5  •  Zona waktu: Asia/Jakarta",
                 size=9, color=colors["text"])
        destination = sys.stdout.buffer if args.output == "-" else args.output
        fig.savefig(destination, format="svg", metadata={"Date": None})
        plt.close(fig)


if __name__ == "__main__":
    main()
