#!/bin/sh
set -eu

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c 'CREATE DATABASE weather;'
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d weather -f /opt/weather_daily.sql
