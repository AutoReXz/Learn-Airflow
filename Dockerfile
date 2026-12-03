FROM python:3.12-slim-bookworm

ENV AIRFLOW_HOME=/opt/airflow \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/project/dags \
    PYTHONPATH=/opt/airflow/project/src \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /opt/airflow/project
RUN --mount=type=secret,id=proxy_ca \
    --mount=type=bind,source=requirements.txt,target=/tmp/requirements.txt \
    if [ -f /run/secrets/proxy_ca ]; then export PIP_CERT=/run/secrets/proxy_ca; fi \
    && useradd --uid 50000 --gid 0 --create-home airflow \
    && install -d -o airflow -g 0 -m 0775 /opt/airflow/logs /opt/airflow/weather-data \
    && chown airflow:0 /opt/airflow \
    && pip install --no-cache-dir --no-compile \
       --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt \
       "apache-airflow==3.2.2" -r /tmp/requirements.txt

COPY --chown=50000:0 . .
USER airflow
