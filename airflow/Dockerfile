# Airflow 3.x image + Snowflake provider + FAB auth (for admin/admin login) + dbt venv + openai.
# Bump the tag to the newest 3.x if you like (e.g. 3.0.4 / 3.1.x).
FROM apache/airflow:3.0.3

COPY requirements.txt requirements.txt

RUN pip install --no-cache-dir -r requirements.txt

RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir \
        dbt-core \
        dbt-clickhouse