FROM apache/airflow:2.10.1
USER root 
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*
RUN python -m venv /opt/dbt_venv && chown -R airflow: /opt/dbt_venv
USER airflow
COPY requirements-dbt.txt /tmp/
RUN /opt/dbt_venv/bin/pip install --no-cache-dir -r  /tmp/requirements-dbt.txt
