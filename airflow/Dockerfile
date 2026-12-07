FROM apache/airflow:3.3.2-python3.12

# dbt gets its own virtualenv so its dependencies never clash with Airflow's.
# PIP_USER is set by the Airflow image; it has to be off inside a virtualenv.
COPY --from=dbt requirements.txt /tmp/dbt-requirements.txt
RUN PIP_USER=false python -m venv /home/airflow/dbt-venv \
    && PIP_USER=false /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt

COPY bootstrap.py /opt/airflow/bootstrap.py
