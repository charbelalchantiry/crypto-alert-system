FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DBT_PROFILES_DIR=/usr/app

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# The project is bind-mounted here by docker compose, so edits need no rebuild.
WORKDIR /usr/app
COPY . .

ENTRYPOINT ["dbt"]
CMD ["build"]
