"""Run before `airflow standalone`: create Airflow's metadata database and admin password file.

Airflow keeps its own state in a separate database ("airflow") on the same TimescaleDB server,
so no extra database container is needed.
"""

import json
import logging
import os
import sys
import time

import psycopg2
from psycopg2 import sql

log = logging.getLogger("bootstrap")

METADATA_DB = "airflow"
CONNECT_ATTEMPTS = 30


def connect():
    for attempt in range(1, CONNECT_ATTEMPTS + 1):
        try:
            return psycopg2.connect(
                host=os.environ["POSTGRES_HOST"],
                port=os.environ["POSTGRES_PORT"],
                dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"],
            )
        except psycopg2.OperationalError as exc:
            log.warning("TimescaleDB not ready (attempt %d): %s", attempt, exc)
            time.sleep(2)
    raise SystemExit("Could not connect to TimescaleDB")


def create_metadata_database() -> None:
    conn = connect()
    conn.autocommit = True  # CREATE DATABASE cannot run inside a transaction
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (METADATA_DB,))
            if cur.fetchone():
                log.info("Database %s already exists", METADATA_DB)
                return
            cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(METADATA_DB)))
            log.info("Created database %s", METADATA_DB)
    finally:
        conn.close()


def write_password_file() -> None:
    """Admin login for Airflow's simple auth manager, taken from .env instead of a random one."""
    path = os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"]
    user = os.environ["AIRFLOW_ADMIN_USER"]
    password = os.environ["AIRFLOW_ADMIN_PASSWORD"]
    with open(path, "w", encoding="utf-8") as file:
        json.dump({user: password}, file)
    os.chmod(path, 0o600)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    create_metadata_database()
    write_password_file()
    return 0


if __name__ == "__main__":
    sys.exit(main())
