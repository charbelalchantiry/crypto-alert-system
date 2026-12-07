# Crypto Market Pipeline (v2)

[![CI](https://github.com/charbelalchantiry/crypto-alert-system/actions/workflows/ci.yml/badge.svg)](https://github.com/charbelalchantiry/crypto-alert-system/actions/workflows/ci.yml)

A real-time data pipeline for crypto prices (BTC, ETH, XRP): streaming ingestion with Kafka, stream processing with Spark Structured Streaming, storage in TimescaleDB, a dbt medallion model on top, Airflow orchestration, Grafana dashboards and Telegram alerts. Everything runs locally with one `docker compose up`.

![Grafana dashboard](docs/screenshots/grafana-dashboard.png)

## Architecture

```mermaid
flowchart LR
    CG[CoinGecko API] -->|poll every 60s| P[Producer<br/>Python, confluent-kafka]
    P -->|prices.raw<br/>key = coin| K[(Kafka<br/>KRaft)]
    K --> S[Spark Structured Streaming<br/>micro-batch every 30s]
    S -->|prices, alerts<br/>idempotent insert| DB[(TimescaleDB<br/>bronze)]
    DB --> D[dbt<br/>silver + gold]
    D --> DB
    A[Airflow<br/>hourly DAG] -->|freshness check, dbt build| D
    DB --> G[Grafana<br/>dashboards + alert rule]
    G -->|new SPIKE / DROP| T[Telegram]
```

| Layer | Tool | What it does |
|---|---|---|
| Ingestion | Python producer, confluent-kafka | Polls CoinGecko, publishes one message per coin with its event time; skips unchanged prices; idempotent producer (`acks=all`) |
| Messaging | Apache Kafka 4.0 (KRaft, no ZooKeeper) | Topic `prices.raw`, 3 partitions, keyed by coin so each coin stays ordered |
| Stream processing | PySpark 4.0 Structured Streaming | Parses and validates messages, writes prices, detects price moves; checkpointed, so restarts resume exactly where they stopped |
| Storage | TimescaleDB (PostgreSQL 17) | `prices` hypertable with 30-day retention policy; `alerts` table |
| Transformation | dbt 1.11 | Silver views, gold tables (hourly OHLC candles, daily volatility, daily alert counts), 17 data tests, source freshness |
| Orchestration | Airflow 3.3 | Hourly DAG: source freshness, then `dbt build`, with retries |
| Serving | Grafana 12 | Provisioned dashboard (prices, data freshness, candles, alerts) and a Telegram alert rule |
| Quality | pytest, ruff, GitHub Actions | 5 parallel CI jobs, including integration tests on a real TimescaleDB |

## Engineering decisions

- **Event time, not processing time.** Every price carries CoinGecko's `last_updated_at`. Alerts compare a price with the price 15 minutes earlier by event time.
- **No false alerts after downtime.** No alert fires without a reference price at the start of the window, or when the data inside the window has a gap of more than 3 minutes. (v1 compared the last two rows, so the first price after hours offline looked like a 7% spike.)
- **Exactly-once results on at-least-once delivery.** Kafka and Spark can redeliver data after a restart. Prices are inserted with `ON CONFLICT (coin, ts) DO NOTHING` and alerts have a unique constraint, so a replayed batch changes nothing. The first batch on real data skipped 6 duplicates this way.
- **Stateless stream job.** Alert detection runs in the same transaction as the price insert and uses the price history in TimescaleDB as state. A crash rolls back both; the batch replays from the checkpoint.
- **Batch and streaming together.** Streaming keeps `prices` and `alerts` current; dbt builds the analytical gold layer every hour, and the freshness check fails the run if the streaming side stops delivering.
- **Everything as code.** Grafana data source, dashboard and alert rules are provisioned from files; Airflow's metadata database is created on startup; secrets come only from `.env`.

## Quick start

Requirements: Docker Desktop with Compose v2, about 6 GB of memory for Docker.

```bash
git clone https://github.com/charbelalchantiry/crypto-alert-system.git
cd crypto-alert-system
cp .env.example .env        # then set the passwords, Airflow secret and Telegram values
docker compose up -d --build
```

The first build downloads the Spark and Airflow images (about 2 GB). After 2 to 3 minutes:

| Service | URL | Login |
|---|---|---|
| Grafana | http://localhost:3000 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` |
| Airflow | http://localhost:8081 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` |
| Kafka UI | http://localhost:8080 | `KAFKA_UI_USER` / `KAFKA_UI_PASSWORD` |
| TimescaleDB | `localhost:5433` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |

Telegram setup (bot token and chat id) and the run/verify steps for every component are in the [build log](docs/build-log.md).

## Data model

| Layer | Schema | Tables / views |
|---|---|---|
| Bronze | `public` | `prices` (hypertable), `alerts` |
| Silver | `silver` | `stg_prices`, `stg_alerts` |
| Gold | `gold` | `fct_ohlc_hourly` (incremental), `fct_daily_volatility`, `fct_daily_alerts` |

## Screenshots

**Gold layer in Grafana** (hourly candles and daily summary built by dbt)

![Gold layer](docs/screenshots/grafana-gold.png)

| Telegram notification (test alert) | Airflow DAG runs |
|---|---|
| <img src="docs/screenshots/telegram-alert.jpg" alt="Telegram alert" width="280"> | ![Airflow](docs/screenshots/airflow-dag.png) |

| Kafka topic | CI |
|---|---|
| ![Kafka UI](docs/screenshots/kafka-ui.png) | ![CI](docs/screenshots/ci.png) |

## Project structure

```
producer/     CoinGecko -> Kafka producer (Python) + tests
spark/        Spark Structured Streaming job: Kafka -> TimescaleDB, alert detection + tests
db/           TimescaleDB schema (init.sql)
dbt/          dbt project: silver and gold models, data tests
airflow/      Airflow image, hourly DAG, DAG tests
grafana/      Provisioned data source, dashboard and Telegram alert rule
ci/           Sample data for the CI dbt job
.github/      GitHub Actions workflow
docs/         Build log and screenshots
```

## What changed from v1

v1 was a Kafka, PostgreSQL and Flask project. v2 is a rebuild that fixes its problems:

| v1 | v2 |
|---|---|
| Alert = last two rows compared; downtime created fake spikes | Event-time window with gap guard and cooldown |
| Three tables, one per coin; manual `DELETE` for retention | One hypertable with a retention policy |
| Python polling loop; one shared DB connection | Spark Structured Streaming with checkpoints; connection pool |
| Hand-written Flask/JS dashboard | Grafana provisioned from code |
| Hardcoded secrets | `.env` only, `.env.example` committed |
| No tests | Unit and integration tests, dbt tests, CI on every push |
