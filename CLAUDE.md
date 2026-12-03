# Crypto Pipeline v2

Real-time crypto market pipeline, rebuilt from scratch (v2 of the old Crypto Market Monitoring project).
Portfolio project for data engineering roles: it must run cleanly with one command and every README claim must be true.

## Target architecture

CoinGecko API → Producer → Kafka (KRaft) → Spark Structured Streaming → TimescaleDB → dbt → Grafana

- Airflow orchestrates batch jobs (dbt runs, daily aggregates)
- Everything runs locally with Docker Compose; all tools free

## Stack (decided — do not swap without asking)

| Area | Tool |
|---|---|
| Messaging | Apache Kafka in KRaft mode (no Zookeeper) |
| Kafka client | confluent-kafka (not kafka-python) |
| Stream processing | PySpark Structured Streaming |
| Storage | TimescaleDB (Postgres + timescale extension) |
| DB driver | psycopg 3 with a connection pool (not psycopg2) |
| Modeling | dbt (dbt-postgres), bronze / silver / gold + dbt tests |
| Orchestration | Airflow |
| Dashboards & alerts | Grafana (no custom Flask/HTML frontend) |
| Kafka monitoring | Kafka UI |
| Quality | pytest, ruff, GitHub Actions CI |
| Config | `.env` (gitignored) + committed `.env.example` |

Rejected: Flink, MySQL, SQL Server, cloud services, Kubernetes, Schema Registry, ML prediction.

## Rules

- No hardcoded secrets anywhere (compose, code, defaults). Read from env vars.
- One `prices` table (coin, price, ts) as a hypertable, not one table per coin.
- Alerts use windowed % change (e.g. 15 min) with event timestamps, never "last two rows".
  A gap in data (downtime) must not produce an alert.
- Retention via TimescaleDB policies, not manual DELETE.
- Every service: retry on startup, reconnect on failure, `restart:` policy, healthcheck in compose.
- Kafka consumers must not silently skip data after downtime.
- Python: type hints, logging (no print), small functions, config in one module.
- Every feature in the README must work. No dead code, no unused endpoints or files.
- Don't commit local data folders (e.g. `postgres/`).
- When adding or changing an env variable, update both .env and .env.example with the same keys.
  .env.example gets placeholder values. Never overwrite existing values in .env.
## v1 mistakes to avoid

- Column name mismatch between services (`created_at` vs `timestamp`) crashed the dashboard
- One shared DB connection with no reconnect
- `return False4` typo — run ruff and tests before committing
- README described a different architecture and had screenshots from another version

## Workflow

- Plan and decisions are made in claude.ai (agenda doc); this file mirrors them. Update both together.
- Build step by step; each step must run with `docker compose up` before moving on.
