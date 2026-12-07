# Crypto Pipeline v2

[![CI](https://github.com/charbelalchantiry/crypto-alert-system/actions/workflows/ci.yml/badge.svg)](https://github.com/charbelalchantiry/crypto-alert-system/actions/workflows/ci.yml)

Real-time crypto market pipeline. Work in progress: steps 1 (infrastructure), 2 (producer), 3 (Spark streaming into TimescaleDB), 4 (alerts), 5 (Grafana + Telegram), 6 (dbt), 7 (Airflow) and 8 (CI) are built so far.

## Step 1: Infrastructure

Kafka (KRaft, single node), Kafka UI and TimescaleDB, each with a healthcheck and restart policy.

### Run

Requires Docker with Compose v2.

```bash
cp .env.example .env      # then change the passwords in .env
docker compose up -d
```

### Verify

1. All three services report `healthy` (takes about a minute on first start):

   ```bash
   docker compose ps
   ```

2. Kafka accepts a topic:

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --create --topic smoke-test
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --delete --topic smoke-test
   ```

3. Kafka UI: open http://localhost:8080 and log in with `KAFKA_UI_USER` / `KAFKA_UI_PASSWORD` from `.env`. The `local` cluster shows as online.

4. TimescaleDB has both tables, `prices` is a hypertable and the 30-day retention job exists:

   ```bash
   docker compose exec timescaledb sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
   ```

   Then in `psql`:

   ```sql
   \dt
   SELECT hypertable_name FROM timescaledb_information.hypertables;
   SELECT proc_name, hypertable_name, config FROM timescaledb_information.jobs WHERE proc_name = 'policy_retention';
   ```

   Expected: tables `prices` and `alerts`; `prices` listed as a hypertable; one retention job with `{"drop_after": "30 days", ...}`.

`db/init.sql` only runs when the database volume is empty. To re-run it, reset everything (this deletes all data):

```bash
docker compose down -v
```

## Step 2: Producer

`producer/` polls CoinGecko `/simple/price` for BTC, ETH and XRP every `FETCH_INTERVAL` seconds and publishes one JSON message per coin to the Kafka topic `prices.raw` (3 partitions, created at startup), keyed by symbol:

```json
{"coin": "BTC", "price_usd": 59644.0, "event_ts": "2026-12-02T20:53:24+00:00", "source": "coingecko"}
```

A coin is only published when CoinGecko's `last_updated_at` is newer than the last delivered message. Invalid data is logged and skipped; HTTP errors and rate limits are retried with backoff.

### Run

`docker compose up -d` starts it with the rest of the stack (copy any new variables from `.env.example` into `.env` first).

### Verify

1. `docker compose ps producer` shows `healthy`, and `docker compose logs producer` shows `Published ...` lines.
2. Read the messages, with key and partition:

   ```bash
   docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic prices.raw --from-beginning --timeout-ms 5000 --property print.key=true --property print.partition=true
   ```

   Each coin always lands in the same partition. The topic is also visible in Kafka UI.

### Tests and lint

```bash
python -m venv .venv
.venv/bin/pip install -r producer/requirements-dev.txt   # Windows: .venv\Scripts\pip
cd producer
../.venv/bin/ruff check . && ../.venv/bin/ruff format --check .
../.venv/bin/pytest
```

## Step 3: Spark Structured Streaming

`spark/` runs a PySpark Structured Streaming job (Spark 4.0, local mode) that reads `prices.raw` from Kafka every `SPARK_TRIGGER_SECONDS` and writes each micro-batch to the `prices` hypertable.

- Invalid messages (bad JSON, missing or non-positive price, missing timestamp) are counted, logged and dropped.
- Writes use `INSERT ... ON CONFLICT (coin, ts) DO NOTHING`. Kafka delivery is at-least-once (producer restarts, replayed batches), so the same price can arrive twice; it is stored once.
- Kafka offsets live in a checkpoint volume. After a restart or crash the job resumes from the last committed batch: no data skipped, no duplicates stored.

### Run

Add the new `SPARK_*` variables from `.env.example` to `.env`, then:

```bash
docker compose up -d --build
```

The first build downloads the Spark image (about 1 GB) and the Kafka connector.

### Verify

1. `docker compose ps spark-stream` shows `healthy` (about two minutes after start), and `docker compose logs spark-stream` shows `Batch N: ... inserted` lines.
2. Prices arrive in TimescaleDB:

   ```bash
   docker compose exec timescaledb psql -U crypto -d crypto -c "SELECT coin, count(*), max(ts) FROM prices GROUP BY coin;"
   ```

   (Use your `POSTGRES_USER` / `POSTGRES_DB` values if you changed them. This form also works in PowerShell.)

   Run it again a minute later: the counts grow and `max(ts)` moves forward.
3. Restart safety: `docker compose restart spark-stream`. The logs continue with the next batch number (not `Batch 0`), and the counts keep growing: the job resumed from its checkpoint.

### Tests and lint

```bash
.venv/bin/pip install -r spark/requirements-dev.txt   # Windows: .venv\Scripts\pip
cd spark
../.venv/bin/ruff check . && ../.venv/bin/ruff format --check .
../.venv/bin/pytest
```

## Step 4: Alerts

The Spark job detects price moves in every micro-batch, in the same transaction as the price insert, and writes them to the `alerts` table:

- **SPIKE** / **DROP**: price changed by at least `ALERT_THRESHOLD_PCT` % compared with the price `ALERT_WINDOW_MINUTES` earlier, by event time (CoinGecko's `last_updated_at`).
- **No false alerts after downtime**: no alert if there is no reference price at the start of the window, or if the data inside the window has a gap longer than `ALERT_MAX_GAP_SECONDS`.
- **Cooldown**: at most one alert per coin and type per window.
- **Idempotent**: a replayed batch cannot create a duplicate (`UNIQUE (coin, alert_type, window_minutes, ts)`).

State lives in TimescaleDB (the price history), so the job itself stays stateless and restart-safe.

### Verify

Alerts need at least `ALERT_WINDOW_MINUTES` of continuous data. To see one quickly, set `ALERT_THRESHOLD_PCT=0.5` in `.env`, run `docker compose up -d spark-stream`, and wait:

```bash
docker compose logs spark-stream | grep ALERT
docker compose exec timescaledb psql -U crypto -d crypto -c "SELECT coin, alert_type, change_pct, price_usd, ts FROM alerts ORDER BY ts DESC LIMIT 10;"
```

### Integration tests

`spark/tests/test_alerts_db.py` runs the alert SQL against a real database (spike, drop, gaps, downtime, cooldown, replays). It needs an empty, disposable database:

```bash
docker compose exec timescaledb psql -U crypto -d crypto -c "CREATE DATABASE crypto_test;"
cd spark
TEST_DATABASE_URL=postgresql://crypto:<POSTGRES_PASSWORD>@localhost:5433/crypto_test ../.venv/bin/pytest
```

Without `TEST_DATABASE_URL` these tests are skipped.

## Step 5: Grafana dashboards and Telegram notifications

Grafana is fully provisioned from `grafana/` (no manual setup): the TimescaleDB data source, the **Crypto Pipeline** dashboard and a Telegram alert rule.

Dashboard (http://localhost:3000, log in with `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD`):

- **Latest price** per coin.
- **Data freshness**: seconds since the newest price; turns red above 3 minutes, when the pipeline is behind or down.
- **Price per coin**: one chart per coin (repeated from the `coin` variable), bucketed with TimescaleDB `time_bucket()`. Alerts are shown as annotations.
- **Alerts** table: every SPIKE / DROP with change, window and price.

Notifications: every minute Grafana checks for alert rows written in the last 2 minutes and sends each new one to Telegram, for example: **BTC DROP** -0.96% in 15 min. Price 48252 USD at 2026-12-04 20:16 UTC.

### Telegram setup (one time)

1. In Telegram, open **@BotFather**, send `/newbot`, choose a name and a username. Copy the **token** it gives you.
2. Open your new bot and send it any message (for example `hi`).
3. In a browser, open `https://api.telegram.org/bot<TOKEN>/getUpdates` and find `"chat":{"id":123456789` in the response. That number is your **chat id**.
4. Put both in `.env` as `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`, then `docker compose up -d grafana`.

Without real values Grafana still runs; only the Telegram messages fail (visible in `docker compose logs grafana`).

### Verify

1. `docker compose ps grafana` shows `healthy`; http://localhost:3000 opens the dashboard.
2. Test the Telegram connection: **Alerting → Contact points → telegram → Test**. A message arrives in your chat.
3. End to end: with `ALERT_THRESHOLD_PCT=0.5`, the next alert written by Spark arrives in Telegram within about a minute.

## Step 6: dbt (silver and gold)

`dbt/` turns the raw tables into a medallion layout inside TimescaleDB:

| Layer | Schema | Models |
|---|---|---|
| Bronze | `public` | `prices`, `alerts` (written by Spark) |
| Silver | `silver` | `stg_prices`, `stg_alerts`: typed views with UTC hour and day |
| Gold | `gold` | `fct_ohlc_hourly` (incremental OHLC candles), `fct_daily_volatility` (open, close, change, range, volatility, coverage), `fct_daily_alerts` (spikes and drops per day) |

- `fct_ohlc_hourly` is incremental: each run recomputes only the latest hour (which may have been partial) and anything newer.
- Volatility is the standard deviation of ~1-minute returns; returns across a gap longer than 3 minutes are excluded, so downtime does not look like volatility.
- 17 data tests: unique keys, not-null columns, accepted alert types, candle consistency (`low <= open, close <= high`) and valid coverage.
- Source freshness: `bronze.prices` warns after 5 minutes without data and errors after 30.

The Grafana dashboard shows the gold layer as hourly candlesticks per coin and a 7-day summary table.

### Run

dbt is not a long-running service. Airflow runs it every hour (step 7); you can also run it on demand:

```bash
docker compose run --rm dbt build              # models + tests
docker compose run --rm dbt source freshness   # is the pipeline delivering data?
```

The first run builds the image. `dbt/` is mounted into the container, so model changes need no rebuild.

### Verify

1. `dbt build` ends with `Done. PASS=22 WARN=0 ERROR=0`.
2. The gold tables have data:

   ```bash
   docker compose exec timescaledb psql -U crypto -d crypto -c "SELECT * FROM gold.fct_daily_volatility ORDER BY trade_date DESC, coin;"
   ```

3. In Grafana, the **hourly candles** and **Daily summary** panels show data.

## Step 7: Airflow

Airflow 3 schedules the batch side. It runs as one container (`airflow standalone`: scheduler, API server, DAG processor and triggerer) and keeps its metadata in a separate `airflow` database on the same TimescaleDB server, so no extra database container is needed.

DAG `crypto_dbt` (`airflow/dags/crypto_dbt.py`), every hour at :05:

1. `source_freshness`: `dbt source freshness`. Fails when `bronze.prices` has had no new row for 30 minutes, so a dead streaming side shows up as a failed run.
2. `dbt_build`: `dbt build` (models + tests), only after fresh data is confirmed.

Each task retries twice, 2 minutes apart. dbt runs in its own virtualenv inside the image, so its dependencies never clash with Airflow's. The dbt project is mounted read-only; dbt's build artifacts go to `/tmp` in the container.

### Run

Add the `AIRFLOW_*` variables from `.env.example` to `.env` (generate `AIRFLOW_SECRET_KEY` with the command shown there), then:

```bash
docker compose up -d --build airflow
```

The first start takes about 2 to 3 minutes (database migration).

### Verify

1. `docker compose ps airflow` shows `healthy`.
2. Open http://localhost:8081 and log in with `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`. The `crypto_dbt` DAG is active.
3. Trigger it once (the play button) and check that both tasks turn green. The logs of `dbt_build` end with `Done. PASS=22`.

## Step 8: Continuous integration

`.github/workflows/ci.yml` runs on every push to `main` and on pull requests. Five jobs run in parallel:

| Job | What it checks |
|---|---|
| Docker Compose config | `docker-compose.yml` is valid with the variables from `.env.example` |
| Producer | ruff (lint + format) and pytest |
| Spark job | ruff and pytest, including the alert SQL integration tests on a real TimescaleDB service container |
| dbt | `db/init.sql` and sample data loaded into TimescaleDB, then `dbt build` twice (full, then incremental) and `dbt source freshness` |
| Airflow | ruff and DAG integrity tests (imports cleanly, expected tasks, order and retries) with Airflow 3.3.2 |

The CI databases use throwaway credentials that exist only inside the job.
