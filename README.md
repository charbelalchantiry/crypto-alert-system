# Crypto Pipeline v2

Real-time crypto market pipeline. Work in progress: steps 1 (infrastructure) and 2 (producer) are built so far.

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
