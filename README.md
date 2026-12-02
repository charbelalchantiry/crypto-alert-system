# Crypto Pipeline v2

Real-time crypto market pipeline. Work in progress: only step 1 (infrastructure) is built so far.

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
