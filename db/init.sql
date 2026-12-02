-- Runs once, when the TimescaleDB volume is first initialised.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- One row per coin per event timestamp.
CREATE TABLE prices (
    ts          TIMESTAMPTZ NOT NULL,
    coin        TEXT        NOT NULL,
    price_usd   NUMERIC     NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (coin, ts)
);

SELECT create_hypertable('prices', by_range('ts'));
SELECT add_retention_policy('prices', INTERVAL '30 days');

-- Windowed % change alerts. ts = event time the alert refers to.
CREATE TABLE alerts (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    coin           TEXT        NOT NULL,
    alert_type     TEXT        NOT NULL CHECK (alert_type IN ('SPIKE', 'DROP')),
    change_pct     NUMERIC     NOT NULL,
    window_minutes INTEGER     NOT NULL CHECK (window_minutes > 0),
    price_usd      NUMERIC     NOT NULL,
    ts             TIMESTAMPTZ NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE alerts ADD CONSTRAINT alerts_unique
    UNIQUE (coin, alert_type, window_minutes, ts);

CREATE INDEX alerts_coin_ts_idx ON alerts (coin, ts DESC);
