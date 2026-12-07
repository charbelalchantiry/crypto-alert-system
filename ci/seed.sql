-- Sample data for the dbt job: 3 hours of one-minute prices for 3 coins, plus two alerts.
INSERT INTO prices (ts, coin, price_usd)
SELECT date_trunc('minute', now()) - make_interval(mins => g) + interval '17 seconds',
       c.coin,
       round((c.base * (1 + 0.01 * sin(g / 20.0)))::numeric, 6)
FROM generate_series(0, 180) AS g,
     (VALUES ('BTC', 48000.0), ('ETH', 1500.0), ('XRP', 0.77)) AS c(coin, base);

INSERT INTO alerts (coin, alert_type, change_pct, window_minutes, price_usd, ts)
VALUES ('BTC', 'DROP', -2.1, 15, 47000, now() - interval '1 hour'),
       ('ETH', 'SPIKE', 2.3, 15, 1530, now() - interval '2 hours');
