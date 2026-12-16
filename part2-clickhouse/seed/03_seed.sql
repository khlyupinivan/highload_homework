-- 03_seed.sql - наполнение analytics.events 10 000 000 строками.
--
-- Выполняется отдельным одноразовым сервисом clickhouse-seed (не через
-- /docker-entrypoint-initdb.d): 01_/02_ должны примениться раньше, а сам сид
-- занимает несколько секунд.
--
-- Распределения:
--   * event_time  - равномерно за 90 дней (2026-09-01 .. 2026-11-29);
--   * event_type  - rand() с неравными весами: view 58%, click 25%,
--                   add_to_cart 8%, purchase 7%, refund 2%;
--   * user_id     - 1..100000;
--   * country     - 6 значений;
--   * amount      - логнормальное (exp от нормального), у view и click ровно 0.

INSERT INTO analytics.events (event_time, event_type, user_id, country, amount)
SELECT
    event_time,
    multiIf(r < 58, 'view', r < 83, 'click', r < 91, 'add_to_cart', r < 98, 'purchase', 'refund') AS event_type,
    user_id,
    ['RU', 'US', 'DE', 'FR', 'BR', 'IN'][country_idx] AS country,
    if(r < 83, toDecimal64(0, 2), toDecimal64(round(exp(4.2 + 0.9 * z), 2), 2)) AS amount
FROM
(
    SELECT
        toDateTime('2026-09-01 00:00:00') + toIntervalSecond(rand() % 7776000) AS event_time,
        rand() % 100 AS r,
        rand() % 100000 + 1 AS user_id,
        rand() % 6 + 1 AS country_idx,
        sqrt(-2 * log(rand() / 4294967296.0 + 1e-9)) * cos(2 * pi() * rand() / 4294967296.0) AS z
    FROM numbers(10000000)
);
