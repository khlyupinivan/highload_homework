-- Запрос 3: квантили 0.5, 0.9, 0.99 по сумме amount для каждой страны.

SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS quantiles,
    count() AS events,
    countIf(amount > 0) AS paid_events
FROM analytics.events
GROUP BY country
ORDER BY country;
