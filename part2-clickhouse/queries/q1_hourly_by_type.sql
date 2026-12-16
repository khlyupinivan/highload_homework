-- Запрос 1: число событий по типу и часу.
-- Полный результат - 90 дней * 24 часа * 5 типов = 10800 строк
SELECT
    event_type,
    toStartOfHour(event_time) AS hour,
    count() AS events
FROM analytics.events
GROUP BY event_type, hour
ORDER BY hour, event_type
LIMIT 20;
