-- Запрос 2: топ-10 пользователей по сумме amount среди purchase.

SELECT
    user_id,
    round(sum(amount), 2) AS total_amount,
    count() AS purchases
FROM analytics.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 10;
