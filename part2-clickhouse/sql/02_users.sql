CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY 'cb179f3010b489d4f91f0ee89ca26b169b4553222cb7774e74e6123c67234fb3'
    SETTINGS readonly = 1,
             max_memory_usage = 2147483648,
             max_execution_time = 30;

GRANT SELECT ON analytics.* TO analyst_ro;

-- Не больше 100 запросов в час.
CREATE QUOTA IF NOT EXISTS analyst_ro_hourly
    FOR INTERVAL 1 HOUR
    MAX queries = 100
    TO analyst_ro;
