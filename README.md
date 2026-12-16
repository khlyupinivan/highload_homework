# HW4

Полный запуск с тестами: 
```bash
docker compose up -d --build
docker compose logs -f hdfs-init
docker compose --profile check run --rm hdfs-check
docker compose --profile check run --rm fsck-report
docker compose --profile check run --rm mr-job
docker compose --profile check run --rm mr-check
docker compose --profile check run --rm dn-experiment
docker compose --profile check run --rm ch-queries
docker compose --profile check run --rm ch-check
docker compose --profile check run --rm redis-load
docker compose --profile check run --rm redis-check
docker compose --profile check run --rm redis-load python3 /work/part3-redis/ratelimiter.py --demo
```


## Часть 1. Hadoop и MapReduce

HDFS: 1 NameNode и 3 DataNode, `dfs.replication = 3`, `dfs.blocksize = 16 МБ`.
Файл `/data/input/events.csv` сгенерирован и загружен init-сервисом. Файл 
разбит на 13 блоков; каждый блок лежит в трёх репликах на трёх разных DataNode.

![Скриншот 1](docs/screenshots/part1/01_fsck.png)

MapReduce считает количество событий и сумму `amount` по `type`.
Битые строки пропускаются и учитываются в пользовательском Counter
`EventStats/MALFORMED_LINES` - 8 325 строк.

`Map output records` не меняется: combiner работает уже после map. Combiner вызывается
на каждой map-задаче и сворачивает её записи по 5 типам, поэтому в reducer приходит
13 × 5 = 65 записей вместо 4 158 965 - в ~64 000 раз меньше. Результат с combiner и без
него совпадает: количество и сумма - ассоциативные операции.

![Скриншот 2](docs/screenshots/part1/02_combiner.png)

### Остановка DataNode

**Гипотеза** NameNode объявит `datanode-3` мёртвым после heartbeat-таймаута. 
`fsck` покажет `Under-replicated blocks: 13`: у каждого из 13 блоков останется 
по две реплики. Чтение файла и запуск MapReduce продолжат работать, а после
возврата узла репликация восстановится до `Under-replicated blocks: 0`.

**Результат.** До остановки: `under-replicated = 0`, 3 DataNode. Во время отказа:
`under-replicated = 13`, 2 DataNode. Файл прочитан целиком, sha256 совпал с исходным. 
MapReduce выполнился, результат совпал с полученным до отказа. После возврата 
`datanode-3`:`under-replicated = 0`, снова 3 DataNode.

Чтение и задача не упали, потому что у каждого блока осталось две живые реплики, а
мёртвый узел исключён из списка локаций. Репликация восстановилась за счёт block report
вернувшегося узла - пересылать блоки не потребовалось.

![Скриншот 3](docs/screenshots/part1/03_underreplicated.png)

## Часть 2. ClickHouse

Запрос 1 - число событий по `event_type` и `toStartOfHour(event_time)`:

```sql
SELECT event_type, toStartOfHour(event_time) AS hour, count() AS events
FROM analytics.events
GROUP BY event_type, hour
ORDER BY hour, event_type
LIMIT 20;
```

![Скриншот 4](docs/screenshots/part2/01_q1.png)

Запрос 2 - топ-10 пользователей по сумме `amount` среди `purchase`:

```sql
SELECT user_id, round(sum(amount), 2) AS total_amount, count() AS purchases
FROM analytics.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 10;
```

![Скриншот 5](docs/screenshots/part2/02_q2.png)

Запрос 3 - `quantiles(0.5, 0.9, 0.99)(amount)` по странам:

```sql
SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS quantiles,
    count() AS events,
    countIf(amount > 0) AS paid_events
FROM analytics.events
GROUP BY country
ORDER BY country;
```

![Скриншот 6](docs/screenshots/part2/03_q3.png)


## Часть 3. Redis

`appendonly yes`, `appendfsync everysec`, `maxmemory 128mb`,
`maxmemory-policy volatile-lru`.

**Выбор политики вытеснения.** `volatile-lru` вытесняет только ключи с TTL, а именно
такие ключи у rate limiter (`EXPIRE`), поэтому под давлением памяти освобождаются
счётчики и не затрагиваются ключи без TTL. `noeviction` давал бы ошибки записи при
заполнении памяти, `allkeys-lru` вытеснял бы и данные без TTL, `volatile-ttl` не
учитывает частоту обращений. Вытеснение счётчика лимитера сбрасывает лимит
пользователя. `128mb` выбрано с запасом: 100 000 ключей занимают порядка 15 МБ.

**Сценарий** - rate limiter на `INCR` + `EXPIRE`: ключ `rl:<user>:<номер окна>`, `INCR`
считает запросы в окне, на первом запросе ставится `EXPIRE`, запрос разрешён, пока
счётчик не превысил лимит.

Нагрузка: 32 потока × 200 запросов = 6 400 операций по одному пользователю с лимитом
100 за окно: разрешено 100, отклонено 6 300, ошибок 0.

![Скриншот 7](docs/screenshots/part3/01_config_aof.png)


![Скриншот 8](docs/screenshots/part3/02_limiter.png)


![Скриншот 9](docs/screenshots/part3/03_load.png)

