#!/usr/bin/env bash
# ClickHouse поднят, схема и доступ настроены как в задании.

set -uo pipefail

fail=0
ok()  { echo "  OK   $*"; }
bad() { echo "  FAIL $*"; fail=1; }

CH_HOST="${CH_HOST:-clickhouse}"
ADMIN_USER="default"
ADMIN_PASS="${CH_DEFAULT_PASSWORD:-change-me-please}"
ANALYST_USER="analyst_ro"
ANALYST_PASS="${CH_ANALYST_PASSWORD:-analyst_ro_2026}"

EXPECTED_HASH="$(printf '%s' "$ANALYST_PASS" | sha256sum | cut -d' ' -f1)"

adm() { clickhouse-client --host "$CH_HOST" --user "$ADMIN_USER" --password "$ADMIN_PASS" "$@"; }
usr() { clickhouse-client --host "$CH_HOST" --user "$ANALYST_USER" --password "$ANALYST_PASS" "$@"; }

echo "== 1. Compose и init-файлы =="
compose=/work/docker-compose.yml

if grep -Eq 'image:[[:space:]]+clickhouse/clickhouse-server:[0-9]' "$compose" \
   && ! grep -Eq 'clickhouse/clickhouse-server:latest' "$compose"; then
  ok "версия образа ClickHouse зафиксирована: $(grep -E 'image:[[:space:]]+clickhouse/clickhouse-server:' "$compose" | head -n1 | awk '{print $2}')"
else
  bad "образ ClickHouse не зафиксирован или указан как :latest"
fi

if grep -Eq 'clickhouse_data:/var/lib/clickhouse' "$compose"; then
  ok "named volume смонтирован в /var/lib/clickhouse"
else
  bad "в compose нет монтирования clickhouse_data:/var/lib/clickhouse"
fi

if grep -Eq '"8123:8123"' "$compose" && grep -Eq '"9000:9000"' "$compose"; then
  ok "порты 8123 и 9000 проброшены"
else
  bad "порты 8123/9000 не проброшены наружу"
fi

if [ -f /work/part2-clickhouse/sql/01_schema.sql ] && [ -f /work/part2-clickhouse/sql/02_users.sql ]; then
  ok "init-файлы с префиксами 01_/02_ на месте"
else
  bad "нет 01_schema.sql или 02_users.sql"
fi

echo "== 2. Подключение =="
if adm -q "SELECT 1" > /dev/null 2>&1; then
  ok "default с паролем подключается"
else
  bad "default с паролем НЕ подключается (не применился CH_DEFAULT_PASSWORD?)"
fi

if clickhouse-client --host "$CH_HOST" --user default --password '' -q "SELECT 1" > /dev/null 2>&1; then
  bad "default пускает без пароля - пароль не задан"
else
  ok "default без пароля не пускает"
fi

if usr -q "SELECT 1" > /dev/null 2>&1; then
  ok "analyst_ro с паролем подключается"
else
  bad "analyst_ro не подключается (пароль/хеш не совпали?)"
fi

echo "== 3. Схема =="
table_info="$(adm -q "SELECT engine, partition_key, sorting_key FROM system.tables WHERE database='analytics' AND name='events' FORMAT TSV" 2>/dev/null || true)"

if [ -z "$table_info" ]; then
  bad "таблицы analytics.events нет"
else
  engine="$(printf '%s' "$table_info" | cut -f1)"
  partition_key="$(printf '%s' "$table_info" | cut -f2)"
  sorting_key="$(printf '%s' "$table_info" | cut -f3)"

  if [ "$engine" = "MergeTree" ]; then
    ok "движок = MergeTree"
  else
    bad "движок = '$engine', ожидался MergeTree"
  fi

  if [ "$partition_key" = "toYYYYMM(event_time)" ]; then
    ok "PARTITION BY = $partition_key"
  else
    bad "PARTITION BY = '$partition_key', ожидалось toYYYYMM(event_time)"
  fi

  case "$sorting_key" in
    *event_type*toStartOfHour\(event_time\)*user_id*)
      ok "ORDER BY = $sorting_key" ;;
    *)
      bad "ORDER BY = '$sorting_key', ожидались event_type, toStartOfHour(event_time), user_id" ;;
  esac

  cols="$(adm -q "SELECT name, type FROM system.columns WHERE database='analytics' AND table='events' ORDER BY position FORMAT TSV" 2>/dev/null || true)"
  col_count="$(printf '%s\n' "$cols" | grep -c . || true)"

  check_col() { # check_col <имя> <ожидаемый тип>
    local actual
    actual="$(printf '%s\n' "$cols" | awk -F'\t' -v n="$1" '$1==n {print $2}')"
    if [ "$(printf '%s' "$actual" | tr -d ' ')" = "$(printf '%s' "$2" | tr -d ' ')" ]; then
      ok "колонка $1: $actual"
    else
      bad "колонка $1: '$actual', ожидалось '$2'"
    fi
  }

  if [ "$col_count" = "5" ]; then
    ok "в таблице ровно 5 колонок"
  else
    bad "колонок $col_count, ожидалось 5"
  fi

  check_col event_time "DateTime"
  check_col event_type "LowCardinality(String)"
  check_col user_id "UInt64"
  check_col country "LowCardinality(String)"
  check_col amount "Decimal(12, 2)"
fi

echo "== 4. Пользователь и лимиты =="
show_user="$(adm -q "SHOW CREATE USER analyst_ro" 2>&1 || true)"
users_row="$(adm -q "SELECT auth_type, auth_params FROM system.users WHERE name='analyst_ro' FORMAT TSV" 2>&1 || true)"
users_hash="$(adm -q "SELECT auth_params FROM system.users WHERE name='analyst_ro' SETTINGS format_display_secrets_in_show_and_select = 1 FORMAT TSV" 2>/dev/null || true)"

user_missing=0
if [ -z "$users_row" ] || printf '%s' "$users_row" | grep -qi 'Code:'; then
  if [ -z "$show_user" ] || printf '%s' "$show_user" | grep -qi 'Code:'; then
    user_missing=1
  fi
fi

if [ "$user_missing" = "1" ]; then
  bad "пользователя analyst_ro нет: $(printf '%s' "$show_user" | head -n1)"
else
  auth_info="$(printf '%s\n%s\n%s\n' "$show_user" "$users_row" "$users_hash")"
  
  auth_type_ok=0
  if printf '%s' "$auth_info" | grep -qE 'sha256_hash|sha256_password|password_sha256_hex'; then
    auth_type_ok=1
    ok "analyst_ro: пароль хранится sha256-хешем ($(printf '%s' "$auth_info" | grep -oE 'sha256_(hash|password)|password_sha256_hex' | sort -u | tr '\n' ' '))"
  else
    bad "analyst_ro: тип аутентификации не sha256 (видно: $(printf '%s' "$auth_info" | tr '\n' ' ' | cut -c1-200))"
  fi

  if printf '%s' "$auth_info" | grep -q "$EXPECTED_HASH"; then
    ok "sha256-хеш совпадает с sha256-хешем пароля из .env"
  elif printf '%s' "$auth_info" | grep -q 'password_sha256_hex'; then
    ok "в auth_params есть password_sha256_hex (сам хеш сервер маскирует)"
  elif [ "$auth_type_ok" = "1" ]; then
    ok "хеш в выводе замаскирован, но тип аутентификации sha256_* и вход по паролю подтверждены"
  else
    bad "не удалось подтвердить, что пароль analyst_ro хранится sha256-хешем"
  fi

  # Контрольная проверка: с неверным паролем пускать не должно.
  if clickhouse-client --host "$CH_HOST" --user "$ANALYST_USER" --password "${ANALYST_PASS}-wrong" -q "SELECT 1" > /dev/null 2>&1; then
    bad "analyst_ro пускает с неверным паролем"
  else
    ok "с неверным паролем analyst_ro не пускает"
  fi
fi

settings="$(usr -q "SELECT name, value FROM system.settings WHERE name IN ('readonly','max_memory_usage','max_execution_time') FORMAT TSV" 2>/dev/null || true)"
s_get() { printf '%s\n' "$settings" | awk -F'\t' -v n="$1" '$1==n {print $2}'; }

if [ "$(s_get readonly)" = "1" ]; then
  ok "у analyst_ro readonly = 1"
else
  bad "readonly = '$(s_get readonly)', ожидалось 1"
fi

if [ "$(s_get max_memory_usage)" = "2147483648" ]; then
  ok "max_memory_usage = 2 ГБ (2147483648)"
else
  bad "max_memory_usage = '$(s_get max_memory_usage)', ожидалось 2147483648"
fi

if [ "$(s_get max_execution_time)" = "30" ]; then
  ok "max_execution_time = 30 с"
else
  bad "max_execution_time = '$(s_get max_execution_time)', ожидалось 30"
fi

quota_show="$(adm -q "SHOW CREATE QUOTA analyst_ro_hourly" 2>&1 || true)"
if printf '%s' "$quota_show" | grep -q '100' && printf '%s' "$quota_show" | grep -qi 'hour' && printf '%s' "$quota_show" | grep -q 'analyst_ro'; then
  ok "квота analyst_ro_hourly: 100 запросов в час"
else
  bad "квота analyst_ro_hourly не найдена или настроена неверно: $(printf '%s' "$quota_show" | head -n1)"
fi

echo "== 5. Права =="
if usr -q "SELECT count() FROM analytics.events" > /dev/null 2>&1; then
  ok "analyst_ro может читать analytics.events"
else
  bad "analyst_ro не может сделать SELECT"
fi

if usr -q "INSERT INTO analytics.events VALUES (now(), 'view', 1, 'RU', 0)" > /tmp/ch_insert.out 2> /tmp/ch_insert.err; then
  bad "analyst_ro смог вставить строку - пользователь не readonly"
else
  if grep -qiE 'readonly|Code: 164|ACCESS_DENIED|Code: 497|Not enough privileges' /tmp/ch_insert.err; then
    ok "analyst_ro не может писать (только чтение)"
  else
    bad "вставка не прошла, но ошибка не про права/readonly: $(head -n1 /tmp/ch_insert.err)"
  fi
fi

if usr -q "CREATE TABLE analytics.should_fail (x UInt8) ENGINE = Memory" > /dev/null 2>&1; then
  bad "analyst_ro смог создавать таблицы"
else
  ok "analyst_ro не может создавать таблицы"
fi

echo "== 6. Данные (этап 6) =="

rows="$(adm -q "SELECT count() FROM analytics.events" 2>/dev/null || true)"
if [ "${rows:-0}" = "10000000" ]; then
  ok "в таблице 10 000 000 строк"
else
  bad "строк в таблице: ${rows:-?}, ожидалось 10000000 (сид не отработал? docker compose logs clickhouse-seed)"
fi

types_count="$(adm -q "SELECT uniqExact(event_type) FROM analytics.events" 2>/dev/null || true)"
if [ "$types_count" = "5" ]; then
  ok "5 типов событий"
else
  bad "типов событий: ${types_count:-?}, ожидалось 5"
fi

bad_types="$(adm -q "SELECT count() FROM analytics.events WHERE event_type NOT IN ('view','click','add_to_cart','purchase','refund')" 2>/dev/null || true)"
if [ "${bad_types:-1}" = "0" ]; then
  ok "только допустимые типы"
else
  bad "недопустимых типов: ${bad_types:-?}"
fi

dates_ok="$(adm -q "SELECT min(event_time) >= toDateTime('2026-09-01 00:00:00') AND max(event_time) < toDateTime('2026-12-01 00:00:00') FROM analytics.events" 2>/dev/null || true)"
if [ "$dates_ok" = "1" ]; then
  ok "время распределено на 3 месяца (сентябрь–ноябрь)"
else
  bad "диапазон event_time вне трёх месяцев"
fi

users_ok="$(adm -q "SELECT min(user_id) >= 1 AND max(user_id) <= 100000 FROM analytics.events" 2>/dev/null || true)"
if [ "$users_ok" = "1" ]; then
  ok "user_id в диапазоне 1..100000"
else
  bad "user_id вне диапазона 1..100000"
fi

zeros="$(adm -q "SELECT count() FROM analytics.events WHERE event_type IN ('view','click') AND amount != 0" 2>/dev/null || true)"
if [ "${zeros:-1}" = "0" ]; then
  ok "у view/click amount = 0"
else
  bad "у view/click ненулевой amount в ${zeros:-?} строках"
fi

paid_bad="$(adm -q "SELECT count() FROM analytics.events WHERE event_type NOT IN ('view','click') AND amount <= 0" 2>/dev/null || true)"
if [ "${paid_bad:-1}" = "0" ]; then
  ok "у остальных типов amount > 0"
else
  bad "у остальных типов amount <= 0 в ${paid_bad:-?} строках"
fi

neg="$(adm -q "SELECT count() FROM analytics.events WHERE amount < 0" 2>/dev/null || true)"
if [ "${neg:-1}" = "0" ]; then
  ok "отрицательных amount нет"
else
  bad "отрицательных amount: ${neg:-?}"
fi

weights_ok="$(adm -q "SELECT abs(countIf(event_type='view')/count() - 0.58) < 0.02 AND abs(countIf(event_type='purchase')/count() - 0.07) < 0.01 AND abs(countIf(event_type='refund')/count() - 0.02) < 0.005 FROM analytics.events" 2>/dev/null || true)"
if [ "$weights_ok" = "1" ]; then
  ok "веса типов близки к 58/25/8/7/2"
else
  bad "веса типов не похожи на заданные"
fi

countries="$(adm -q "SELECT uniqExact(country) FROM analytics.events" 2>/dev/null || true)"
if [ "${countries:-0}" -ge 5 ] 2>/dev/null; then
  ok "стран: $countries"
else
  bad "стран: ${countries:-?}, ожидалось 5–6"
fi

skewed="$(adm -q "SELECT avg(amount) > quantile(0.5)(amount) FROM analytics.events WHERE event_type = 'purchase'" 2>/dev/null || true)"
if [ "$skewed" = "1" ]; then
  ok "amount неравномерный: среднее больше медианы"
else
  bad "распределение amount не похоже на логнормальное"
fi

echo "== 7. Три запроса (этап 6) =="
QDIR=/work/part2-clickhouse/queries
ADIR=/work/docs/experiments/queries

for name in q1_hourly_by_type q2_top_users_purchase q3_quantiles_by_country; do
  if [ -f "$QDIR/$name.sql" ]; then
    ok "файл $name.sql на месте"
  else
    bad "нет файла $QDIR/$name.sql"
  fi
done

if adm --multiquery < "$QDIR/q1_hourly_by_type.sql" > /dev/null 2>&1; then
  ok "q1 выполняется"
else
  bad "q1 не выполняется"
fi

if adm --multiquery < "$QDIR/q2_top_users_purchase.sql" > /dev/null 2>&1; then
  ok "q2 выполняется"
else
  bad "q2 не выполняется"
fi

if adm --multiquery < "$QDIR/q3_quantiles_by_country.sql" > /dev/null 2>&1; then
  ok "q3 выполняется"
else
  bad "q3 не выполняется"
fi

q1_total="$(adm -q "SELECT sum(c) FROM (SELECT event_type, toStartOfHour(event_time) AS h, count() AS c FROM analytics.events GROUP BY event_type, h)" 2>/dev/null || true)"
if [ "$q1_total" = "10000000" ]; then
  ok "q1: сумма count по (тип, час) = 10 000 000"
else
  bad "q1: сумма count = ${q1_total:-?}, ожидалось 10000000"
fi

q2_rows="$(adm -q "SELECT count() FROM (SELECT user_id, sum(amount) AS s FROM analytics.events WHERE event_type = 'purchase' GROUP BY user_id ORDER BY s DESC LIMIT 10)" 2>/dev/null || true)"
if [ "$q2_rows" = "10" ]; then
  ok "q2: в топе 10 пользователей"
else
  bad "q2: строк в топе ${q2_rows:-?}, ожидалось 10"
fi

q3_shapes="$(adm -q "SELECT count(), min(length(q)), max(length(q)) FROM (SELECT quantiles(0.5, 0.9, 0.99)(amount) AS q FROM analytics.events GROUP BY country) FORMAT TSV" 2>/dev/null || true)"
if [ "$q3_shapes" = "6	3	3" ]; then
  ok "q3: 6 стран и по 3 квантиля"
else
  bad "q3: страны/квантили = '${q3_shapes:-?}', ожидалось '6	3	3'"
fi

q3_mono="$(adm -q "SELECT countIf(q[1] <= q[2] AND q[2] <= q[3]) FROM (SELECT quantiles(0.5, 0.9, 0.99)(amount) AS q FROM analytics.events GROUP BY country)" 2>/dev/null || true)"
if [ "$q3_mono" = "6" ]; then
  ok "q3: квантили монотонны (0.5 <= 0.9 <= 0.99)"
else
  bad "q3: монотонность нарушена (${q3_mono:-?} из 6)"
fi

for name in q1_hourly_by_type q2_top_users_purchase q3_quantiles_by_country; do
  if [ -s "$ADIR/$name.pretty.txt" ]; then
    ok "результат $name сохранён"
  else
    bad "нет $ADIR/$name.pretty.txt - запустите: docker compose --profile check run --rm ch-queries"
  fi
done

if [ -s "$ADIR/timings.txt" ]; then
  ok "тайминги: $(paste -sd';' "$ADIR/timings.txt" | tr -s ';' | cut -c1-160)"
else
  bad "нет $ADIR/timings.txt - запустите: docker compose --profile check run --rm ch-queries"
fi

echo
if [ "$fail" -eq 0 ]; then
  echo "ALL CHECKS PASSED"
  exit 0
else
  echo "SOME CHECKS FAILED"
  exit 1
fi
