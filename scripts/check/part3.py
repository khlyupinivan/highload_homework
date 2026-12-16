#!/usr/bin/env python3
"""Redis - конфиг, AOF, лимитер и нагрузка.
"""

import json
import os
import subprocess
import sys
import threading
import time

import redis

sys.path.insert(0, "/work/part3-redis")
from ratelimiter import RateLimiter

HOST = os.environ.get("REDIS_HOST", "redis")
PORT = int(os.environ.get("REDIS_PORT", "6379"))
CONTAINER = os.environ.get("REDIS_CONTAINER", "hw4-redis")
PROJECT_DIR = "/work"
COMPOSE = os.path.join(PROJECT_DIR, "docker-compose.yml")
LOAD_JSON = os.path.join(PROJECT_DIR, "docs", "experiments", "redis_load.json")

failed = 0


def ok(msg):
    print("  OK   " + msg)


def bad(msg):
    global failed
    failed += 1
    print("  FAIL " + msg)


def client():
    return redis.Redis(
        host=HOST,
        port=PORT,
        decode_responses=True,
        socket_timeout=5,
        socket_connect_timeout=5,
    )


def wait_redis(timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c = client()
            if c.ping():
                c.close()
                return True
            c.close()
        except Exception:
            pass
        time.sleep(1)
    return False


def docker_ctl(action):
    """stop/start контейнера Redis через Docker API (scripts/docker_ctl.py)."""
    result = subprocess.run(
        [sys.executable, "/work/scripts/docker_ctl.py", action, CONTAINER],
        capture_output=True,
        text=True,
    )
    return result.returncode == 0, (result.stdout + result.stderr).strip()


def main():
    print("== 1. Compose и конфиг ==")
    with open(COMPOSE, encoding="utf-8") as fh:
        compose = fh.read()

    if "redis:7.2.7-alpine" in compose and "redis:latest" not in compose:
        ok("образ Redis зафиксирован (redis:7.2.7-alpine)")
    else:
        bad("образ Redis не зафиксирован")

    if "redis_data:/data" in compose:
        ok("named volume redis_data смонтирован в /data")
    else:
        bad("нет монтирования redis_data:/data")

    if '"6379:6379"' in compose:
        ok("порт 6379 проброшен")
    else:
        bad("порт 6379 не проброшен")

    try:
        c = client()
        c.ping()
        ok("Redis отвечает на PING")
    except Exception as exc:
        bad("Redis не отвечает: %s" % exc)
        print_summary()
        return

    def cfg(name):
        return c.config_get(name).get(name)

    if cfg("appendonly") == "yes":
        ok("CONFIG appendonly = yes")
    else:
        bad("CONFIG appendonly = %s, ожидалось yes" % cfg("appendonly"))

    if cfg("appendfsync") == "everysec":
        ok("CONFIG appendfsync = everysec")
    else:
        bad("CONFIG appendfsync = %s" % cfg("appendfsync"))

    if cfg("maxmemory") == "134217728":
        ok("CONFIG maxmemory = 128mb (134217728)")
    else:
        bad("CONFIG maxmemory = %s, ожидалось 134217728" % cfg("maxmemory"))

    if cfg("maxmemory-policy") == "volatile-lru":
        ok("CONFIG maxmemory-policy = volatile-lru")
    else:
        bad("CONFIG maxmemory-policy = %s" % cfg("maxmemory-policy"))

    if c.info("persistence").get("aof_enabled") == 1:
        ok("INFO persistence: aof_enabled = 1")
    else:
        bad("AOF не включён (aof_enabled != 1)")

    print("== 2. AOF переживает рестарт ==")
    keys = ["aof:check:%d" % i for i in range(1000)]
    try:
        c.delete(*keys)
        c.mset({k: "v" for k in keys})
        ok("записано 1000 ключей")
    except Exception as exc:
        bad("не удалось записать ключи: %s" % exc)

    rc_stop, out_stop = docker_ctl("stop")
    rc_start, out_start = docker_ctl("start")
    if rc_stop and rc_start:
        ok("контейнер Redis остановлен и запущен заново")
    else:
        bad("не удалось перезапустить Redis: %s %s" % (out_stop, out_start))

    if wait_redis(60):
        ok("Redis снова отвечает после рестарта")
    else:
        bad("Redis не поднялся после рестарта")

    try:
        c2 = client()
        values = c2.mget(keys)
        missing = sum(1 for v in values if v is None)
        if missing == 0:
            ok("AOF: все 1000 ключей пережили рестарт")
        else:
            bad("AOF: потеряно %d из 1000 ключей" % missing)
        c2.delete(*keys)
        c2.close()
    except Exception as exc:
        bad("проверка AOF после рестарта не удалась: %s" % exc)

    print("== 3. Rate limiter: базовое поведение ==")
    c3 = client()

    rl = RateLimiter(c3, limit=10, window=60)
    user = "check-%d" % int(time.time() * 1000)
    results = [rl.allow(user)[0] for _ in range(11)]
    if results == [True] * 10 + [False]:
        ok("лимит 10: 10 запросов разрешено, 11-й отклонён")
    else:
        bad("лимит 10 нарушен: %s" % results)

    key = rl.key_for(user, time.time())
    ttl = c3.ttl(key)
    if ttl is not None and 0 < ttl <= 60:
        ok("у ключа лимитера есть TTL (%d с)" % ttl)
    else:
        bad("у ключа лимитера нет TTL (ttl=%s)" % ttl)

    rl2 = RateLimiter(c3, limit=1, window=1)
    user2 = "check-win-%d" % int(time.time() * 1000)
    first, _, key2 = rl2.allow(user2)
    time.sleep(1.1)
    second, _, key2b = rl2.allow(user2)
    if first and second and key2 != key2b:
        ok("после окончания окна лимит снова доступен (ключ сменился)")
    else:
        bad("окно не переключилось: first=%s second=%s" % (first, second))

    print("== 4. Rate limiter под конкуренцией ==")
    conc_clients = 16
    conc_requests = 50
    conc_user = "check-conc-%d" % int(time.time() * 1000)
    totals = [0, 0, 0]
    lock = threading.Lock()

    def worker():
        local = redis.Redis(host=HOST, port=PORT, decode_responses=True,
                            socket_timeout=5, socket_connect_timeout=5)
        limiter = RateLimiter(local, limit=100, window=3600)
        allowed = denied = errors = 0
        for _ in range(conc_requests):
            try:
                if limiter.allow(conc_user)[0]:
                    allowed += 1
                else:
                    denied += 1
            except Exception:
                errors += 1
        local.close()
        with lock:
            totals[0] += allowed
            totals[1] += denied
            totals[2] += errors

    threads = [threading.Thread(target=worker) for _ in range(conc_clients)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    total_conc = conc_clients * conc_requests
    allowed, denied, errors = totals
    if allowed == 100 and denied == total_conc - 100 and errors == 0:
        ok("из %d параллельных запросов с лимитом 100 разрешено ровно 100" % total_conc)
    else:
        bad("конкуренция: allowed=%d denied=%d errors=%d" % (allowed, denied, errors))

    c3.close()

    print("== 5. Артефакты нагрузочного теста ==")
    if not os.path.isfile(LOAD_JSON):
        bad("нет %s - запустите: docker compose --profile check run --rm redis-load" % LOAD_JSON)
    else:
        try:
            with open(LOAD_JSON, encoding="utf-8") as fh:
                report = json.load(fh)

            total = report.get("total_requests", 0)
            if total >= 5000:
                ok("нагрузочный тест: %d операций" % total)
            else:
                bad("нагрузочный тест: всего %d операций, нужно >= 5000" % total)

            if report.get("errors", 1) == 0:
                ok("ошибок при нагрузке нет")
            else:
                bad("ошибок при нагрузке: %s" % report.get("errors"))

            allowed_l = report.get("allowed", 0)
            denied_l = report.get("denied", 0)
            if allowed_l + denied_l == total:
                ok("allowed (%d) + denied (%d) = all requests (%d)" % (allowed_l, denied_l, total))
            else:
                bad("allowed %d + denied %d != total %d" % (allowed_l, denied_l, total))

            limit_l = report.get("limit", 0)
            expected_allowed = min(limit_l, total)
            if allowed_l == expected_allowed:
                ok("при лимите %d разрешено ровно %d" % (limit_l, allowed_l))
            else:
                bad("при лимите %d разрешено %d, ожидалось %d" % (limit_l, allowed_l, expected_allowed))

            lat = report.get("latency_ms", {})
            if lat.get("p99", 0) > 0:
                ok("задержки измерены: p50=%.2f p99=%.2f мс" % (lat.get("p50", 0), lat.get("p99", 0)))
            else:
                bad("в отчёте нет задержек (latency_ms.p99)")

            throughput = report.get("throughput_ops", 0)
            if throughput > 0:
                ok("пропускная способность: %.0f ops/s" % throughput)
            else:
                bad("не указана пропускная способность")
        except Exception as exc:
            bad("не удалось разобрать %s: %s" % (LOAD_JSON, exc))

    print_summary()


def print_summary():
    print()
    if failed == 0:
        print("ALL CHECKS PASSED")
        sys.exit(0)
    else:
        print("SOME CHECKS FAILED")
        sys.exit(1)


if __name__ == "__main__":
    main()
