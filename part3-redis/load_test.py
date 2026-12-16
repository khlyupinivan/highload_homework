#!/usr/bin/env python3
"""Нагрузочный тест rate limiter (INCR + EXPIRE).

Запускает REDIS_CLIENTS потоков, каждый делает REDIS_REQUESTS запросов. 
Все потоки бьют по одному пользователю, поэтому суммарно должно быть 
разрешено ровно REDIS_LIMIT запросов в текущем окне.
"""

import json
import os
import threading
import time

import redis

from ratelimiter import RateLimiter

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
LIMIT = int(os.environ.get("REDIS_LIMIT", "100"))
WINDOW = int(os.environ.get("REDIS_WINDOW", "3600"))
CLIENTS = int(os.environ.get("REDIS_CLIENTS", "32"))
REQUESTS = int(os.environ.get("REDIS_REQUESTS", "200"))
OUTPUT = os.environ.get("REDIS_OUTPUT", "/work/docs/experiments/redis_load.json")
USER = os.environ.get("REDIS_USER") or ("load-%d" % int(time.time()))


def worker(results, index):
    client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_timeout=5,
        socket_connect_timeout=5,
    )
    limiter = RateLimiter(client, limit=LIMIT, window=WINDOW)
    allowed = denied = errors = 0
    latencies = []
    for _ in range(REQUESTS):
        started = time.perf_counter()
        try:
            ok, _, _ = limiter.allow(USER)
            if ok:
                allowed += 1
            else:
                denied += 1
        except Exception:
            errors += 1
        latencies.append((time.perf_counter() - started) * 1000.0)
    results[index] = (allowed, denied, errors, latencies)
    client.close()


def percentile(sorted_values, p):
    if not sorted_values:
        return 0.0
    pos = int(round((p / 100.0) * (len(sorted_values) - 1)))
    return sorted_values[max(0, min(len(sorted_values) - 1, pos))]


def wait_for_window_start():
    """Если до конца текущего окна осталось меньше 10 секунд, подождать
    начало следующего: иначе запросы попадут в два окна и разрешённых
    окажется не limit, а до 2×limit."""
    now = time.time()
    remaining = WINDOW - (now % WINDOW)
    if remaining < 10:
        print("[load] до конца окна %.1f с. Ждём начало следующего" % remaining)
        time.sleep(remaining + 1)


def main():
    wait_for_window_start()
    results = [None] * CLIENTS
    threads = [threading.Thread(target=worker, args=(results, i)) for i in range(CLIENTS)]

    started = time.time()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.time() - started

    allowed = sum(r[0] for r in results)
    denied = sum(r[1] for r in results)
    errors = sum(r[2] for r in results)
    latencies = sorted(l for r in results for l in r[3])
    total = allowed + denied + errors
    throughput = total / elapsed if elapsed > 0 else 0.0

    client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    info_memory = client.info("memory")
    info_stats = client.info("stats")
    used_memory = info_memory.get("used_memory_human", "?")
    evicted = info_stats.get("evicted_keys", 0)
    client.close()

    report = {
        "scenario": "rate limiter (INCR + EXPIRE)",
        "limit": LIMIT,
        "window_seconds": WINDOW,
        "clients": CLIENTS,
        "requests_per_client": REQUESTS,
        "total_requests": total,
        "allowed": allowed,
        "denied": denied,
        "errors": errors,
        "elapsed_seconds": round(elapsed, 3),
        "throughput_ops": round(throughput, 1),
        "latency_ms": {
            "p50": round(percentile(latencies, 50), 3),
            "p95": round(percentile(latencies, 95), 3),
            "p99": round(percentile(latencies, 99), 3),
            "max": round(latencies[-1] if latencies else 0.0, 3),
        },
        "user": USER,
        "used_memory_human": used_memory,
        "evicted_keys": evicted,
    }

    out_dir = os.path.dirname(OUTPUT)
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
    with open(OUTPUT, "w", encoding="utf-8") as fh:
        json.dump(report, fh, ensure_ascii=False, indent=2)

    print("== нагрузочный тест rate limiter ==")
    print("потоков: %d, запросов на поток: %d, всего: %d" % (CLIENTS, REQUESTS, total))
    print("лимит: %d запросов за %d с" % (LIMIT, WINDOW))
    print("разрешено: %d" % allowed)
    print("отклонено: %d" % denied)
    print("ошибок: %d" % errors)
    print("время: %.2f с, пропускная способность: %.0f ops/s" % (elapsed, throughput))
    print("задержки, мс: p50=%.2f  p95=%.2f  p99=%.2f  max=%.2f" % (
        report["latency_ms"]["p50"], report["latency_ms"]["p95"],
        report["latency_ms"]["p99"], report["latency_ms"]["max"]))
    print("used_memory: %s, evicted_keys: %s" % (used_memory, evicted))
    print("[load] отчёт сохранён: %s" % OUTPUT)


if __name__ == "__main__":
    main()
