#!/usr/bin/env python3
"""Rate limiter на INCR + EXPIRE (Redis).

Правило: пользователь user может сделать не больше
limit запросов за окно window секунд.
"""

import argparse
import os
import time

import redis

REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))


class RateLimiter:
    def __init__(self, client, limit, window, prefix="rl"):
        self.client = client
        self.limit = limit
        self.window = window
        self.prefix = prefix

    def key_for(self, user, now):
        window_no = int(now) // self.window
        return "%s:%s:%d" % (self.prefix, user, window_no)

    def allow(self, user, now=None):
        """Возвращает (allowed, count, key)."""
        now = time.time() if now is None else now
        key = self.key_for(user, now)
        count = self.client.incr(key)
        if count == 1:
            self.client.expire(key, self.window)
        return count <= self.limit, count, key


def make_client():
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        socket_timeout=5,
        socket_connect_timeout=5,
    )


def run_demo(limit, window):
    client = make_client()
    limiter = RateLimiter(client, limit=limit, window=window)
    user = "demo-%d" % int(time.time())

    print("пользователь: %s" % user)
    print("лимит: %d запросов за %d с" % (limit, window))
    print()

    allowed = 0
    denied = 0
    last_key = ""
    for i in range(1, limit + 3):
        ok, count, key = limiter.allow(user)
        last_key = key
        ttl = client.ttl(key)
        status = "ALLOW" if ok else "DENY"
        print("  запрос %2d: %s   count=%d  ttl=%ds" % (i, status, count, ttl))
        if ok:
            allowed += 1
        else:
            denied += 1

    print()
    print("итого: разрешено=%d, отклонено=%d" % (allowed, denied))
    print("ключ: %s" % last_key)
    client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Rate limiter на INCR + EXPIRE")
    parser.add_argument("--demo", action="store_true", help="показать работу лимитера")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--window", type=int, default=60)
    parser.add_argument("--user", default="demo")
    args = parser.parse_args()

    if args.demo:
        run_demo(args.limit, args.window)
    else:
        client = make_client()
        limiter = RateLimiter(client, limit=args.limit, window=args.window)
        ok, count, _ = limiter.allow(args.user)
        print("%s: %s (count=%d)" % (args.user, "ALLOW" if ok else "DENY", count))
        client.close()
