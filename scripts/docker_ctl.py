#!/usr/bin/env python3
"""Останавливает и запускает контейнер через Docker API."""

import socket
import sys

SOCKET_PATH = "/var/run/docker.sock"


def request(path):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(60)
    sock.connect(SOCKET_PATH)
    payload = (
        "POST %s HTTP/1.1\r\n"
        "Host: docker\r\n"
        "Content-Length: 0\r\n"
        "Connection: close\r\n\r\n" % path
    )
    sock.sendall(payload.encode("ascii"))

    chunks = []
    while True:
        chunk = sock.recv(4096)
        if not chunk:
            break
        chunks.append(chunk)
    sock.close()
    return b"".join(chunks)


def main():
    if len(sys.argv) != 3 or sys.argv[1] not in ("start", "stop"):
        sys.stderr.write("usage: docker_ctl.py start|stop <container>\n")
        return 2

    action, name = sys.argv[1], sys.argv[2]
    try:
        response = request("/containers/%s/%s" % (name, action))
    except (OSError, socket.error) as exc:
        sys.stderr.write("[docker] не удалось подключиться к %s: %s\n" % (SOCKET_PATH, exc))
        return 1

    status_line = response.split(b"\r\n", 1)[0].decode("ascii", "replace")
    print("[docker] %s %s -> %s" % (action, name, status_line))

    # 204/200 - получилось, 304 - уже в нужном состоянии.
    ok = " 204 " in status_line or " 200 " in status_line or " 304 " in status_line
    if not ok:
        sys.stderr.write("[docker] ответ не похож на успешный\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
