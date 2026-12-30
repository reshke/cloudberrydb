#!/usr/bin/env python3
import socket
import struct
import sys

SOCKET_PATH = "/tmp/.s.PGSQL.7410"


def recv_exact(sock, n):
    chunks = []
    while n:
        chunk = sock.recv(n)
        if not chunk:
            raise EOFError("connection closed")
        chunks.append(chunk)
        n -= len(chunk)
    return b"".join(chunks)


def recv_message(sock):
    tag = recv_exact(sock, 1)
    length = struct.unpack("!I", recv_exact(sock, 4))[0]
    return tag, recv_exact(sock, length - 4)


def drain_until_ready(sock):
    messages = []
    while True:
        tag, body = recv_message(sock)
        messages.append((tag, body))
        if tag == b"Z":
            return messages


def query(sock, sql):
    payload = sql.encode() + b"\0"
    sock.sendall(b"Q" + struct.pack("!I", len(payload) + 4) + payload)
    return drain_until_ready(sock)


def connect():
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(SOCKET_PATH)
    params = b"user\0reshke\0database\0postgres\0application_name\0portal-fix-retest\0\0"
    startup = struct.pack("!I", len(params) + 8) + struct.pack("!I", 196608) + params
    sock.sendall(startup)
    drain_until_ready(sock)
    return sock


def main():
    sock = connect()
    try:
        for sql in (
            "BEGIN",
            "SELECT 1/0",
            "ROLLBACK TO SAVEPOINT f1",
            "SELECT " + ",".join(["1"] * 20000),
        ):
            msgs = query(sock, sql)
            print(sql[:40], "=>", [tag.decode(errors="replace") for tag, _ in msgs])

        body = b"\0" + struct.pack("!I", 0)  # unnamed portal, unlimited rows
        sock.sendall(b"E" + struct.pack("!I", len(body) + 4) + body)
        sock.sendall(b"S" + struct.pack("!I", 4))
        msgs = drain_until_ready(sock)
        errors = [body for tag, body in msgs if tag == b"E"]
        print("Execute unnamed portal =>", "error" if errors else "no error",
              "ReadyForQuery=" + repr(msgs[-1][1]))
        for body in errors:
            print("ErrorResponse:", body.decode("utf-8", "replace").replace("\0", " | "))
    finally:
        sock.close()

    sock = connect()
    try:
        msgs = query(sock, "SELECT 42")
        print("fresh SELECT 42 =>", [tag.decode(errors="replace") for tag, _ in msgs])
    finally:
        sock.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(type(exc).__name__ + ":", exc, file=sys.stderr)
        raise
