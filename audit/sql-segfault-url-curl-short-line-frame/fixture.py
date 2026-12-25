#!/usr/bin/env python3
"""Loopback HTTP fixture for the truncated GP_PROTO1 line-number frame."""

from http.server import BaseHTTPRequestHandler, HTTPServer
import struct


def frame(kind: bytes, payload: bytes) -> bytes:
    return kind + struct.pack("!I", len(payload)) + payload


BODY = b"".join(
    [
        frame(b"F", b"A" * 256),
        frame(b"F", b"B" * 256),
        frame(b"F", b"C" * 256),
        frame(b"F", b"D" * 230),
        b"L" + struct.pack("!I", 8),  # Claim 8 bytes; send no payload.
    ]
)
assert len(BODY) == 1023


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def do_GET(self):
        self.send_response(200)
        self.send_header("X-GP-PROTO", "1")
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(len(BODY)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(BODY)
        self.wfile.flush()
        self.close_connection = True

    def log_message(self, fmt, *args):
        print(fmt % args, flush=True)


if __name__ == "__main__":
    print(f"serving {len(BODY)} GP_PROTO1 bytes on 127.0.0.1:57311", flush=True)
    HTTPServer(("127.0.0.1", 57311), Handler).serve_forever()
