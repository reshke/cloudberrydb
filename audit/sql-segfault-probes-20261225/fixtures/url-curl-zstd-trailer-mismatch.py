import ctypes
import ctypes.util
import random
import socket
import struct
import time

PORT = 57311
lib = ctypes.CDLL(ctypes.util.find_library('zstd'))
lib.ZSTD_compressBound.argtypes = [ctypes.c_size_t]
lib.ZSTD_compressBound.restype = ctypes.c_size_t
lib.ZSTD_compress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
lib.ZSTD_compress.restype = ctypes.c_size_t
raw = bytes(random.Random(1729).choices(b'abcdefghijklmnopqrstuvwxyz', k=300000))
cap = lib.ZSTD_compressBound(len(raw))
out = ctypes.create_string_buffer(cap)
src = ctypes.create_string_buffer(raw)
compressed_size = lib.ZSTD_compress(out, cap, src, len(raw), 0)
compressed = out.raw[:compressed_size]
body = b'D' + struct.pack('>I', 1000) + compressed
first = body
rest = b'z' * 65536
print(f'raw={len(raw)} compressed={len(compressed)} first={len(first)} rest={len(rest)}', flush=True)

with socket.socket() as listener:
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(('127.0.0.1', PORT))
    listener.listen(1)
    conn, addr = listener.accept()
    with conn:
        req = conn.recv(4096)
        print(req.split(b'\r\n', 1)[0], flush=True)
        conn.sendall(b'HTTP/1.1 200 OK\r\nX-GP-PROTO: 1\r\nX-GP-ZSTD: 1\r\nTransfer-Encoding: chunked\r\nTrailer: X-GP-ZSTD\r\nConnection: close\r\n\r\n')
        conn.sendall(f'{len(first):X}\r\n'.encode() + first + b'\r\n')
        try:
            time.sleep(1)
            conn.sendall(f'{len(rest):X}\r\n'.encode() + rest + b'\r\n')
            conn.sendall(b'0\r\nX-GP-ZSTD: 0\r\n\r\n')
            time.sleep(1)
        except (BrokenPipeError, ConnectionResetError):
            # The fixed server rejects overlong decompressed output before
            # consuming the remaining HTTP chunks and closes the connection.
            print('client rejected malformed block early', flush=True)
