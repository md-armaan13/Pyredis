"""Shared helpers for the test suite: build requests/replies, socket utilities."""
import os
import socket
import struct
import sys

from pyredis.networking import Conn
from pyredis.protocol import RES_ERR, RES_NX, RES_OK


def frame(payload: bytes) -> bytes:
    # 4-byte little-endian length header + payload
    return struct.pack("<I", len(payload)) + payload


def req_payload(*args: bytes) -> bytes:
    # Inner request payload: nstr, then len + bytes for each argument
    out = struct.pack("<I", len(args))
    for a in args:
        out += struct.pack("<I", len(a)) + a
    return out


def req(*args: bytes) -> bytes:
    # Full request as sent on the wire
    return frame(req_payload(*args))


def reply(code: int, data: bytes = b"") -> bytes:
    # Full response as sent on the wire
    return frame(struct.pack("<I", code) + data)


OK = reply(RES_OK)
NX = reply(RES_NX)
BAD_REQ = reply(RES_ERR, b"bad req")
UNKNOWN = reply(RES_ERR, b"Unknown cmd")


def recv_exact(sock: socket.socket, n: int, timeout: float = 3.0) -> bytes:
    sock.settimeout(timeout)
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def read_reply(sock: socket.socket) -> tuple[int, bytes]:
    (length,) = struct.unpack("<I", recv_exact(sock, 4))
    body = recv_exact(sock, length)
    (code,) = struct.unpack("<I", body[:4])
    return code, body[4:]


def make_conn():
    # server side is non-blocking, exactly like accept_new_connection() sets it up
    server_side, client_side = socket.socketpair()
    server_side.setblocking(False)
    return Conn(server_side), client_side


def quiet(fn, *args):
    # The server prints on malformed input; keep test output readable
    with open(os.devnull, "w") as devnull:
        old = sys.stdout
        sys.stdout = devnull
        try:
            return fn(*args)
        finally:
            sys.stdout = old
