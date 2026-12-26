"""Shared helpers for the test suite: build requests/replies, socket utilities."""

import os
import socket
import struct
import subprocess
import sys
import time

from pyredis.binary.networking import Conn
from pyredis.binary.protocol import (
    ERR_ARG,
    ERR_UNKNOWN,
    SER_ARR,
    SER_DBL,
    SER_ERR,
    SER_INT,
    SER_NIL,
    SER_STR,
)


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


def _decode_at(body: bytes, pos: int) -> tuple[tuple, int]:
    # Decode one tagged value at body[pos]; return (value, position after it).
    # Written from the wire format, not from pyredis code, so it checks the server
    tag = body[pos]
    pos += 1
    if tag == SER_NIL:
        return ("nil",), pos
    if tag == SER_STR:
        (n,) = struct.unpack_from("<I", body, pos)
        pos += 4
        return ("str", body[pos : pos + n]), pos + n
    if tag == SER_INT:
        (v,) = struct.unpack_from("<q", body, pos)
        return ("int", v), pos + 8
    if tag == SER_DBL:
        (v,) = struct.unpack_from("<d", body, pos)
        return ("dbl", v), pos + 8
    if tag == SER_ERR:
        code, n = struct.unpack_from("<II", body, pos)
        pos += 8
        return ("err", code, body[pos : pos + n]), pos + n
    if tag == SER_ARR:
        (n,) = struct.unpack_from("<I", body, pos)
        pos += 4
        items = []
        for _ in range(n):
            item, pos = _decode_at(body, pos)
            items.append(item)
        return ("arr", items), pos
    raise ValueError(f"unknown tag {tag}")


def decode(body: bytes) -> tuple:
    # One reply body -> ("nil",), ("str", b".."), ("int", n), ("dbl", x), ("err", code, b"msg")
    # or ("arr", [...]). Fails if the body has bytes left over
    value, pos = _decode_at(bytes(body), 0)
    if pos != len(body):
        raise ValueError(f"{len(body) - pos} trailing bytes after reply")
    return value


def split_replies(buf: bytes) -> list[tuple]:
    # A buffer of framed replies (like Conn.wbuf) -> list of decoded values
    out, pos = [], 0
    while pos < len(buf):
        (n,) = struct.unpack_from("<I", buf, pos)
        pos += 4
        out.append(decode(buf[pos : pos + n]))
        pos += n
    return out


NIL = ("nil",)
OK = ("str", b"OK")  # SET's reply
BAD_REQ = ("err", ERR_ARG, b"bad request")
UNKNOWN = ("err", ERR_UNKNOWN, b"unknown command")


def recv_exact(sock: socket.socket, n: int, timeout: float = 3.0) -> bytes:
    sock.settimeout(timeout)
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def read_reply(sock: socket.socket) -> tuple:
    (length,) = struct.unpack("<I", recv_exact(sock, 4))
    return decode(recv_exact(sock, length))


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


# Running a server through the launcher (python3 -m pyredis) in a subprocess

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def launch(*args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-m", "pyredis", *args],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def wait_for_port(proc: subprocess.Popen, port: int) -> None:
    deadline = time.time() + 5
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(
                f"server exited before accepting connections (exit code {proc.returncode})"
                f"\nstdout: {proc.stdout.read()!r}\nstderr: {proc.stderr.read()!r}"
            )
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("server did not start")
