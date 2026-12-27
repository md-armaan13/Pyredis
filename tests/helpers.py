"""Helpers shared by every test package: the repo root, free ports, starting a server
through the launcher (python3 -m pyredis) in a subprocess, and reading exact byte counts.

Server-specific helpers live next to their tests: tests/binary/helpers.py and
tests/resp/helpers.py. This module imports nothing from pyredis, so a RESP test never
loads the binary server (importing pyredis/binary/db.py starts its thread pool).
"""

import os
import socket
import subprocess
import sys
import time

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


def recv_exact(sock: socket.socket, n: int, timeout: float = 3.0) -> bytes:
    sock.settimeout(timeout)
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)
