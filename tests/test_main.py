"""Tests for pyredis/__main__.py: the launcher that picks a server with --protocol and --port."""

import os
import signal
import socket
import subprocess
import sys
import time
import unittest

from tests.helpers import NIL, OK, read_reply, req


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
            raise RuntimeError(f"server exited early: {proc.stderr.read()}")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("server did not start")


class TestBinaryLauncher(unittest.TestCase):
    def setUp(self):
        self.port = free_port()
        self.proc = launch("--protocol", "binary", "--port", str(self.port))
        # addCleanup, not tearDown: tearDown is skipped when setUp fails, which
        # would leave the server running if it never came up on self.port
        self.addCleanup(self.stop_server)
        wait_for_port(self.proc, self.port)

    def stop_server(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.communicate(timeout=5)

    def test_binary_server_listens_on_the_given_port(self):
        with socket.create_connection(("127.0.0.1", self.port), timeout=3) as s:
            s.sendall(req(b"set", b"launcher", b"v"))
            self.assertEqual(read_reply(s), OK)
            s.sendall(req(b"get", b"launcher"))
            self.assertEqual(read_reply(s), ("str", b"v"))
            s.sendall(req(b"get", b"missing"))
            self.assertEqual(read_reply(s), NIL)

    def test_ctrl_c_shuts_down_cleanly(self):
        self.proc.send_signal(signal.SIGINT)
        out, err = self.proc.communicate(timeout=5)
        self.assertEqual(self.proc.returncode, 0, err)
        self.assertIn(f"Starting binary server on port {self.port}", out)
        self.assertIn("Server shutting down...", out)
        self.assertNotIn("Traceback", err)


class TestArguments(unittest.TestCase):
    def run_launcher(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "pyredis", *args],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_unknown_protocol_is_rejected(self):
        result = self.run_launcher("--protocol", "http")
        self.assertEqual(result.returncode, 2)
        self.assertIn("invalid choice", result.stderr)

    def test_non_integer_port_is_rejected(self):
        result = self.run_launcher("--protocol", "binary", "--port", "abc")
        self.assertEqual(result.returncode, 2)
        self.assertIn("invalid int value", result.stderr)

    def test_help_lists_protocols_and_port(self):
        result = self.run_launcher("--help")
        self.assertEqual(result.returncode, 0)
        self.assertIn("{resp,binary}", result.stdout)
        self.assertIn("--port", result.stdout)


if __name__ == "__main__":
    unittest.main()
