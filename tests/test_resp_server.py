"""Tests for pyredis/resp/server.py: the CodeCrafters RESP server, one class per stage.

Each server runs through the launcher (python3 -m pyredis --port N), exactly as
CodeCrafters runs it, except on a free port: the real redis-server may hold 6379.
"""

import shutil
import signal
import socket
import struct
import subprocess
import time
import unittest

from tests.helpers import free_port, launch, wait_for_port

PING = b"*1\r\n$4\r\nPING\r\n"


def resp_cmd(*args: bytes) -> bytes:
    # A command as clients send it: a RESP array of bulk strings
    out = b"*%d\r\n" % len(args)
    for a in args:
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


def recv_line(sock: socket.socket, timeout: float = 3.0) -> bytes:
    # Read up to and including the first CRLF; a reply may arrive in pieces
    sock.settimeout(timeout)
    buf = b""
    while not buf.endswith(b"\r\n"):
        chunk = sock.recv(1)
        if not chunk:
            break
        buf += chunk
    return buf


class RespServerTestCase(unittest.TestCase):
    def setUp(self):
        self.port = free_port()
        self.proc = launch("--port", str(self.port))  # no --protocol: RESP is the default
        self.addCleanup(self.stop_server)
        wait_for_port(self.proc, self.port)

    def stop_server(self):
        if self.proc.poll() is None:
            self.proc.kill()
        self.proc.communicate(timeout=5)


class TestShutdown(RespServerTestCase):
    def test_ctrl_c_shuts_down_cleanly(self):
        # Ctrl+C is the launcher's job (pyredis/__main__.py), for both servers:
        # run_server must let KeyboardInterrupt reach it
        self.proc.send_signal(signal.SIGINT)
        out, err = self.proc.communicate(timeout=5)
        self.assertEqual(self.proc.returncode, 0, err)
        self.assertIn("Server shutting down...", out)
        self.assertNotIn("Traceback", err)


class TestShutdownBeforeAnyClient(unittest.TestCase):
    # Not a RespServerTestCase: its setUp connects a client, and this test needs none
    def test_ctrl_c_before_any_client_connects(self):
        proc = launch("--port", str(free_port()))
        self.addCleanup(lambda: proc.poll() is None and proc.kill())
        time.sleep(1.0)  # long enough to start up and block in accept()
        self.assertIsNone(proc.poll(), "the server exited on its own")
        proc.send_signal(signal.SIGINT)
        out, err = proc.communicate(timeout=5)
        self.assertEqual(proc.returncode, 0, err)
        self.assertIn("Server shutting down...", out)
        self.assertNotIn("Traceback", err)


class TestStage1BindToPort(RespServerTestCase):
    """The tester dials localhost:6379 and passes once a TCP connection succeeds.
    It fails straight away if the program has exited."""

    def test_accepts_a_tcp_connection(self):
        # What the tester does: net.Dial("tcp", "localhost:6379")
        socket.create_connection(("localhost", self.port), timeout=3).close()

    def test_keeps_running_after_a_client_connects(self):
        socket.create_connection(("127.0.0.1", self.port), timeout=3).close()
        time.sleep(0.3)
        self.assertIsNone(self.proc.poll(), "the server exited after its first client")

    def test_does_not_exit_on_its_own(self):
        time.sleep(0.5)
        self.assertIsNone(self.proc.poll(), "the server exited without any client")
        socket.create_connection(("127.0.0.1", self.port), timeout=3).close()


class TestStage2Ping(RespServerTestCase):
    """The tester sends *1\\r\\n$4\\r\\nping\\r\\n and asserts a simple string "PONG"."""

    def ping(self, request: bytes = PING) -> bytes:
        with socket.create_connection(("127.0.0.1", self.port), timeout=3) as s:
            s.sendall(request)
            return recv_line(s)

    def test_ping_gets_simple_string_pong(self):
        self.assertEqual(self.ping(), b"+PONG\r\n")

    def test_lowercase_ping_as_the_tester_sends_it(self):
        self.assertEqual(self.ping(resp_cmd(b"ping")), b"+PONG\r\n")

    def test_clients_one_after_another_each_get_pong(self):
        for _ in range(3):
            self.assertEqual(self.ping(), b"+PONG\r\n")

    def test_connection_ends_cleanly_not_with_a_reset(self):
        # Closing with the request still unread makes the kernel send RST instead of FIN.
        # After the reply the server may close (FIN: recv returns b"") or keep the
        # connection open (recv times out); a reset is the only wrong answer
        with socket.create_connection(("127.0.0.1", self.port), timeout=3) as s:
            s.sendall(PING)
            self.assertEqual(recv_line(s), b"+PONG\r\n")
            s.settimeout(0.5)
            try:
                self.assertEqual(s.recv(1024), b"", "unexpected bytes after +PONG")
            except TimeoutError:
                pass
            except ConnectionResetError:
                self.fail("the connection was reset: was the request closed unread?")

    @unittest.skipUnless(shutil.which("redis-cli"), "redis-cli not installed")
    def test_redis_cli_ping(self):
        result = subprocess.run(
            ["redis-cli", "-p", str(self.port), "PING"], capture_output=True, text=True, timeout=10
        )
        self.assertEqual(result.stdout.strip(), "PONG", result.stderr)

    def test_a_client_that_resets_does_not_kill_the_server(self):
        # One client's network error must cost that client only, as in binary/networking.py
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        s.close()  # SO_LINGER with timeout 0: close() sends RST
        time.sleep(0.3)
        self.assertIsNone(self.proc.poll(), "one client's reset took the whole server down")
        self.assertEqual(self.ping(), b"+PONG\r\n")


if __name__ == "__main__":
    unittest.main()
