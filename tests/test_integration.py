"""Integration tests: start the real server in a subprocess and talk to it over TCP."""

import os
import socket
import struct
import subprocess
import sys
import time
import unittest

from pyredis.binary.protocol import MAX_MSG_SIZE
from tests.helpers import BAD_REQ, NIL, OK, UNKNOWN, frame, read_reply, req


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class TestServerIntegration(unittest.TestCase):
    # g_map lives for the whole server process, so each test uses its own keys

    @classmethod
    def setUpClass(cls):
        cls.port = free_port()
        cls.proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                f"from pyredis.binary.server import run_server; run_server(port={cls.port})",
            ],
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", cls.port), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.05)
        cls.proc.kill()
        raise RuntimeError("server did not start")

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait(timeout=5)
        cls.proc.stderr.close()

    def setUp(self):
        self.socks = []

    def tearDown(self):
        for s in self.socks:
            s.close()
        # Every test must leave the server running
        time.sleep(0.05)
        if self.proc.poll() is not None:
            self.fail("server process died: " + self.proc.stderr.read().decode())

    def client(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.socks.append(s)
        return s

    def call(self, s, *args) -> tuple:
        s.sendall(req(*args))
        return read_reply(s)

    def assert_closed_by_server(self, s):
        s.settimeout(3)
        try:
            self.assertEqual(s.recv(100), b"")
        except ConnectionResetError:
            pass  # also counts as closed

    def test_set_get_del(self):
        s = self.client()
        self.assertEqual(self.call(s, b"set", b"sgd", b"v"), OK)
        self.assertEqual(self.call(s, b"get", b"sgd"), ("str", b"v"))
        self.assertEqual(self.call(s, b"del", b"sgd"), ("int", 1))
        self.assertEqual(self.call(s, b"get", b"sgd"), NIL)

    def test_del_twice(self):
        # Used to crash the whole server (cmd[6] IndexError)
        s = self.client()
        self.call(s, b"set", b"twice", b"v")
        self.assertEqual(self.call(s, b"del", b"twice"), ("int", 1))
        self.assertEqual(self.call(s, b"del", b"twice"), ("int", 0))

    def test_data_shared_across_connections(self):
        a, b = self.client(), self.client()
        self.call(a, b"set", b"shared", b"from-a")
        self.assertEqual(self.call(b, b"get", b"shared"), ("str", b"from-a"))

    def test_binary_key_and_value(self):
        s = self.client()
        key, value = b"\x00\xffkey", bytes(range(256))
        self.call(s, b"set", key, value)
        self.assertEqual(self.call(s, b"get", key), ("str", value))

    def test_errors_keep_connection_open(self):
        s = self.client()
        self.assertEqual(self.call(s, b"foo"), UNKNOWN)
        s.sendall(frame(b"Hello, server!"))
        self.assertEqual(read_reply(s), BAD_REQ)
        self.assertEqual(self.call(s, b"get", b"errs-nope"), NIL)

    def test_message_split_3_then_rest(self):
        s = self.client()
        data = req(b"set", b"split", b"v")
        s.sendall(data[:3])
        time.sleep(0.1)
        s.sendall(data[3:])
        self.assertEqual(read_reply(s), OK)

    def test_one_byte_at_a_time(self):
        s = self.client()
        for b in req(b"get", b"slow-nope"):
            s.sendall(bytes([b]))
            time.sleep(0.005)
        self.assertEqual(read_reply(s), NIL)

    def test_pipelined_requests(self):
        s = self.client()
        s.sendall(b"".join(req(b"set", b"pipe%d" % i, b"%d" % i) for i in range(100)))
        for _ in range(100):
            self.assertEqual(read_reply(s), OK)
        s.sendall(b"".join(req(b"get", b"pipe%d" % i) for i in range(100)))
        for i in range(100):
            self.assertEqual(read_reply(s), ("str", b"%d" % i))

    def test_complete_then_partial_still_gets_reply(self):
        s = self.client()
        second = req(b"get", b"cp")
        s.sendall(req(b"set", b"cp", b"v") + second[:6])
        self.assertEqual(read_reply(s), OK)
        s.sendall(second[6:])
        self.assertEqual(read_reply(s), ("str", b"v"))

    def test_max_size_request(self):
        s = self.client()
        value = b"x" * (MAX_MSG_SIZE - 4 - 7 - 7 - 4)  # key "big" is 3 bytes
        self.assertEqual(self.call(s, b"set", b"big", value), OK)
        self.assertEqual(self.call(s, b"get", b"big"), ("str", value))

    def test_oversized_message_closes_connection(self):
        s = self.client()
        s.sendall(struct.pack("<I", MAX_MSG_SIZE + 1))
        self.assert_closed_by_server(s)

    def test_half_closed_client_is_closed_without_reply(self):
        s = self.client()
        s.sendall(req(b"get", b"half-nope"))
        s.shutdown(socket.SHUT_WR)
        # EOF means the client is gone: server closes without processing leftover requests
        self.assert_closed_by_server(s)

    def test_slow_client_does_not_block_others(self):
        slow = self.client()
        data = req(b"get", b"slow")
        slow.sendall(data[:5])  # stuck mid-message
        fast = self.client()
        self.assertEqual(self.call(fast, b"set", b"slow", b"v"), OK)
        slow.sendall(data[5:])
        self.assertEqual(read_reply(slow), ("str", b"v"))

    def test_many_concurrent_clients(self):
        clients = [self.client() for _ in range(50)]
        for i, s in enumerate(clients):
            s.sendall(req(b"set", b"client%d" % i, b"%d" % i))
        for s in clients:
            self.assertEqual(read_reply(s), OK)
        for i, s in enumerate(clients):
            self.assertEqual(self.call(s, b"get", b"client%d" % i), ("str", b"%d" % i))

    def test_client_disconnect_mid_message(self):
        s = self.client()
        s.sendall(req(b"set", b"never", b"finished")[:7])
        s.close()
        # server must still work for others
        self.assertEqual(self.call(self.client(), b"get", b"never"), NIL)

    def test_client_reset_does_not_kill_server(self):
        for _ in range(10):
            s = self.client()
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            s.sendall(req(b"get", b"bye"))
            s.close()  # linger 0 -> RST instead of FIN
        self.assertEqual(self.call(self.client(), b"get", b"bye"), NIL)

    def test_client_that_never_reads_replies(self):
        s = self.client()
        s.sendall(b"".join(req(b"get", b"x") for _ in range(1000)))
        s.close()
        self.assertEqual(self.call(self.client(), b"get", b"x"), NIL)

    def test_keys(self):
        # Other tests share this server, so check only for this test's keys
        s = self.client()
        self.call(s, b"set", b"keys-a", b"v")
        self.call(s, b"set", b"keys-b", b"v")
        self.call(s, b"del", b"keys-a")
        kind, items = self.call(s, b"keys")
        self.assertEqual(kind, "arr")
        found = {item[1] for item in items}
        self.assertIn(b"keys-b", found)
        self.assertNotIn(b"keys-a", found)


if __name__ == "__main__":
    unittest.main()


class TestTTLServer(unittest.TestCase):
    """TTLs end to end (lessons 13.8-13.9). Its own server, so a crash here can't
    take the other integration tests down with it."""

    def setUp(self):
        self.port = free_port()
        self.proc = subprocess.Popen(
            [sys.executable, "-c", f"from pyredis.binary.server import run_server; run_server(port={self.port})"],
            cwd=ROOT,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        self.addCleanup(self.stop_server)
        deadline = time.time() + 5
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.05)
        self.fail("server did not start")

    def stop_server(self):
        if self.proc.poll() is None:
            self.proc.terminate()
        self.proc.wait(timeout=5)
        self.proc.stderr.close()

    def client(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def call(self, s, *args) -> tuple:
        s.sendall(req(*args))
        return read_reply(s)

    def assert_server_alive(self):
        time.sleep(0.2)
        if self.proc.poll() is not None:
            self.fail("server process died: " + self.proc.stderr.read().decode().strip().splitlines()[-1])

    def test_key_expires_on_its_own(self):
        c = self.client()
        self.assertEqual(self.call(c, b"set", b"k", b"v"), OK)
        self.assertEqual(self.call(c, b"pexpire", b"k", b"100"), ("int", 1))
        self.assertEqual(self.call(c, b"get", b"k"), ("str", b"v"))
        time.sleep(0.3)
        self.assertEqual(self.call(c, b"get", b"k"), NIL)

    def test_key_expires_with_no_client_connected(self):
        # The 13.8a case: with no connections, poll() must still wake up for the TTL
        c = self.client()
        self.call(c, b"set", b"k", b"v")
        self.call(c, b"pexpire", b"k", b"100")
        c.close()
        time.sleep(0.3)
        self.assertEqual(self.call(self.client(), b"get", b"k"), NIL)

    def test_pttl_counts_down_then_the_key_is_gone(self):
        c = self.client()
        self.assertEqual(self.call(c, b"pttl", b"k"), ("int", -2))
        self.call(c, b"set", b"k", b"v")
        self.assertEqual(self.call(c, b"pttl", b"k"), ("int", -1))
        self.call(c, b"pexpire", b"k", b"400")
        kind, first = self.call(c, b"pttl", b"k")
        self.assertEqual(kind, "int")
        self.assertTrue(300 <= first <= 400, first)
        time.sleep(0.15)
        _, later = self.call(c, b"pttl", b"k")
        self.assertTrue(0 <= later < first, (first, later))
        time.sleep(0.4)
        self.assertEqual(self.call(c, b"pttl", b"k"), ("int", -2))

    def test_long_ttl_does_not_crash_the_server(self):
        c = self.client()
        self.call(c, b"set", b"k", b"v")
        self.assertEqual(self.call(c, b"pexpire", b"k", b"3000000000"), ("int", 1))
        c.close()  # now the 34.7-day TTL is the only timer, so it decides poll()'s timeout
        self.assert_server_alive()
        self.assertEqual(self.call(self.client(), b"get", b"k"), ("str", b"v"))
