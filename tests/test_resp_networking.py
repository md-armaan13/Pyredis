"""Tests for pyredis/resp/networking.py: the poll timeout, timers (active expiry, no idle timeout), keepalive."""

import select
import socket
import threading
import time
import types
import unittest
from unittest import mock

from pyredis.resp import db, networking
from pyredis.resp.networking import MAX_POLL_TIMEOUT_MS, TCP_KEEPALIVE_S, Conn, _enable_keepalive, next_timeout_ms, process_timers
from pyredis.resp.server import run_server
from tests.helpers import free_port


def tcp_pair() -> tuple[socket.socket, socket.socket]:
    lst = socket.socket()
    lst.bind(("127.0.0.1", 0))
    lst.listen(1)
    client = socket.create_connection(lst.getsockname())
    server, _ = lst.accept()
    lst.close()
    return client, server


class FakeClockTestCase(unittest.TestCase):
    NOW = 7_000_000

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.now = self.NOW
        for target in ("pyredis.resp.db.now_ms", "pyredis.resp.networking.now_ms"):
            patcher = mock.patch(target, side_effect=lambda: self.now)
            patcher.start()
            self.addCleanup(patcher.stop)


class TestNextTimeout(FakeClockTestCase):
    """poll() may sleep until the soonest TTL deadline, and forever when there is none."""

    def test_no_timers_sleeps_until_a_socket_is_ready(self):
        self.assertEqual(next_timeout_ms(), -1)

    def test_wakes_at_the_soonest_deadline(self):
        db.db_set(b"later", b"v", 900)
        db.db_set(b"soon", b"v", 250)
        self.assertEqual(next_timeout_ms(), 250)
        self.now += 100
        self.assertEqual(next_timeout_ms(), 150)

    def test_overdue_deadline_means_do_not_sleep(self):
        db.db_set(b"k", b"v", 10)
        self.now += 50
        self.assertEqual(next_timeout_ms(), 0)

    def test_capped_at_what_poll_accepts(self):
        db.db_set(b"k", b"v", 10 * MAX_POLL_TIMEOUT_MS)
        self.assertEqual(next_timeout_ms(), MAX_POLL_TIMEOUT_MS)

    def test_keys_without_a_ttl_do_not_wake_the_loop(self):
        db.db_set(b"k", b"v")
        self.assertEqual(next_timeout_ms(), -1)


class TestProcessTimers(FakeClockTestCase):
    def test_deletes_due_keys(self):
        db.db_set(b"due", b"v", 10)
        db.db_set(b"future", b"v", 1000)
        self.now += 10
        process_timers(select.poll(), {})
        self.assertIsNone(db.g_map.lookup(b"due"))
        self.assertEqual(db.g_map.lookup(b"future"), b"v")

    def test_never_closes_an_idle_connection(self):
        # Redis ships with timeout 0: quiet clients (BLPOP, SUBSCRIBE, replicas) must stay
        client, server = tcp_pair()
        self.addCleanup(client.close)
        self.addCleanup(server.close)
        conn = Conn(server)
        connections = {conn.fd: conn}
        self.now += 3_600_000  # an hour of silence
        process_timers(select.poll(), connections)
        self.assertEqual(connections, {conn.fd: conn})
        self.assertNotEqual(server.fileno(), -1, "the idle connection's socket was closed")


class TestActiveExpiryInARunningServer(unittest.TestCase):
    """The event loop deletes a key when its deadline comes, even if nobody reads it.
    The server runs on a thread in this process so the test can look inside db.g_map."""

    def test_unread_key_is_deleted_on_time(self):
        db.g_map.clear()
        db.g_heap.clear()
        port = free_port()
        threading.Thread(target=run_server, kwargs={"port": port}, daemon=True).start()
        deadline = time.time() + 3
        while True:
            try:
                s = socket.create_connection(("127.0.0.1", port), timeout=2)
                break
            except OSError:
                if time.time() > deadline:
                    raise
                time.sleep(0.02)
        self.addCleanup(s.close)
        s.sendall(b"*5\r\n$3\r\nSET\r\n$5\r\nghost\r\n$1\r\nv\r\n$2\r\nPX\r\n$2\r\n80\r\n")
        self.assertEqual(s.recv(64), b"+OK\r\n")
        self.assertEqual(db.g_map.lookup(b"ghost"), b"v")
        time.sleep(0.25)  # no GET is sent: only the event loop's timers can delete it
        self.assertIsNone(db.g_map.lookup(b"ghost"))
        self.assertEqual(db.g_heap, [])


IDLE_OPT = getattr(socket, "TCP_KEEPIDLE", None) or getattr(socket, "TCP_KEEPALIVE")


def start_server_thread(port: int) -> socket.socket:
    threading.Thread(target=run_server, kwargs={"port": port}, daemon=True).start()
    deadline = time.time() + 3
    while True:
        try:
            return socket.create_connection(("127.0.0.1", port), timeout=2)
        except OSError:
            if time.time() > deadline:
                raise
            time.sleep(0.02)


class TestKeepalive(unittest.TestCase):
    """Dead peers are found like Redis's anetKeepAlive does: idle 300 s, probe every 100 s, 3 probes."""

    def pair(self):
        client, server = tcp_pair()
        self.addCleanup(client.close)
        self.addCleanup(server.close)
        return server

    def settings(self, sock):
        return (
            sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE) != 0,
            sock.getsockopt(socket.IPPROTO_TCP, IDLE_OPT),
            sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL),
            sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT),
        )

    def test_redis_defaults(self):
        sock = self.pair()
        _enable_keepalive(sock)
        self.assertEqual(TCP_KEEPALIVE_S, 300)
        self.assertEqual(self.settings(sock), (True, 300, 100, 3))

    def test_probe_interval_is_a_third_of_the_idle_time(self):
        sock = self.pair()
        _enable_keepalive(sock, 30)
        self.assertEqual(self.settings(sock), (True, 30, 10, 3))

    def test_probe_interval_is_at_least_one_second(self):
        sock = self.pair()
        _enable_keepalive(sock, 2)
        self.assertEqual(self.settings(sock)[2], 1)

    def test_platform_without_the_tcp_options_still_gets_so_keepalive(self):
        # Names that don't exist must be skipped, not raise AttributeError (the macOS crash)
        bare = types.SimpleNamespace(SOL_SOCKET=socket.SOL_SOCKET, SO_KEEPALIVE=socket.SO_KEEPALIVE, IPPROTO_TCP=socket.IPPROTO_TCP)
        sock = self.pair()
        with mock.patch("pyredis.resp.networking.socket", bare):
            _enable_keepalive(sock)
        self.assertNotEqual(sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE), 0)

    def test_linux_spelling_tcp_keepidle_is_used_when_present(self):
        # Pretend to be Linux: TCP_KEEPIDLE exists (mapped to this OS's real option), TCP_KEEPALIVE doesn't
        linux = types.SimpleNamespace(
            SOL_SOCKET=socket.SOL_SOCKET, SO_KEEPALIVE=socket.SO_KEEPALIVE, IPPROTO_TCP=socket.IPPROTO_TCP,
            TCP_KEEPIDLE=IDLE_OPT, TCP_KEEPINTVL=socket.TCP_KEEPINTVL, TCP_KEEPCNT=socket.TCP_KEEPCNT,
        )
        sock = self.pair()
        with mock.patch("pyredis.resp.networking.socket", linux):
            _enable_keepalive(sock, 120)
        self.assertEqual(self.settings(sock), (True, 120, 40, 3))

    def test_every_accepted_client_gets_keepalive(self):
        with mock.patch("pyredis.resp.networking._enable_keepalive", wraps=_enable_keepalive) as spy:
            s = start_server_thread(free_port())
            self.addCleanup(s.close)
            s.sendall(b"*1\r\n$4\r\nPING\r\n")
            self.assertEqual(s.recv(64), b"+PONG\r\n")
        self.assertEqual(spy.call_count, 1)

    def test_a_keepalive_failure_does_not_lose_the_client(self):
        # Redis logs the error and serves the client anyway
        with mock.patch("pyredis.resp.networking._enable_keepalive", side_effect=OSError("not supported")):
            with mock.patch("builtins.print"):
                s = start_server_thread(free_port())
                self.addCleanup(s.close)
                s.sendall(b"*1\r\n$4\r\nPING\r\n")
                self.assertEqual(s.recv(64), b"+PONG\r\n")


if __name__ == "__main__":
    unittest.main()
