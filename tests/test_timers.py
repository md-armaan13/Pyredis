"""Tests for timers: idle connection timeouts and TTL deadlines in next_timeout_ms,
process_timers, and the idle list kept by accept_new_connection and connection_io."""

import os
import select
import socket
import subprocess
import sys
import time
import unittest
from unittest import mock

from pyredis.binary import db, networking
from pyredis.datastructures.dlist import DList
from pyredis.datastructures.heap import heap_parent, heap_update
from pyredis.binary.networking import IDLE_TIMEOUT_MS
from pyredis.utils import now_ms
from tests.helpers import make_conn, quiet, read_reply, req

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TimerTestCase(unittest.TestCase):
    def setUp(self):
        networking.idle_list = DList()  # the list is module-wide; start every test empty
        db.g_map.clear()  # so are the keyspace and its TTL heap
        db.g_heap.clear()
        self.poller = select.poll()
        self.connections = {}
        self.peers = []

    def tearDown(self):
        for conn in list(self.connections.values()):
            conn.con_socket.close()
        for peer in self.peers:
            peer.close()

    def add_conn(self, idle_ms: int):
        """A connection that was last active idle_ms ago, added like accept does."""
        conn, peer = make_conn()
        conn.last_active_ms = now_ms() - idle_ms
        self.poller.register(conn.fd, select.POLLIN)
        self.connections[conn.fd] = conn
        networking.idle_list.push_back(conn)
        self.peers.append(peer)
        return conn, peer

    def add_ttl(self, key: bytes, ttl_ms: int):
        """A key whose TTL timer is due ttl_ms from now."""
        db.db_set(key, b"v")
        node = db.db_lookup_node(key)
        db.entry_set_ttl(node, ttl_ms)
        return node

    def assert_closed(self, conn):
        self.assertEqual(conn.con_socket.fileno(), -1)
        self.assertNotIn(conn, self.connections.values())
        self.assertIs(conn.next, conn)  # detached from the idle list


class TestNextTimeout(TimerTestCase):
    def test_no_connections_waits_forever(self):
        self.assertEqual(networking.next_timeout_ms(), -1)

    def test_counts_down_to_the_deadline(self):
        self.add_conn(idle_ms=1000)
        timeout = networking.next_timeout_ms()
        self.assertTrue(IDLE_TIMEOUT_MS - 1000 - 50 <= timeout <= IDLE_TIMEOUT_MS - 1000, timeout)

    def test_overdue_is_zero_not_negative(self):
        # A negative poll() timeout would mean "wait forever"
        self.add_conn(idle_ms=IDLE_TIMEOUT_MS + 500)
        self.assertEqual(networking.next_timeout_ms(), 0)

    def test_uses_the_oldest_connection(self):
        self.add_conn(idle_ms=4000)
        self.add_conn(idle_ms=0)
        timeout = networking.next_timeout_ms()
        self.assertTrue(IDLE_TIMEOUT_MS - 4000 - 50 <= timeout <= IDLE_TIMEOUT_MS - 4000, timeout)


class TestNextTimeoutWithTTL(TimerTestCase):
    """next_timeout_ms must wake up for whichever comes first: an idle connection or a TTL."""

    def assert_about(self, expected_ms: int):
        timeout = networking.next_timeout_ms()
        self.assertTrue(expected_ms - 50 <= timeout <= expected_ms, timeout)

    def test_ttl_only_no_connections(self):
        # Before lesson 13.8a this returned -1 and the key never expired
        self.add_ttl(b"a", 3000)
        self.assert_about(3000)

    def test_ttl_sooner_than_idle(self):
        self.add_conn(idle_ms=0)  # due in 5000
        self.add_ttl(b"a", 2000)
        self.assert_about(2000)

    def test_idle_sooner_than_ttl(self):
        self.add_conn(idle_ms=1000)  # due in 4000
        self.add_ttl(b"a", 60_000)
        self.assert_about(IDLE_TIMEOUT_MS - 1000)

    def test_uses_the_soonest_ttl(self):
        self.add_ttl(b"a", 9000)
        self.add_ttl(b"b", 1500)
        self.add_ttl(b"c", 4000)
        self.assert_about(1500)

    def test_overdue_ttl_is_zero(self):
        node = self.add_ttl(b"a", 60_000)
        db.g_heap[node.heap_idx].value = now_ms() - 100
        self.add_conn(idle_ms=0)
        self.assertEqual(networking.next_timeout_ms(), 0)

    def test_overdue_idle_with_a_later_ttl_is_zero(self):
        self.add_conn(idle_ms=IDLE_TIMEOUT_MS + 500)
        self.add_ttl(b"a", 60_000)
        self.assertEqual(networking.next_timeout_ms(), 0)

    def test_long_ttl_fits_in_a_poll_timeout(self):
        # poll() takes a C int of milliseconds: anything above 2**31 - 1 (~24.8 days)
        # raises OverflowError and kills the event loop
        self.add_ttl(b"a", 3_000_000_000)  # ~34.7 days, a legitimate TTL
        timeout = networking.next_timeout_ms()
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 2**31 - 1)

    def test_removed_ttl_no_longer_counts(self):
        node = self.add_ttl(b"a", 1000)
        db.entry_set_ttl(node, -1)
        self.assertEqual(networking.next_timeout_ms(), -1)


class TestProcessTimers(TimerTestCase):
    def test_closes_only_overdue_connections(self):
        old1, peer1 = self.add_conn(idle_ms=IDLE_TIMEOUT_MS + 1000)
        old2, _ = self.add_conn(idle_ms=IDLE_TIMEOUT_MS + 10)
        recent, _ = self.add_conn(idle_ms=1000)
        fresh, _ = self.add_conn(idle_ms=0)

        networking.process_timers(self.poller, self.connections)

        self.assert_closed(old1)
        self.assert_closed(old2)
        self.assertEqual(set(self.connections.values()), {recent, fresh})
        self.assertIs(networking.idle_list.front(), recent)
        peer1.settimeout(1)
        self.assertEqual(peer1.recv(10), b"")  # the client sees the connection close

    def test_nothing_overdue_closes_nothing(self):
        conns = [self.add_conn(idle_ms=ms)[0] for ms in (3000, 2000, 0)]
        networking.process_timers(self.poller, self.connections)
        self.assertEqual(list(self.connections.values()), conns)

    def test_all_overdue_closes_all(self):
        conns = [self.add_conn(idle_ms=IDLE_TIMEOUT_MS + ms)[0] for ms in (300, 200, 100)]
        networking.process_timers(self.poller, self.connections)
        for conn in conns:
            self.assert_closed(conn)
        self.assertTrue(networking.idle_list.is_empty())
        self.assertEqual(networking.next_timeout_ms(), -1)

    def test_stops_at_the_first_connection_that_is_not_due(self):
        # The list is sorted by activity, so nothing behind a not-due front can be due.
        # Break that order on purpose: the overdue one behind must be left alone.
        self.add_conn(idle_ms=1000)
        behind, _ = self.add_conn(idle_ms=IDLE_TIMEOUT_MS + 1000)
        networking.process_timers(self.poller, self.connections)
        self.assertIn(behind, self.connections.values())


class TestProcessTimersTTL(TimerTestCase):
    """process_timers must expire keys whose deadline has passed (lesson 13.8b)."""

    LIMIT = 2000  # the book's k_max_works: at most this many keys per call

    def expire_now(self, key: bytes):
        """A key whose deadline is already here."""
        return self.add_ttl(key, 0)

    def run_timers(self):
        networking.process_timers(self.poller, self.connections)

    def assert_heap_ok(self):
        heap = db.g_heap
        for i in range(1, len(heap)):
            self.assertLessEqual(heap[heap_parent(i)].value, heap[i].value)
        for i, item in enumerate(heap):
            self.assertEqual(item.ref.heap_idx, i)
            self.assertIs(db.db_lookup_node(item.ref.key), item.ref, "a timer outlived its key")

    def test_nothing_due_removes_nothing(self):
        self.add_ttl(b"a", 60_000)
        self.add_ttl(b"b", 30_000)
        self.run_timers()
        self.assertIsNotNone(db.db_lookup_node(b"a"))
        self.assertIsNotNone(db.db_lookup_node(b"b"))
        self.assertEqual(len(db.g_heap), 2)

    def test_due_keys_expire_and_others_stay(self):
        self.expire_now(b"old")
        self.add_ttl(b"new", 60_000)
        self.run_timers()
        self.assertIsNone(db.db_get(b"old"))  # reads as missing
        self.assertEqual(db.db_get(b"new"), b"v")
        self.assertEqual([item.ref.key for item in db.g_heap], [b"new"])

    def test_keys_without_a_ttl_are_never_expired(self):
        db.db_set(b"plain", b"v")
        self.expire_now(b"a")
        self.run_timers()
        self.assertEqual(db.db_get(b"plain"), b"v")

    def test_deadline_equal_to_now_is_due(self):
        # The 13.8a boundary: next_timeout_ms returns 0 when deadline <= now,
        # so process_timers must treat deadline == now as due, or the loop spins.
        # The frozen clock is 10 s behind the real one, so code that reads the real
        # clock instead of process_timers' `now` expires "later" too, every time
        frozen = now_ms() - 10_000
        due = self.add_ttl(b"due", 60_000)
        later = self.add_ttl(b"later", 60_000)
        db.g_heap[due.heap_idx].value = frozen
        db.g_heap[later.heap_idx].value = frozen + 1
        with mock.patch("pyredis.binary.networking.now_ms", return_value=frozen):
            self.run_timers()
        self.assertIsNone(db.db_lookup_node(b"due"))
        self.assertIsNotNone(db.db_lookup_node(b"later"))

    def test_removes_at_most_the_limit_per_call(self):
        for i in range(self.LIMIT + 500):
            self.expire_now(b"k%d" % i)
        self.run_timers()
        self.assertEqual(len(db.g_heap), 500)
        self.assertEqual(db.g_map.size(), 500)
        self.assert_heap_ok()
        self.assertEqual(networking.next_timeout_ms(), 0)  # backlog left: don't sleep
        self.run_timers()
        self.assertEqual(db.g_heap, [])
        self.assertEqual(db.g_map.size(), 0)

    def test_no_backlog_means_the_loop_can_sleep_again(self):
        # Before 13.8b an overdue root was never removed, so this was 0 forever (busy-spin)
        self.expire_now(b"a")
        self.run_timers()
        self.assertEqual(networking.next_timeout_ms(), -1)

    def test_idle_connections_and_ttls_in_one_call(self):
        conn, _ = self.add_conn(idle_ms=IDLE_TIMEOUT_MS + 500)
        self.expire_now(b"a")
        self.run_timers()
        self.assert_closed(conn)
        self.assertIsNone(db.db_lookup_node(b"a"))

    def test_mixed_deadlines_leave_a_consistent_heap(self):
        for i in range(200):
            node = self.add_ttl(b"k%d" % i, 60_000)
            if i % 3 == 0:
                db.g_heap[node.heap_idx].value = now_ms() - i
                heap_update(db.g_heap, node.heap_idx)
        self.run_timers()
        self.assertEqual(len(db.g_heap), 200 - 67)
        self.assert_heap_ok()


class TestIdleListUpkeep(TimerTestCase):
    def test_activity_moves_connection_to_the_back(self):
        a, peer_a = self.add_conn(idle_ms=3000)
        b, _ = self.add_conn(idle_ms=2000)
        peer_a.sendall(req(b"get", b"k"))
        quiet(networking.connection_io, a, select.POLLIN, self.poller, self.connections)
        self.assertIs(networking.idle_list.front(), b)
        self.assertGreaterEqual(a.last_active_ms, now_ms() - 50)
        self.assertEqual(read_reply(peer_a), ("nil",))

    def test_closed_connection_leaves_the_list(self):
        a, peer_a = self.add_conn(idle_ms=0)
        peer_a.close()
        quiet(networking.connection_io, a, select.POLLIN, self.poller, self.connections)
        self.assert_closed(a)
        self.assertTrue(networking.idle_list.is_empty())

    def test_accept_adds_new_connection_to_the_back(self):
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(4)
        server.setblocking(False)
        try:
            self.add_conn(idle_ms=100)
            client = socket.create_connection(server.getsockname())
            self.peers.append(client)
            time.sleep(0.05)
            networking.accept_new_connection(server, self.poller, self.connections)
            newest = networking.idle_list.head.prev
            self.assertIn(newest, self.connections.values())
            self.assertEqual(newest.con_socket.getpeername(), client.getsockname())
        finally:
            server.close()


class TestIdleTimeoutServer(unittest.TestCase):
    """A real server with a short timeout, so the test doesn't wait 5 seconds."""

    TIMEOUT_MS = 300

    @classmethod
    def setUpClass(cls):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        cls.port = s.getsockname()[1]
        s.close()
        code = (
            "from pyredis.binary import networking\n"
            f"networking.IDLE_TIMEOUT_MS = {cls.TIMEOUT_MS}\n"
            "from pyredis.binary.server import run_server\n"
            f"run_server(port={cls.port})\n"
        )
        cls.proc = subprocess.Popen(
            [sys.executable, "-c", code], cwd=ROOT,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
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

    def client(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def test_idle_client_is_closed(self):
        s = self.client()
        start = time.time()
        self.assertEqual(s.recv(10), b"")
        self.assertLess(time.time() - start, 2)

    def test_active_client_stays_open(self):
        # Talk every half-timeout for 4 timeouts in total
        s = self.client()
        for i in range(8):
            s.sendall(req(b"set", b"timer-k", b"%d" % i))
            self.assertEqual(read_reply(s), ("str", b"OK"))
            time.sleep(self.TIMEOUT_MS / 2000)
        s.sendall(req(b"get", b"timer-k"))
        self.assertEqual(read_reply(s), ("str", b"7"))

    def test_many_idle_clients_are_all_closed(self):
        clients = [self.client() for _ in range(30)]
        for s in clients:
            self.assertEqual(s.recv(10), b"")
        self.assertIsNone(self.proc.poll())  # server still running


if __name__ == "__main__":
    unittest.main()
