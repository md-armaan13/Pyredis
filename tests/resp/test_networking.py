"""Tests for pyredis/resp/networking.py: the poll timeout, timers (active expiry, no idle timeout), keepalive."""

import io
import os
import select
import socket
import subprocess
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

from pyredis.resp import db, networking, rdb
from pyredis.resp.client import (
    REPL_ONLINE,
    REPL_SEND_BULK,
    REPL_WAIT_BGSAVE_END,
    REPL_WAIT_BGSAVE_START,
    STATE_READ,
    STATE_WRITE,
    Client,
)
from pyredis.resp.commands.table import COMMANDS
from pyredis.resp.networking import (
    CHILD_CHECK_INTERVAL_MS,
    MAX_POLL_TIMEOUT_MS,
    TCP_KEEPALIVE_S,
    _enable_keepalive,
    next_timeout_ms,
    process_timers,
)
from pyredis.resp.state import ServerState, server_state
from tests.helpers import ROOT, free_port, wait_for_port
from tests.resp.helpers import fresh_server_state, resp_server_thread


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
        # These tests are about TTL deadlines: a fresh server_state with no save points, no
        # pending changes and no replicas left by other tests that could make the timers act
        fresh_server_state(self, save_params=[])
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


class TestNextTimeoutWithABackgroundSave(FakeClockTestCase):
    """While a BGSAVE child runs, the loop wakes at least every 100 ms (Redis's hz 10) to see
    whether it has finished, whatever the TTL deadlines say. Without a child, nothing changes."""

    def setUp(self):
        super().setUp()
        self.enterContext(mock.patch.object(server_state, "child_pid", 12345))

    def test_the_interval_is_redis_hz_10(self):
        self.assertEqual(CHILD_CHECK_INTERVAL_MS, 100)

    def test_no_deadline(self):
        # "Forever" (-1) must become 100, not stay -1: min(-1, 100) would be -1
        self.assertEqual(next_timeout_ms(), 100)

    def test_a_distant_deadline(self):
        db.db_set(b"k", b"v", 3_600_000)
        self.assertEqual(next_timeout_ms(), 100)

    def test_a_deadline_sooner_than_the_interval(self):
        db.db_set(b"k", b"v", 40)
        self.assertEqual(next_timeout_ms(), 40)

    def test_an_overdue_deadline(self):
        db.db_set(b"k", b"v", 10)
        self.now += 50
        self.assertEqual(next_timeout_ms(), 0)

    def test_once_the_child_is_gone_the_deadline_rules_again(self):
        db.db_set(b"k", b"v", 3_600_000)
        server_state.child_pid = None
        self.assertEqual(next_timeout_ms(), 3_600_000)


class TestNextTimeoutWithSavePoints(FakeClockTestCase):
    """The loop wakes when a save point falls due, and not before; with nothing that could fall
    due without more writes, it sleeps as before."""

    def setUp(self):
        super().setUp()
        self.unix = 1_800_000_000.25
        self.enterContext(mock.patch("pyredis.resp.rdb._unix_now", side_effect=lambda: self.unix))
        self.enterContext(mock.patch.object(server_state, "lastsave", 1_800_000_000))
        self.enterContext(mock.patch.object(server_state, "lastbgsave_ok", True))
        self.enterContext(mock.patch.object(server_state, "child_pid", None))
        server_state.save_params = [(60, 1), (5, 100)]

    def test_not_enough_changes_means_no_wake_up(self):
        self.assertEqual(next_timeout_ms(), -1)

    def test_wakes_when_the_point_falls_due(self):
        server_state.dirty = 1
        # due at lastsave + 60 + 1 = second ...061; now is ...000.25
        self.assertEqual(next_timeout_ms(), 60_750)

    def test_the_soonest_reachable_point_wins(self):
        server_state.dirty = 100
        self.assertEqual(next_timeout_ms(), 5_750)

    def test_a_sooner_ttl_deadline_still_wins(self):
        server_state.dirty = 1
        db.db_set(b"k", b"v", 40)
        self.assertEqual(next_timeout_ms(), 40)

    def test_overdue_means_do_not_sleep(self):
        server_state.dirty = 1
        self.unix += 120
        self.assertEqual(next_timeout_ms(), 0)

    def test_while_a_child_runs_the_child_check_rules(self):
        server_state.dirty = 100
        server_state.child_pid = 4242
        self.assertEqual(next_timeout_ms(), CHILD_CHECK_INTERVAL_MS)


class TestProcessTimers(FakeClockTestCase):
    def test_deletes_due_keys(self):
        db.db_set(b"due", b"v", 10)
        db.db_set(b"future", b"v", 1000)
        self.now += 10
        process_timers(select.poll(), {})
        self.assertIsNone(db.g_map.lookup(b"due"))
        self.assertEqual(db.g_map.lookup(b"future"), b"v")

    def test_checks_on_the_background_save_every_pass(self):
        with mock.patch("pyredis.resp.networking.rdb_check_child") as check:
            process_timers(select.poll(), {})
            process_timers(select.poll(), {})
        self.assertEqual(check.call_count, 2)

    def test_checks_the_save_points_after_the_child(self):
        # A save that just finished must be noticed before deciding whether to start another;
        # replicas waiting for a file come before the save points, which would take the slot
        calls = []
        with mock.patch("pyredis.resp.networking.rdb_check_child", side_effect=lambda: calls.append("check") or False), \
             mock.patch("pyredis.resp.networking.replication_start_pending_fork", side_effect=lambda: calls.append("replicas") or []), \
             mock.patch("pyredis.resp.networking.rdb_cron", side_effect=lambda: calls.append("cron")):
            process_timers(select.poll(), {})
        self.assertEqual(calls, ["check", "replicas", "cron"])

    def test_a_finished_save_arms_the_replicas_that_got_a_header(self):
        # The header was put in wbuf outside the client's own IO: the timer must switch it to
        # writing, or poll would never report it writable and the header would stay put
        client, server = tcp_pair()
        self.addCleanup(client.close)
        self.addCleanup(server.close)
        replica = Client(server)
        replica.wbuf += b"$56\r\n"
        poller = select.poll()
        poller.register(replica.fd, select.POLLIN)
        with mock.patch("pyredis.resp.networking.rdb_check_child", return_value=True), \
             mock.patch("pyredis.resp.networking.replication_bgsave_done", return_value=([replica], [])):
            process_timers(poller, {replica.fd: replica})
        self.assertEqual(replica.state, STATE_WRITE)
        self.assertIn((replica.fd, select.POLLOUT), poller.poll(100))

    def test_replicas_that_failed_are_closed_by_the_timer(self):
        # Idle replicas get no poll event, so STATE_DELETE alone would never be acted on
        client, server = tcp_pair()
        self.addCleanup(client.close)
        failed = Client(server)
        failed.repl_state = REPL_WAIT_BGSAVE_END
        server_state.replicas.append(failed)
        poller = select.poll()
        poller.register(failed.fd, select.POLLIN)
        connections = {failed.fd: failed}
        with mock.patch("pyredis.resp.networking.rdb_check_child", return_value=True), \
             mock.patch("pyredis.resp.networking.replication_bgsave_done", return_value=([], [failed])), \
             mock.patch("builtins.print"):
            process_timers(poller, connections)
        self.assertEqual((connections, server_state.replicas), ({}, []))
        client.settimeout(1)
        self.assertEqual(client.recv(10), b"", "the replica's connection should be closed")

    def test_a_failed_save_closes_only_the_replica_waiting_for_it(self):
        # End to end through the timer: online replicas stay connected
        server_state.lastbgsave_ok = False
        poller, connections, peers = select.poll(), {}, []
        for state in (REPL_ONLINE, REPL_ONLINE, REPL_WAIT_BGSAVE_END):
            client, server = tcp_pair()
            self.addCleanup(client.close)
            self.addCleanup(server.close)
            c = Client(server)
            c.repl_state = state
            server_state.replicas.append(c)
            connections[c.fd] = c
            poller.register(c.fd, select.POLLIN)
            peers.append(c)
        with mock.patch("pyredis.resp.networking.rdb_check_child", return_value=True), mock.patch("builtins.print"):
            process_timers(poller, connections)
        self.assertEqual(server_state.replicas, peers[:2])
        self.assertEqual(set(connections), {peers[0].fd, peers[1].fd})

    def test_replicas_a_failed_fork_hands_back_are_closed_by_the_timer(self):
        client, server = tcp_pair()
        self.addCleanup(client.close)
        waiting = Client(server)
        waiting.repl_state = REPL_WAIT_BGSAVE_START
        server_state.replicas.append(waiting)
        poller = select.poll()
        poller.register(waiting.fd, select.POLLIN)
        connections = {waiting.fd: waiting}
        with mock.patch("pyredis.resp.networking.rdb_check_child", return_value=False), \
             mock.patch("pyredis.resp.networking.replication_start_pending_fork", return_value=[waiting]), \
             mock.patch("builtins.print"):
            process_timers(poller, connections)
        self.assertEqual((connections, server_state.replicas), ({}, []))

    def test_no_finished_save_means_no_replica_is_touched(self):
        with mock.patch("pyredis.resp.networking.rdb_check_child", return_value=False), \
             mock.patch("pyredis.resp.networking.replication_bgsave_done") as done:
            process_timers(select.poll(), {})
        done.assert_not_called()

    def test_replicas_given_bytes_are_armed_once_per_pass(self):
        # Writes fed to a replica by another client's command: nothing else would ask poll for
        # POLLOUT on that replica (Redis's handleClientsWithPendingWrites)
        poller, conns = select.poll(), {}
        def replica(state, wbuf=b""):
            client, server = tcp_pair()
            self.addCleanup(client.close)
            self.addCleanup(server.close)
            c = Client(server)
            c.repl_state, c.state = REPL_ONLINE, state
            c.wbuf += wbuf
            server_state.replicas.append(c)
            poller.register(c.fd, select.POLLIN)
            conns[c.fd] = c
            return c
        waiting = replica(STATE_READ, b"*1\r\n$4\r\nPING\r\n")
        idle = replica(STATE_READ)
        busy = replica(STATE_WRITE, b"x")
        with mock.patch("pyredis.resp.networking.rdb_check_child", return_value=False):
            process_timers(poller, conns)
        self.assertEqual((waiting.state, idle.state, busy.state), (STATE_WRITE, STATE_READ, STATE_WRITE))
        self.assertIn((waiting.fd, select.POLLOUT), poller.poll(100))

    def test_never_closes_an_idle_connection(self):
        # Redis ships with timeout 0: quiet clients (BLPOP, SUBSCRIBE, replicas) must stay
        client, server = tcp_pair()
        self.addCleanup(client.close)
        self.addCleanup(server.close)
        conn = Client(server)
        connections = {conn.fd: conn}
        self.now += 3_600_000  # an hour of silence
        process_timers(select.poll(), connections)
        self.assertEqual(connections, {conn.fd: conn})
        self.assertNotEqual(server.fileno(), -1, "the idle connection's socket was closed")


def resp_cmd(*words: bytes) -> bytes:
    return b"*%d\r\n" % len(words) + b"".join(b"$%d\r\n%s\r\n" % (len(w), w) for w in words)


class TestWaitBlocking(FakeClockTestCase):
    """WAIT step 4 (stage NA2). A WAIT not yet satisfied parks its client with no reply (Redis's
    blockForReplication); at the end of the pass the master sends REPLCONF GETACK * once; each
    pass, a waiting client is released when enough replicas have acked its last write, or at its
    deadline, with the count at that moment (processClientsWaitingReplicas). Timeout 0: no
    deadline. A parked client runs none of its pipelined requests until it is answered."""

    GETACK = resp_cmd(b"REPLCONF", b"GETACK", b"*")

    def setUp(self):
        super().setUp()
        patcher = mock.patch("pyredis.resp.commands.handlers.now_ms", side_effect=lambda: self.now)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.poller = select.poll()
        self.replica = self.conn()
        self.replica.repl_state = REPL_ONLINE
        server_state.replicas.append(self.replica)

    def conn(self) -> Client:
        client, server = tcp_pair()
        self.addCleanup(client.close)
        self.addCleanup(server.close)
        c = Client(server)
        self.poller.register(c.fd, select.POLLIN)
        return c

    def send(self, c: Client, *requests: tuple[bytes, ...]) -> None:
        # As if the bytes had just arrived: run them the way the event loop does
        c.rbuf += b"".join(resp_cmd(*r) for r in requests)
        networking.process_read_buffer(c)

    def sent(self, c: Client) -> bytes:
        out = bytes(c.wbuf)
        c.wbuf.clear()
        return out

    def ack(self, offset: int) -> None:
        self.send(self.replica, (b"REPLCONF", b"ACK", b"%d" % offset))

    def parked(self, timeout: bytes = b"500") -> Client:
        # A client whose SET foo 123 (31 bytes of stream) no replica has acked, then WAIT 1
        c = self.conn()
        self.send(c, (b"SET", b"foo", b"123"), (b"WAIT", b"1", timeout))
        self.assertEqual(self.sent(c), b"+OK\r\n")
        return c

    def test_a_write_not_yet_acked_parks_the_client_with_no_reply(self):
        c = self.parked()
        self.assertTrue(c.blocked)
        self.assertEqual(server_state.waiting_clients, [c])
        self.assertTrue(server_state.get_ack_pending)

    def test_enough_acks_already_means_no_parking_and_no_getack(self):
        c = self.conn()
        self.send(c, (b"WAIT", b"1", b"500"))  # no writes: woff 0, and the replica is at 0
        self.assertEqual(self.sent(c), b":1\r\n")
        self.assertEqual((server_state.waiting_clients, server_state.get_ack_pending), ([], False))

    def test_one_getack_per_pass_however_many_clients_wait(self):
        self.parked(), self.parked()
        self.replica.wbuf.clear()
        process_timers(self.poller, {})
        self.assertEqual(bytes(self.replica.wbuf), self.GETACK)
        self.assertFalse(server_state.get_ack_pending)
        self.assertEqual(server_state.master_repl_offset, 31 + 31 + 37, "the GETACK is part of the stream")
        self.replica.wbuf.clear()
        process_timers(self.poller, {})
        self.assertEqual(bytes(self.replica.wbuf), b"", "one GETACK per WAIT that blocked, not per pass")

    def test_an_ack_releases_the_client_with_the_count_once(self):
        c = self.parked()
        process_timers(self.poller, {})
        self.ack(31)  # the replica's offset before the GETACK: exactly c.woff
        process_timers(self.poller, {})
        self.assertEqual(self.sent(c), b":1\r\n")
        self.assertEqual((c.blocked, server_state.waiting_clients, c.state), (False, [], STATE_WRITE))
        process_timers(self.poller, {})
        self.assertEqual(self.sent(c), b"", "answered once")

    def test_an_ack_short_of_the_write_does_not_count(self):
        c = self.parked()
        process_timers(self.poller, {})
        self.ack(30)
        process_timers(self.poller, {})
        self.assertEqual(self.sent(c), b"")
        self.assertTrue(c.blocked)

    def test_the_deadline_releases_it_with_the_count_at_that_moment(self):
        c = self.parked()
        self.now += 499
        process_timers(self.poller, {})
        self.assertEqual(self.sent(c), b"")
        self.now += 1
        process_timers(self.poller, {})
        self.assertEqual(self.sent(c), b":0\r\n")
        self.assertEqual(server_state.waiting_clients, [])

    def test_timeout_zero_waits_for_ever(self):
        # Redis turns a timeout into a deadline only if it is above 0 (getTimeoutFromObjectOrReply)
        c = self.parked(timeout=b"0")
        self.assertIsNone(c.wait_deadline)
        self.now += 10**9
        process_timers(self.poller, {})
        self.assertEqual(self.sent(c), b"")
        self.ack(31)
        process_timers(self.poller, {})
        self.assertEqual(self.sent(c), b":1\r\n")

    def test_pipelined_requests_wait_behind_it(self):
        # Replies keep the requests' order, and the WAIT's target stays put while it waits
        c = self.conn()
        self.send(c, (b"SET", b"foo", b"123"), (b"WAIT", b"1", b"500"), (b"PING",), (b"SET", b"b", b"2"))
        self.assertEqual(self.sent(c), b"+OK\r\n")
        self.assertEqual((c.woff, bytes(c.rbuf)), (31, resp_cmd(b"PING") + resp_cmd(b"SET", b"b", b"2")))
        process_timers(self.poller, {})
        self.ack(31)
        process_timers(self.poller, {})
        networking.process_read_buffer(c)  # what the event loop does once wbuf has drained
        self.assertEqual(self.sent(c), b":1\r\n+PONG\r\n+OK\r\n")

    def test_poll_wakes_at_the_earliest_wait_deadline(self):
        db.db_set(b"k", b"v", 10_000)
        self.parked()
        self.assertEqual(next_timeout_ms(), 500)
        self.now += 200
        self.assertEqual(next_timeout_ms(), 300)

    def test_an_overdue_deadline_means_do_not_sleep(self):
        # poll() takes a negative timeout as "for ever"
        self.parked()
        self.now += 600
        self.assertEqual(next_timeout_ms(), 0)

    def test_waiting_for_ever_does_not_wake_the_loop(self):
        self.parked(timeout=b"0")
        self.assertEqual(next_timeout_ms(), -1)

    def test_a_client_that_leaves_while_waiting_is_forgotten(self):
        c = self.parked()
        networking.close_conn(c, self.poller, {c.fd: c})
        self.assertEqual(server_state.waiting_clients, [])

    def test_get_ack_pending_is_reset_by_fresh_server_state(self):
        # fresh_server_state resets the dataclass's fields only: a plain class attribute would
        # carry one test's pending GETACK into the next
        self.assertIn("get_ack_pending", vars(ServerState()))


class TestPeriodicAck(FakeClockTestCase):
    """A replica sends REPLCONF ACK <offset> to its master once a second without being asked
    (Redis's replicationCron -> replicationSendAck): a Redis master drops a replica whose last
    ACK is older than repl-timeout, and a periodic ACK can answer a WAIT there. The first one
    comes a second after the link joins the loop, so a GETACK right after the handshake (the
    tester's) gets its reply alone."""

    ACK_0 = resp_cmd(b"REPLCONF", b"ACK", b"0")

    def setUp(self):
        super().setUp()
        self.enterContext(mock.patch("builtins.print"))
        self.master_end, self.replica_end = tcp_pair()
        self.addCleanup(self.master_end.close)
        self.addCleanup(self.replica_end.close)
        self.poller, self.connections = select.poll(), {}
        self.link = networking.add_master_link(self.replica_end, self.poller, self.connections)

    def sent(self) -> bytes:
        out = bytes(self.link.wbuf)
        self.link.wbuf.clear()
        self.link.state = STATE_READ
        return out

    def test_the_first_ack_comes_a_second_after_the_link(self):
        process_timers(self.poller, self.connections)
        self.now += 999
        process_timers(self.poller, self.connections)
        self.assertEqual(self.sent(), b"")
        self.now += 1
        process_timers(self.poller, self.connections)
        self.assertEqual(bytes(self.link.wbuf), self.ACK_0)
        self.assertEqual(self.link.state, STATE_WRITE)
        self.assertIn((self.link.fd, select.POLLOUT), self.poller.poll(100))

    def test_then_once_a_second(self):
        self.now += 1000
        process_timers(self.poller, self.connections)
        self.assertEqual(self.sent(), self.ACK_0)
        self.now += 999
        process_timers(self.poller, self.connections)
        self.assertEqual(self.sent(), b"")
        self.now += 1
        process_timers(self.poller, self.connections)
        self.assertEqual(self.sent(), self.ACK_0)

    def test_it_reports_the_bytes_processed_so_far(self):
        # master_repl_offset on a replica: every command processed from the master, added
        # after the command ran (process_read_buffer)
        self.link.rbuf += resp_cmd(b"PING") + resp_cmd(b"SET", b"foo", b"1") + b"*3\r\n$3\r\nSET"  # the last one half here
        networking.process_read_buffer(self.link)
        self.now += 1000
        process_timers(self.poller, self.connections)
        self.assertEqual(self.sent(), resp_cmd(b"REPLCONF", b"ACK", b"%d" % (14 + 29)))

    def test_poll_wakes_for_it(self):
        self.assertEqual(next_timeout_ms(), 1000)
        self.now += 400
        self.assertEqual(next_timeout_ms(), 600)
        self.now += 700
        self.assertEqual(next_timeout_ms(), 0, "overdue: don't sleep")

    def test_it_stops_when_the_link_closes(self):
        networking.close_conn(self.link, self.poller, self.connections)
        self.assertIsNone(server_state.repl_next_ack_ms)
        self.assertEqual(next_timeout_ms(), -1)
        self.now += 5000
        process_timers(self.poller, self.connections)  # nothing to send it on, nothing raised

    def test_a_master_sends_none(self):
        fresh_server_state(self, save_params=[])
        self.assertEqual(next_timeout_ms(), -1)
        self.now += 5000
        process_timers(self.poller, self.connections)
        self.assertEqual(bytes(self.link.wbuf), b"")


class TestSendingTheRdbFile(unittest.TestCase):
    """Disk mode, lesson 3, in flush_buffer: once a replica's wbuf has drained, the next piece
    of its file goes in and it stays writable, one piece per writable event, so other clients
    are served in between. The bytes on the wire: the header, then exactly the file."""

    def setUp(self):
        fresh_server_state(self)
        self.enterContext(mock.patch("builtins.print"))
        self.client, server = tcp_pair()
        self.addCleanup(self.client.close)
        self.addCleanup(server.close)
        server.setblocking(False)
        self.replica = Client(server)
        self.replica.state = STATE_WRITE
        self.replica.repl_state = REPL_SEND_BULK
        self.content = os.urandom(50_000)
        self.replica.repl_file = io.BytesIO(self.content)
        self.replica.wbuf += b"$%d\r\n" % len(self.content)
        server_state.replicas.append(self.replica)

    def received(self, n: int) -> bytes:
        self.client.settimeout(2)
        out = b""
        while len(out) < n:
            out += self.client.recv(n - len(out))
        return out

    def test_the_header_then_exactly_the_file_then_online(self):
        calls = 0
        while self.replica.state == STATE_WRITE:
            networking.flush_buffer(self.replica)
            calls += 1
            self.assertLessEqual(len(self.replica.wbuf), 16 * 1024, "more than one piece in memory")
        header = b"$50000\r\n"
        self.assertEqual(self.received(len(header) + len(self.content)), header + self.content)
        self.assertEqual((self.replica.state, self.replica.repl_state), (STATE_READ, REPL_ONLINE))
        self.assertGreaterEqual(calls, 4, "one piece per writable event: the header, then 16 KB each")
        self.client.settimeout(0.2)
        with self.assertRaises(socket.timeout):
            self.client.recv(10)  # no \r\n after the file

    def test_writes_held_back_during_the_transfer_follow_the_file(self):
        write = b"*3\r\n$3\r\nSET\r\n$6\r\nduring\r\n$4\r\nsync\r\n"
        self.replica.repl_pending += write
        while self.replica.state == STATE_WRITE:
            networking.flush_buffer(self.replica)
        header = b"$50000\r\n"
        self.assertEqual(self.received(len(header) + len(self.content) + len(write)), header + self.content + write)
        self.assertEqual((self.replica.state, bytes(self.replica.repl_pending)), (STATE_READ, b""))

    def test_already_sent_bytes_are_never_sent_again(self):
        networking.flush_buffer(self.replica)  # the header goes, the first piece comes in
        self.assertEqual(self.replica.wbuf_sent, 0)
        self.assertEqual(bytes(self.replica.wbuf), self.content[:16 * 1024])

    def test_an_ordinary_client_goes_back_to_reading(self):
        c = Client(self.replica.con_socket)
        c.state = STATE_WRITE
        c.wbuf += b"+PONG\r\n"
        networking.flush_buffer(c)
        self.assertEqual((c.state, bytes(c.wbuf)), (STATE_READ, b""))


class TestCloseConn(unittest.TestCase):
    """Disk mode, lesson 4: closing a replica's connection removes it from
    server_state.replicas and closes its file (Redis's freeClient)."""

    def setUp(self):
        fresh_server_state(self)
        self.enterContext(mock.patch("builtins.print"))

    def test_a_replica_is_forgotten_and_its_file_closed(self):
        client, server = tcp_pair()
        self.addCleanup(client.close)
        r = Client(server)
        r.repl_state, r.repl_file = REPL_SEND_BULK, io.BytesIO(b"REDIS0012")
        file = r.repl_file
        server_state.replicas.append(r)
        poller = select.poll()
        poller.register(r.fd, select.POLLIN)
        connections = {r.fd: r}
        networking.close_conn(r, poller, connections)
        self.assertEqual((server_state.replicas, connections, file.closed), ([], {}, True))

    def test_an_ordinary_client_closes_as_before(self):
        client, server = tcp_pair()
        self.addCleanup(client.close)
        c = Client(server)
        poller = select.poll()
        poller.register(c.fd, select.POLLIN)
        connections = {c.fd: c}
        networking.close_conn(c, poller, connections)
        self.assertEqual(connections, {})


class TestTheMasterLink(unittest.TestCase):
    """Stage YG4, lesson 2: on a replica, the socket to its master joins the event loop as a
    Client marked is_master (Redis's CLIENT_MASTER). Its commands run like anyone's; their
    replies are dropped, because a replica never answers its master."""

    def setUp(self):
        fresh_server_state(self)
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        self.enterContext(mock.patch("builtins.print"))
        self.master_end, self.replica_end = tcp_pair()
        self.addCleanup(self.master_end.close)
        self.addCleanup(self.replica_end.close)
        self.poller, self.connections = select.poll(), {}
        self.link = networking.add_master_link(self.replica_end, self.poller, self.connections)

    def test_it_joins_the_loop_as_the_master_link(self):
        self.assertTrue(self.link.is_master)
        self.assertEqual(self.connections, {self.link.fd: self.link})
        self.assertFalse(self.replica_end.getblocking(), "the loop reads until BlockingIOError")
        self.assertEqual(self.link.state, STATE_READ)

    def test_its_commands_are_applied_without_replies(self):
        self.link.rbuf += b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\n1\r\n"
        networking.process_read_buffer(self.link)
        self.assertEqual(db.db_get(b"foo"), b"1")
        self.assertEqual((bytes(self.link.wbuf), self.link.state), (b"", STATE_READ))

    def test_several_commands_in_one_segment(self):
        self.link.rbuf += b"".join(b"*3\r\n$3\r\nSET\r\n$3\r\n%s\r\n$1\r\n%s\r\n" % kv
                                   for kv in [(b"foo", b"1"), (b"bar", b"2"), (b"baz", b"3")])
        networking.process_read_buffer(self.link)
        self.assertEqual([db.db_get(k) for k in (b"foo", b"bar", b"baz")], [b"1", b"2", b"3"])
        self.assertEqual(bytes(self.link.rbuf), b"")

    def test_not_even_an_error_is_sent_back(self):
        self.link.rbuf += b"*1\r\n$6\r\nNOSUCH\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"
        networking.process_read_buffer(self.link)
        self.assertEqual(bytes(self.link.wbuf), b"")

    def test_through_the_loop_nothing_reaches_the_master(self):
        self.master_end.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n*1\r\n$4\r\nPING\r\n")
        for fd, event in self.poller.poll(1000):
            networking.connection_io(self.connections[fd], event, self.poller, self.connections)
        self.assertEqual(db.db_get(b"k"), b"v")
        self.master_end.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            self.master_end.recv(10)

    GETACK = b"*3\r\n$8\r\nreplconf\r\n$6\r\ngetack\r\n$1\r\n*\r\n"  # 37 bytes, as the tester sends it

    @staticmethod
    def ack(offset: int) -> bytes:
        return b"*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$%d\r\n%d\r\n" % (len(str(offset)), offset)

    def feed(self, data: bytes) -> bytes:
        # What the replica sends back to its master for these bytes
        self.link.wbuf.clear()
        self.link.rbuf += data
        networking.process_read_buffer(self.link)
        return bytes(self.link.wbuf)

    def test_getack_is_answered_even_on_the_master_link(self):
        # Stage XV6: the one reply a replica sends (Redis's CLIENT_MASTER_FORCE_REPLY)
        self.assertEqual(self.feed(self.GETACK), self.ack(0))

    def test_the_offset_counts_what_came_before_the_getack(self):
        # Stage YD3, the tester's own numbers
        ping = b"*1\r\n$4\r\nPING\r\n"
        set_foo = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\n1\r\n"
        set_bar = b"*3\r\n$3\r\nSET\r\n$3\r\nbar\r\n$1\r\n2\r\n"
        self.assertEqual(self.feed(self.GETACK), self.ack(0))
        self.assertEqual(self.feed(ping + self.GETACK), self.ack(51))
        self.assertEqual(self.feed(set_foo + set_bar + self.GETACK), self.ack(146))
        self.assertEqual(server_state.master_repl_offset, 146 + 37, "the last GETACK counts once answered")

    def test_only_the_getack_is_answered(self):
        # The forced reply is for that one command: a PING after it is silent again
        self.assertEqual(self.feed(self.GETACK + b"*1\r\n$4\r\nPING\r\n"), self.ack(0))
        self.assertFalse(self.link.force_reply)

    def test_refused_commands_count_too(self):
        # Bytes processed, not bytes applied
        refused = b"*4\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n$9\r\nBADOPTION\r\n"  # 42
        unknown = b"*1\r\n$6\r\nNOSUCH\r\n"  # 16
        self.assertEqual(self.feed(refused + unknown + self.GETACK), self.ack(58))

    def test_the_offset_starts_where_fullresync_said(self):
        server_state.master_repl_offset = 1000
        self.assertEqual(self.feed(self.GETACK), self.ack(1000))

    def test_an_ordinary_clients_commands_do_not_move_it(self):
        _, server = tcp_pair()
        self.addCleanup(server.close)
        c = Client(server)
        c.rbuf += b"*3\r\n$3\r\nSET\r\n$1\r\nx\r\n$1\r\n1\r\n"
        networking.process_read_buffer(c)
        self.assertEqual(server_state.master_repl_offset, 0)

    def test_losing_it_is_noted(self):
        server_state.master_sock = self.replica_end
        networking.close_conn(self.link, self.poller, self.connections)
        self.assertIsNone(server_state.master_sock)
        self.assertEqual(self.connections, {})

    def test_an_ordinary_client_still_gets_its_reply(self):
        _, server = tcp_pair()
        self.addCleanup(server.close)
        c = Client(server)
        c.rbuf += b"*1\r\n$4\r\nPING\r\n"
        networking.process_read_buffer(c)
        self.assertEqual(bytes(c.wbuf), b"+PONG\r\n")


class TestEachRequestKnowsItsClient(unittest.TestCase):
    def test_pipelined_requests_from_two_clients_reach_their_handlers_with_their_own_client(self):
        # The read loop passes its Client down, as Redis passes client *c to every command
        seen = []
        command = COMMANDS[b"echo"]._replace(handler=lambda c: seen.append((c, c.argv[1])))
        conns = []
        for _ in range(2):
            client, server = tcp_pair()
            self.addCleanup(client.close)
            self.addCleanup(server.close)
            conns.append(Client(server))
        conns[0].rbuf += b"*2\r\n$4\r\nECHO\r\n$1\r\na\r\n*2\r\n$4\r\nECHO\r\n$1\r\nb\r\n"
        conns[1].rbuf += b"*2\r\n$4\r\nECHO\r\n$1\r\nc\r\n"
        with mock.patch.dict(COMMANDS, {b"echo": command}):
            networking.process_read_buffer(conns[0])
            networking.process_read_buffer(conns[1])
        self.assertEqual(seen, [(conns[0], b"a"), (conns[0], b"b"), (conns[1], b"c")])

    def client(self) -> Client:
        client, server = tcp_pair()
        self.addCleanup(client.close)
        self.addCleanup(server.close)
        return Client(server)

    def test_pipelined_replies_reach_wbuf_in_order(self):
        c = self.client()
        c.rbuf += b"*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n"
        networking.process_read_buffer(c)
        self.assertEqual(c.wbuf, b"+PONG\r\n$2\r\nhi\r\n")
        self.assertEqual(c.reply, b"")

    def test_a_command_that_raises_gets_one_error_instead_of_half_a_reply(self):
        def half_then_crash(c):
            c.add_reply_array_len(2)
            c.add_reply_bulk(b"first")
            raise RuntimeError("boom")

        command = COMMANDS[b"echo"]._replace(handler=half_then_crash)
        c = self.client()
        c.rbuf += b"*2\r\n$4\r\nECHO\r\n$1\r\nx\r\n*1\r\n$4\r\nPING\r\n"
        with mock.patch.dict(COMMANDS, {b"echo": command}), mock.patch("builtins.print"):
            networking.process_read_buffer(c)
        self.assertEqual(c.wbuf, b"-ERR internal error\r\n+PONG\r\n")


class TestActiveExpiryInARunningServer(unittest.TestCase):
    """The event loop deletes a key when its deadline comes, even if nobody reads it.
    The server runs on a thread in this process so the test can look inside db.g_map."""

    def test_unread_key_is_deleted_on_time(self):
        db.g_map.clear()
        db.g_heap.clear()
        s = resp_server_thread(self)
        s.sendall(b"*5\r\n$3\r\nSET\r\n$5\r\nghost\r\n$1\r\nv\r\n$2\r\nPX\r\n$2\r\n80\r\n")
        self.assertEqual(s.recv(64), b"+OK\r\n")
        self.assertEqual(db.g_map.lookup(b"ghost"), b"v")
        time.sleep(0.25)  # no GET is sent: only the event loop's timers can delete it
        self.assertIsNone(db.g_map.lookup(b"ghost"))
        self.assertEqual(db.g_heap, [])


class TestAnIdleServerNoticesTheSaveEnding(unittest.TestCase):
    """A server with no clients still reaps its BGSAVE child within about 100 ms.

    The server runs in its own process (forking from this one, which may run threads, could
    deadlock). A background save is started just before the loop, then nobody sends anything:
    only the loop's own wake-ups can reap the child. A child nobody reaps stays a zombie.
    """

    SCRIPT = (
        "import os, sys, time\n"
        "from unittest import mock\n"
        "from pyredis.resp import rdb, server\n"
        "port, d = int(sys.argv[1]), sys.argv[2]\n"
        "real_save = rdb.rdb_save\n"
        "with mock.patch.object(rdb, 'rdb_save', lambda p: (time.sleep(0.3), real_save(p))):\n"
        "    pid = rdb.rdb_save_background(os.fsencode(os.path.join(d, 'bg.rdb')))\n"
        "print('CHILD', pid, flush=True)\n"
        "server.run_server(port=port, dir=d)\n"
    )

    def test_the_child_is_reaped_without_any_client_activity(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        port = free_port()
        proc = subprocess.Popen(
            [sys.executable, "-c", self.SCRIPT, str(port), tmp], cwd=ROOT,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env={**os.environ, "PYTHONPATH": ROOT},
        )
        self.addCleanup(lambda: (proc.poll() is None and proc.kill(), proc.communicate(timeout=5)))
        line = proc.stdout.readline()
        while not line.startswith("CHILD"):  # "Background saving started by pid ..." comes first
            line = proc.stdout.readline()
        child = int(line.split()[1])
        wait_for_port(proc, port)
        time.sleep(1.0)  # the child finishes about 0.3 s in; then nothing happens on any socket
        state = subprocess.run(["ps", "-o", "stat=", "-p", str(child)], capture_output=True, text=True).stdout.strip()
        self.assertEqual(state, "", f"the child is still there (state {state!r}): nobody reaped it")
        self.assertTrue(os.path.exists(os.path.join(tmp, "bg.rdb")))


IDLE_OPT = getattr(socket, "TCP_KEEPIDLE", None) or getattr(socket, "TCP_KEEPALIVE")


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
            s = resp_server_thread(self)
            s.sendall(b"*1\r\n$4\r\nPING\r\n")
            self.assertEqual(s.recv(64), b"+PONG\r\n")
        self.assertEqual(spy.call_count, 1)

    def test_a_keepalive_failure_does_not_lose_the_client(self):
        # Redis logs the error and serves the client anyway
        with mock.patch("pyredis.resp.networking._enable_keepalive", side_effect=OSError("not supported")):
            with mock.patch("builtins.print"):
                s = resp_server_thread(self)
                s.sendall(b"*1\r\n$4\r\nPING\r\n")
                self.assertEqual(s.recv(64), b"+PONG\r\n")


if __name__ == "__main__":
    unittest.main()
