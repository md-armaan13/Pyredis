"""Unit tests for pyredis/resp/replication.py: replication state (CodeCrafters replication stages)."""

import io
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from pyredis.resp import db, replication
from pyredis.resp.client import (
    REPL_ONLINE,
    REPL_SEND_BULK,
    REPL_WAIT_BGSAVE_END,
    REPL_WAIT_BGSAVE_START,
    Client,
)
from pyredis.resp.rdb import RDBError, rdb_dump
from pyredis.resp.protocol import try_parse
from pyredis.resp.state import server_state
from tests.helpers import ROOT, free_port
from tests.resp.helpers import fresh_server_state


REPLID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"  # the example in the CodeCrafters stage


class TestReplicationInfo(unittest.TestCase):
    def test_a_master_by_default(self):
        self.assertIsNone(server_state.master_host)
        with mock.patch.object(server_state, "master_replid", REPLID):
            self.assertEqual(
                replication.replication_info(),
                b"# Replication\r\nrole:master\r\nmaster_replid:" + REPLID.encode() + b"\r\nmaster_repl_offset:0\r\n",
            )

    def test_the_role_comes_from_the_master_address(self):
        # As in Redis: server.masterhost == NULL ? "master" : "slave". No role is stored
        with mock.patch.object(server_state, "master_host", "localhost"), \
             mock.patch.object(server_state, "master_port", 6379):
            self.assertIn(b"role:slave\r\n", replication.replication_info())

    def test_every_line_ends_with_crlf(self):
        text = replication.replication_info()
        self.assertTrue(text.endswith(b"\r\n"))
        self.assertNotIn(b"\n", text.replace(b"\r\n", b""))


class TestParseReplicaofPort(unittest.TestCase):
    """The port is read like every other number in Redis's config (config_int). Redis 8.4:
    "127.0.0.1 +06379" is port 6379; "127.0.0.1 6_379" stops it with Invalid master port."""

    def test_the_testers_form(self):
        self.assertEqual(replication.parse_replicaof("localhost 6379"), ("localhost", 6379))

    def test_a_sign_and_leading_zeros_are_fine(self):
        self.assertEqual(replication.parse_replicaof("127.0.0.1 +06379"), ("127.0.0.1", 6379))

    def test_ports_int_would_take_are_refused(self):
        for port in ["6_379", "\u0666\u0663\u0667\u0669", "\uff16\uff13\uff17\uff19"]:
            with self.subTest(port=port):
                with self.assertRaises(ValueError):
                    replication.parse_replicaof(f"localhost {port}")


# Recorded from redis-server 8.4: --replicaof <value>, then INFO replication (None: started as a
# master; a string: it refused to start with that message)
REDIS_REPLICAOF = {
    "localhost 6379": ("localhost", 6379),
    "127.0.0.1 6379": ("127.0.0.1", 6379),
    "127.0.0.1 +06379": ("127.0.0.1", 6379),
    "127.0.0.1 0": ("127.0.0.1", 0),
    "no one": None,
    "NO ONE": None,
    "localhost": "wrong number of arguments",
    "127.0.0.1 99999": "Invalid master port",
    "127.0.0.1 abc": "Invalid master port",
    "127.0.0.1 6_379": "Invalid master port",
}


class TestParseReplicaof(unittest.TestCase):
    def test_matches_redis_for_every_recorded_value(self):
        for value, expected in REDIS_REPLICAOF.items():
            with self.subTest(value=value):
                if isinstance(expected, str):
                    with self.assertRaisesRegex(ValueError, f"^{expected}$"):
                        replication.parse_replicaof(value)
                else:
                    self.assertEqual(replication.parse_replicaof(value), expected)

    def test_the_host_is_kept_as_given(self):
        # Redis shows master_host:localhost, not an address it looked up
        self.assertEqual(replication.parse_replicaof("LocalHost 6379"), ("LocalHost", 6379))
        self.assertEqual(replication.parse_replicaof("redis.example.com 6379"), ("redis.example.com", 6379))

    def test_the_port_range(self):
        self.assertEqual(replication.parse_replicaof("h 65535"), ("h", 65535))
        for port in ("65536", "-1"):
            with self.subTest(port=port):
                with self.assertRaisesRegex(ValueError, "Invalid master port"):
                    replication.parse_replicaof(f"h {port}")

    def test_extra_or_missing_words(self):
        for value in ("", "localhost", "localhost 6379 extra", "no one more"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "wrong number of arguments"):
                    replication.parse_replicaof(value)

    def test_any_whitespace_separates(self):
        self.assertEqual(replication.parse_replicaof("  localhost\t 6379 "), ("localhost", 6379))


class TestSetMaster(unittest.TestCase):
    """replication_set_master: what --replicaof sets. The role follows the master's address."""

    def setUp(self):
        self.enterContext(mock.patch.object(server_state, "master_host", None))
        self.enterContext(mock.patch.object(server_state, "master_port", None))

    def test_a_replica(self):
        replication.replication_set_master("localhost 6379")
        self.assertEqual((server_state.master_host, server_state.master_port), ("localhost", 6379))
        self.assertIn(b"role:slave\r\n", replication.replication_info())

    def test_no_one_makes_it_a_master_again(self):
        replication.replication_set_master("localhost 6379")
        replication.replication_set_master("NO ONE")
        self.assertEqual((server_state.master_host, server_state.master_port), (None, None))
        self.assertIn(b"role:master\r\n", replication.replication_info())

    def test_none_makes_it_a_master(self):
        replication.replication_set_master("localhost 6379")
        replication.replication_set_master(None)
        self.assertEqual((server_state.master_host, server_state.master_port), (None, None))

    def test_an_invalid_value_changes_nothing(self):
        replication.replication_set_master("localhost 6379")
        with self.assertRaises(ValueError):
            replication.replication_set_master("otherhost abc")
        self.assertEqual((server_state.master_host, server_state.master_port), ("localhost", 6379))


class TestReplicationIdAndOffset(unittest.TestCase):
    """Stage XC1: a 40-character random ID naming this server's history of changes, chosen at
    startup (Redis's changeReplicationId), and the offset into it, 0 until commands are sent."""

    def test_the_id_is_40_random_hex_characters(self):
        self.assertRegex(server_state.master_replid, r"^[0-9a-f]{40}$")
        self.assertTrue(server_state.master_replid.isalnum())  # what the tester checks

    def test_a_new_id_on_every_start(self):
        ids = {
            subprocess.run(
                [sys.executable, "-c", "from pyredis.resp.state import server_state; print(server_state.master_replid)"],
                cwd=ROOT, capture_output=True, text=True, check=True, env={**os.environ, "PYTHONPATH": ROOT},
            ).stdout.strip()
            for _ in range(3)
        }
        self.assertEqual(len(ids), 3)
        self.assertTrue(all(len(i) == 40 for i in ids))

    def test_the_same_id_for_the_whole_run(self):
        self.assertEqual(replication.replication_info(), replication.replication_info())

    def test_the_offset_starts_at_0(self):
        self.assertEqual(server_state.master_repl_offset, 0)
        self.assertIn(b"master_repl_offset:0\r\n", replication.replication_info())

    def test_in_redis_order_after_the_role(self):
        lines = replication.replication_info().split(b"\r\n")
        keys = [l.split(b":")[0] for l in lines[1:] if l]
        self.assertEqual(keys, [b"role", b"master_replid", b"master_repl_offset"])

    def test_a_replica_shows_them_too(self):
        with mock.patch.object(server_state, "master_host", "localhost"), \
             mock.patch.object(server_state, "master_port", 6379):
            text = replication.replication_info()
        self.assertIn(b"role:slave\r\n", text)
        self.assertIn(b"master_replid:" + server_state.master_replid.encode() + b"\r\n", text)


class TestPsyncReplies(unittest.TestCase):
    """Stage VM3, the master's side: the texts of +FULLRESYNC and +CONTINUE (the handler adds
    the "+" and CRLF), and whether a replica may continue (masterTryPartialResynchronization)."""

    REPLID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"

    def setUp(self):
        self.enterContext(mock.patch.object(server_state, "master_replid", self.REPLID))
        self.enterContext(mock.patch.object(server_state, "master_repl_offset", 0))

    def test_fullresync_names_the_id_and_offset(self):
        self.assertEqual(replication.replication_fullresync_reply(), b"FULLRESYNC " + self.REPLID.encode() + b" 0")
        with mock.patch.object(server_state, "master_repl_offset", 87):
            self.assertEqual(replication.replication_fullresync_reply(), b"FULLRESYNC " + self.REPLID.encode() + b" 87")

    def test_continue_names_the_id_without_a_plus(self):
        self.assertEqual(replication.replication_continue_reply(), b"CONTINUE " + self.REPLID.encode())

    def test_another_history_cannot_continue(self):
        for replid in (b"?", b"0" * 40, self.REPLID.encode()[:-1], self.REPLID.encode() + b"0", b""):
            with self.subTest(replid=replid):
                self.assertFalse(replication.replication_try_partial(replid, 1))

    def test_our_own_history_cannot_continue_without_a_backlog(self):
        for offset in (0, 1, 5000, -7):
            with self.subTest(offset=offset):
                self.assertFalse(replication.replication_try_partial(self.REPLID.encode(), offset))

    def test_an_id_that_is_not_utf8_is_not_a_crash(self):
        self.assertFalse(replication.replication_try_partial(b"\xff\xfe", 1))


class TestReplicaStates(unittest.TestCase):
    """Redis's c->replstate (server.h). None is an ordinary client, so no state may be falsy."""

    def test_distinct_and_never_zero(self):
        states = [REPL_WAIT_BGSAVE_START, REPL_WAIT_BGSAVE_END, REPL_SEND_BULK, REPL_ONLINE]
        self.assertEqual(len(set(states)), 4)
        self.assertTrue(all(states))


class TestStartPendingFork(unittest.TestCase):
    """Disk mode, lesson 1: on every pass the timer starts one BGSAVE for all the replicas
    waiting for a file (Redis's replicationStartPendingFork), and only when no child runs."""

    def setUp(self):
        fresh_server_state(self, dir=b"/data", dbfilename=b"dump.rdb")
        self.fork = self.enterContext(mock.patch.object(replication, "rdb_save_background", return_value=4242))
        self.log = self.enterContext(mock.patch("builtins.print"))

    def replica(self, state: int | None = REPL_WAIT_BGSAVE_START) -> Client:
        sock = socket.socket()
        self.addCleanup(sock.close)
        c = Client(sock)
        c.repl_state = state
        server_state.replicas.append(c)
        return c

    def test_nothing_waiting_means_no_fork_and_no_log(self):
        self.replica(REPL_ONLINE)
        replication.replication_start_pending_fork()
        self.fork.assert_not_called()
        self.log.assert_not_called()

    def test_a_waiting_replica_gets_a_fork_to_the_rdb_file(self):
        r = self.replica()
        replication.replication_start_pending_fork()
        self.fork.assert_called_once_with(b"/data/dump.rdb")
        self.assertEqual(r.repl_state, REPL_WAIT_BGSAVE_END)
        self.log.assert_any_call("Starting BGSAVE for SYNC with target: disk")

    def test_replicas_waiting_together_share_one_fork(self):
        a, b = self.replica(), self.replica()
        replication.replication_start_pending_fork()
        self.fork.assert_called_once()
        self.assertEqual((a.repl_state, b.repl_state), (REPL_WAIT_BGSAVE_END, REPL_WAIT_BGSAVE_END))

    def test_while_a_child_runs_it_waits_silently(self):
        # Every 100 ms while a child runs: no fork attempt, no log line
        server_state.child_pid = 999
        r = self.replica()
        for _ in range(3):
            replication.replication_start_pending_fork()
        self.fork.assert_not_called()
        self.log.assert_not_called()
        self.assertEqual(r.repl_state, REPL_WAIT_BGSAVE_START)

    def test_once_the_child_is_gone_it_forks(self):
        server_state.child_pid = 999
        r = self.replica()
        replication.replication_start_pending_fork()
        server_state.child_pid = None
        replication.replication_start_pending_fork()
        self.fork.assert_called_once()
        self.assertEqual(r.repl_state, REPL_WAIT_BGSAVE_END)

    def test_only_replicas_still_waiting_to_start(self):
        # One already has a child writing its file, one is online: neither gets a new fork
        self.replica(REPL_WAIT_BGSAVE_END)
        self.replica(REPL_ONLINE)
        replication.replication_start_pending_fork()
        self.fork.assert_not_called()

    def test_a_failed_fork_hands_them_back_to_be_closed(self):
        # Disk mode, lesson 4. Redis: "BGSAVE failed, replication can't continue"; left
        # waiting, they would retry the fork (and log the failure) on every pass
        self.fork.side_effect = RDBError("can't save in background: fork: Resource temporarily unavailable")
        r = self.replica()
        self.assertEqual(replication.replication_start_pending_fork(), [r])

    def test_a_failed_fork_hands_back_only_the_replicas_it_was_for(self):
        self.fork.side_effect = RDBError("can't save in background: fork: Resource temporarily unavailable")
        online, sending = self.replica(REPL_ONLINE), self.replica(REPL_SEND_BULK)
        waiting = self.replica()
        handed_back = replication.replication_start_pending_fork()
        self.assertEqual(handed_back, [waiting])
        self.assertIsNot(handed_back, server_state.replicas, "a caller removing from it would skip items")

    def test_a_successful_fork_hands_nobody_back(self):
        self.replica()
        self.assertEqual(replication.replication_start_pending_fork() or [], [])


class TestBgsaveDone(unittest.TestCase):
    """Disk mode, lessons 2 and 4: when the child has written the file, each replica waiting
    for it gets the header $<size>\r\n in its wbuf and its own open copy of the file, and
    moves to REPL_SEND_BULK (Redis's updateSlavesWaitingBgsave). Returns (ready, failed): the
    ready ones have output to send; the failed ones are for the caller to close."""

    CONTENT = b"REDIS0012" + bytes(range(256)) * 2  # 521 bytes, any byte value

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.path = os.path.join(self.dir, "dump.rdb")
        with open(self.path, "wb") as f:
            f.write(self.CONTENT)
        fresh_server_state(self, dir=os.fsencode(self.dir), dbfilename=b"dump.rdb", lastbgsave_ok=True)
        self.log = self.enterContext(mock.patch("builtins.print"))

    def replica(self, state: int | None = REPL_WAIT_BGSAVE_END) -> Client:
        sock = socket.socket()
        self.addCleanup(sock.close)
        c = Client(sock)
        c.repl_state = state
        server_state.replicas.append(c)
        self.addCleanup(lambda: c.repl_file is not None and c.repl_file.close())
        return c

    def test_a_waiting_replica_gets_the_header_and_the_open_file(self):
        r = self.replica()
        self.assertEqual(replication.replication_bgsave_done(), ([r], []))
        self.assertEqual(r.wbuf, b"$%d\r\n" % len(self.CONTENT))
        self.assertEqual(r.repl_state, REPL_SEND_BULK)
        self.assertFalse(r.repl_file.closed, "lesson 3 reads from it")
        self.assertEqual(r.repl_file.read(), self.CONTENT)

    def test_the_header_follows_what_is_already_in_wbuf(self):
        r = self.replica()
        r.wbuf += b"+FULLRESYNC x 0\r\n"
        replication.replication_bgsave_done()
        self.assertEqual(r.wbuf, b"+FULLRESYNC x 0\r\n$521\r\n")

    def test_each_replica_reads_its_own_copy(self):
        a, b = self.replica(), self.replica()
        replication.replication_bgsave_done()
        self.assertIsNot(a.repl_file, b.repl_file)
        a.repl_file.read(100)
        self.assertEqual(b.repl_file.read(9), b"REDIS0012", "one replica's reading moved the other's position")

    def test_a_new_save_renamed_over_the_file_does_not_change_what_is_sent(self):
        # The next BGSAVE renames a fresh dump.rdb into place; an open file keeps the old one
        r = self.replica()
        replication.replication_bgsave_done()
        newer = os.path.join(self.dir, "temp-1.rdb")
        with open(newer, "wb") as f:
            f.write(b"REDIS0012 a newer save")
        os.replace(newer, self.path)
        self.assertEqual(r.repl_file.read(), self.CONTENT)

    def test_a_failed_save_fails_every_waiting_replica(self):
        # Redis: "SYNC failed. BGSAVE child returned an error", and the replica is closed (it
        # reconnects and tries again); left waiting, it would never hear anything more
        server_state.lastbgsave_ok = False
        r = self.replica()
        self.assertEqual(replication.replication_bgsave_done(), ([], [r]))
        self.assertEqual((bytes(r.wbuf), r.repl_file), (b"", None))

    def test_a_failed_save_fails_only_the_replicas_waiting_for_it(self):
        # A failed save (maybe an ordinary BGSAVE nobody was waiting for) mustn't disconnect
        # replicas that are online, sending, or waiting for the next fork
        server_state.lastbgsave_ok = False
        online, sending, next_fork = self.replica(REPL_ONLINE), self.replica(REPL_SEND_BULK), self.replica(REPL_WAIT_BGSAVE_START)
        waiting = self.replica()
        ready, failed = replication.replication_bgsave_done()
        self.assertEqual((ready, failed), ([], [waiting]))
        self.assertIsNot(failed, server_state.replicas, "a caller removing from it would skip items")

    def test_replicas_in_other_states_are_left_alone(self):
        waiting_to_start, online = self.replica(REPL_WAIT_BGSAVE_START), self.replica(REPL_ONLINE)
        self.assertEqual(replication.replication_bgsave_done(), ([], []))
        for r in (waiting_to_start, online):
            self.assertEqual((bytes(r.wbuf), r.repl_file), (b"", None))

    def test_a_file_that_cannot_be_opened_is_logged_not_raised(self):
        # This runs inside the event loop: an exception would stop the whole server. Redis:
        # "SYNC failed. Can't open/stat DB after BGSAVE", and the replica is closed
        os.remove(self.path)
        r = self.replica()
        self.assertEqual(replication.replication_bgsave_done(), ([], [r]))
        self.assertEqual(bytes(r.wbuf), b"")
        self.assertTrue(self.log.called, "a failed open must be logged")

    def test_one_failure_does_not_strand_the_others(self):
        # Only the replicas that got their header are returned, so only they are armed
        failing, fine = self.replica(), self.replica()
        real_open = open
        opens = iter([OSError(24, "Too many open files"), None])

        def flaky_open(*args, **kwargs):
            error = next(opens)
            if error is not None:
                raise error
            return real_open(*args, **kwargs)

        with mock.patch("builtins.open", flaky_open):
            done = replication.replication_bgsave_done()
        self.assertEqual(fine.wbuf, b"$521\r\n")
        self.assertEqual(failing.wbuf, b"")
        self.assertFalse(fine.repl_file.closed, "the other replica's failure closed this one's file")
        self.assertEqual(done, ([fine], [failing]))


class TestNextRdbChunk(unittest.TestCase):
    """Disk mode, lesson 3: each time a replica's wbuf has drained, the next 16 KB of its file
    (Redis's PROTO_IOBUF_LEN, sendBulkToSlave); at the end, the file is closed and the replica
    is online. Nothing follows the file."""

    def setUp(self):
        fresh_server_state(self)
        self.log = self.enterContext(mock.patch("builtins.print"))

    def replica(self, content: bytes) -> Client:
        sock = socket.socket()
        self.addCleanup(sock.close)
        c = Client(sock)
        c.repl_state = REPL_SEND_BULK
        c.repl_file = io.BytesIO(content)
        server_state.replicas.append(c)
        return c

    def test_the_chunk_is_redis_proto_iobuf_len(self):
        self.assertEqual(replication.RDB_CHUNK_SIZE, 16 * 1024)

    def test_pieces_of_at_most_16_kb_in_order_then_online(self):
        content = os.urandom(40_000)  # 16384 + 16384 + 7232
        r = self.replica(content)
        file = r.repl_file
        sent = []
        while replication.replication_next_rdb_chunk(r):
            sent.append(bytes(r.wbuf))
            r.wbuf.clear()
        self.assertEqual([len(p) for p in sent], [16384, 16384, 7232])
        self.assertEqual(b"".join(sent), content)
        self.assertEqual((r.repl_state, r.repl_file, file.closed), (REPL_ONLINE, None, True))
        self.log.assert_any_call("Synchronization with replica succeeded")

    def test_the_writes_held_back_follow_the_file(self):
        # Step 4: at the end of the file they move into wbuf, and the replica stays writable
        r = self.replica(b"REDIS0012")
        r.repl_pending += b"*1\r\n$4\r\nPING\r\n"
        replication.replication_next_rdb_chunk(r)
        r.wbuf.clear()
        self.assertTrue(replication.replication_next_rdb_chunk(r), "held-back writes still to send")
        self.assertEqual((bytes(r.wbuf), bytes(r.repl_pending), r.repl_state), (b"*1\r\n$4\r\nPING\r\n", b"", REPL_ONLINE))
        r.wbuf.clear()
        self.assertFalse(replication.replication_next_rdb_chunk(r))

    def test_nothing_is_added_after_the_file(self):
        r = self.replica(b"REDIS0012")
        replication.replication_next_rdb_chunk(r)
        r.wbuf.clear()
        self.assertFalse(replication.replication_next_rdb_chunk(r))
        self.assertEqual(r.wbuf, b"")

    def test_an_ordinary_client_is_left_alone(self):
        sock = socket.socket()
        self.addCleanup(sock.close)
        c = Client(sock)
        self.assertFalse(replication.replication_next_rdb_chunk(c))
        self.assertEqual((bytes(c.wbuf), c.repl_state), (b"", None))


class TestFeedReplicas(unittest.TestCase):
    """Stage ZN8: a write goes to each replica as the RESP array the client sent (Redis's
    replicationFeedSlaves). Online: straight into wbuf. Still getting its file: held back in
    repl_pending, sent after the file. Waiting for its fork: nothing, its snapshot will hold it."""

    SET = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\n1\r\n"

    def setUp(self):
        fresh_server_state(self)

    def replica(self, state: int) -> Client:
        sock = socket.socket()
        self.addCleanup(sock.close)
        c = Client(sock)
        c.repl_state = state
        server_state.replicas.append(c)
        return c

    def test_an_online_replica_gets_it_in_wbuf(self):
        r = self.replica(REPL_ONLINE)
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])
        self.assertEqual((bytes(r.wbuf), bytes(r.repl_pending)), (self.SET, b""))

    def test_a_replica_getting_its_file_holds_it_back(self):
        for state in (REPL_WAIT_BGSAVE_END, REPL_SEND_BULK):
            with self.subTest(state=state):
                r = self.replica(state)
                replication.replication_feed_replicas([b"SET", b"foo", b"1"])
                self.assertEqual((bytes(r.wbuf), bytes(r.repl_pending)), (b"", self.SET))

    def test_a_replica_waiting_for_its_fork_gets_nothing(self):
        r = self.replica(REPL_WAIT_BGSAVE_START)
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])
        self.assertEqual((bytes(r.wbuf), bytes(r.repl_pending)), (b"", b""))

    def test_writes_keep_their_order(self):
        r = self.replica(REPL_ONLINE)
        for k in (b"a", b"b", b"c"):
            replication.replication_feed_replicas([b"SET", k, b"1"])
        self.assertEqual(bytes(r.wbuf), b"".join(b"*3\r\n$3\r\nSET\r\n$1\r\n%s\r\n$1\r\n1\r\n" % k for k in (b"a", b"b", b"c")))

    def test_the_words_go_exactly_as_the_client_sent_them(self):
        # Case, and any byte: a value holding CRLF must not split the command on the replica
        r = self.replica(REPL_ONLINE)
        replication.replication_feed_replicas([b"set", b"k", b"a\r\n+OK\xff"])
        self.assertEqual(bytes(r.wbuf), b"*3\r\n$3\r\nset\r\n$1\r\nk\r\n$7\r\na\r\n+OK\xff\r\n")

    def test_the_bytes_count_into_the_masters_offset(self):
        # WAIT step 3: master_repl_offset is how far the stream has got, in bytes
        self.replica(REPL_ONLINE)
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])
        self.assertEqual(server_state.master_repl_offset, len(self.SET))
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])
        self.assertEqual(server_state.master_repl_offset, 2 * len(self.SET))

    def test_the_bytes_count_once_however_many_replicas(self):
        for state in (REPL_ONLINE, REPL_ONLINE, REPL_SEND_BULK, REPL_WAIT_BGSAVE_START):
            self.replica(state)
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])
        self.assertEqual(server_state.master_repl_offset, len(self.SET))

    def test_no_replicas_no_stream_no_offset(self):
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])
        self.assertEqual(server_state.master_repl_offset, 0)

    def test_a_replica_does_not_count_what_it_passes_on(self):
        # A connected replica counts its offset from the bytes it reads from its master
        # (process_read_buffer); counting here as well would count them twice
        link = socket.socket()
        self.addCleanup(link.close)
        fresh_server_state(self, master_host="127.0.0.1", master_port=6380, master_sock=link)
        self.replica(REPL_ONLINE)
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])
        self.assertEqual(server_state.master_repl_offset, 0)

    def test_every_replica_gets_its_own_copy(self):
        a, b = self.replica(REPL_ONLINE), self.replica(REPL_ONLINE)
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])
        self.assertEqual((bytes(a.wbuf), bytes(b.wbuf)), (self.SET, self.SET))

    def test_no_replicas_is_fine(self):
        replication.replication_feed_replicas([b"SET", b"foo", b"1"])


EMPTY_RDB = bytes.fromhex(
    "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa0563"
    "74696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2"
)  # 88 bytes: the empty file the CodeCrafters tester's master sends (internal/assets)
RDB_FILE = b"$%d\r\n" % len(EMPTY_RDB) + EMPTY_RDB  # as it comes after +FULLRESYNC: no CRLF after it
REPL_TIMEOUT_AT_IMPORT = replication.REPL_TIMEOUT_S


class FakeMaster:
    """A listening socket standing in for the master. On a thread it accepts connections,
    reads one whole command at a time (parsed with the server's own request parser), records
    it, and answers with the next of `replies`; None hangs up. Then it keeps the link open."""

    REPLID = b"8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
    HANDSHAKE = [b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + REPLID + b" 0\r\n" + RDB_FILE]

    def __init__(self, replies: list[bytes | None]):
        self.replies = replies
        self.received: list[bytes] = []
        self.server = socket.socket()
        self.server.bind(("127.0.0.1", 0))
        self.server.listen(5)
        self.server.settimeout(5)
        self.port = self.server.getsockname()[1]
        self.conns: list[socket.socket] = []
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        try:
            while True:
                conn, _ = self.server.accept()
                self.conns.append(conn)
                conn.settimeout(5)
                buf = bytearray()
                for reply in self.replies:
                    while (parsed := try_parse(buf)) is None:
                        chunk = conn.recv(1024)
                        if not chunk:
                            return
                        buf += chunk
                    self.received.append(bytes(buf[: parsed[1]]))
                    del buf[: parsed[1]]
                    if reply is None:
                        conn.close()
                        break
                    conn.sendall(reply)
        except OSError:
            pass

    def close(self):
        self.server.close()
        for c in self.conns:
            c.close()


class HandshakeTestCase(unittest.TestCase):
    """A replica's handshake with a fake master; shared set-up, no tests of its own."""


    def setUp(self):
        self.enterContext(mock.patch.object(server_state, "master_sock", None))
        self.enterContext(mock.patch.object(server_state, "master_host", None))
        self.enterContext(mock.patch.object(server_state, "master_port", None))
        self.enterContext(mock.patch.object(server_state, "master_replid", "f" * 40))
        self.enterContext(mock.patch.object(server_state, "master_repl_offset", 0))
        # A fake master that forgets a reply must fail the test in seconds, not hang for 60
        self.enterContext(mock.patch.object(replication, "REPL_TIMEOUT_S", 3))
        self.log = self.enterContext(mock.patch("builtins.print"))
        # The replica flushes the keyspace and loads the master's file into it
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)

    def master(self, *replies: bytes | None) -> FakeMaster:
        m = FakeMaster(list(replies) or FakeMaster.HANDSHAKE)
        self.addCleanup(m.close)
        server_state.master_host, server_state.master_port = "127.0.0.1", m.port
        return m

    def connect(self):
        sock = replication.replication_connect(6390)
        if sock is not None:
            self.addCleanup(sock.close)
        return sock


class TestHandshakePing(HandshakeTestCase):
    """Stage GL7: a replica connects to its master and sends PING as a RESP array, then waits
    for a reply starting with "+" (Redis's syncWithMaster). Blocking, before the event loop."""

    def test_sends_ping_as_a_resp_array(self):
        m = self.master()
        self.connect()
        self.assertEqual(m.received[0], b"*1\r\n$4\r\nPING\r\n")

    def test_a_pong_keeps_the_connection(self):
        self.master()
        sock = self.connect()
        self.assertIsInstance(sock, socket.socket)
        self.assertIs(server_state.master_sock, sock)

    def test_exactly_one_connection(self):
        m = self.master()
        self.connect()
        time.sleep(0.2)
        self.assertEqual(len(m.conns), 1)

    def test_not_a_replica_connects_nowhere(self):
        self.assertIsNone(self.connect())

    def test_failures_are_logged_and_the_replica_carries_on(self):
        # Redis keeps running (and retries); raising here would stop the server
        for label, reply in [("hangs up", None), ("an error reply", b"-ERR not now\r\n")]:
            with self.subTest(label):
                self.master(reply, b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n" + RDB_FILE)
                self.assertIsNone(self.connect())
                self.assertIsNone(server_state.master_sock)

    def test_nothing_listening(self):
        port = free_port()
        server_state.master_host, server_state.master_port = "127.0.0.1", port
        self.assertIsNone(self.connect())

    def test_the_timeout_is_redis_repl_timeout(self):
        self.assertEqual(REPL_TIMEOUT_AT_IMPORT, 60)

    def test_a_failed_handshake_closes_its_socket(self):
        # Redis's cancelReplicationHandshake closes the link on every failure; once the replica
        # retries every second, a leaked socket per attempt would run out of descriptors
        made = []
        real = socket.create_connection

        def spy(*args, **kwargs):
            made.append(real(*args, **kwargs))
            return made[-1]

        self.enterContext(mock.patch.object(replication.socket, "create_connection", spy))
        self.enterContext(mock.patch.object(replication, "REPL_TIMEOUT_S", 0.3))
        failures = {
            "hangs up before PONG": (None,),
            "an error reply to PING": (b"-ERR not now\r\n",),
            "hangs up after PONG": (b"+PONG\r\n", None),
            "hangs up after the first REPLCONF": (b"+PONG\r\n", b"+OK\r\n", None),
            "hangs up before the PSYNC reply": (b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", None),
            "a wrong PSYNC reply": (b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+WHAT\r\n"),
            "goes silent (timeout)": (b"+PONG\r\n",),
        }
        for label, replies in failures.items():
            with self.subTest(label):
                made.clear()
                self.master(*replies)
                self.assertIsNone(self.connect())
                self.assertEqual(len(made), 1)
                self.assertEqual(made[0].fileno(), -1, "the socket was left open")


class TestHandshakeReplconf(HandshakeTestCase):
    """Stage EH4: after +PONG, REPLCONF listening-port <our port> and REPLCONF capa psync2,
    each answered +OK. An error reply to REPLCONF isn't fatal (Redis: "Non critical")."""

    LISTENING_PORT = b"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6390\r\n"
    CAPA = b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"

    def test_the_handshake_in_order(self):
        m = self.master()
        self.connect()
        self.assertEqual(m.received[:3], [b"*1\r\n$4\r\nPING\r\n", self.LISTENING_PORT, self.CAPA])

    def test_the_listening_port_is_the_one_given(self):
        m = self.master()
        sock = replication.replication_connect(16380)
        self.addCleanup(sock.close)
        self.assertIn(b"$5\r\n16380\r\n", m.received[1])

    def test_only_capabilities_pyredis_has(self):
        # psync2 yes; eof would promise reading an RDB stream with an end marker, which Pyredis can't
        m = self.master()
        self.connect()
        self.assertNotIn(b"eof", m.received[2])

    def test_an_error_reply_to_replconf_is_not_fatal(self):
        for replies in [(b"+PONG\r\n", b"-ERR unknown command\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n" + RDB_FILE),
                        (b"+PONG\r\n", b"+OK\r\n", b"-ERR unknown command\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n" + RDB_FILE)]:
            with self.subTest(replies=replies):
                self.master(*replies)
                self.assertIsInstance(self.connect(), socket.socket)

    def test_a_hang_up_midway_leaves_no_master_link(self):
        for replies in [(b"+PONG\r\n", None), (b"+PONG\r\n", b"+OK\r\n", None),
                        (b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", None)]:
            with self.subTest(replies=replies):
                server_state.master_sock = None
                self.master(*replies)
                self.assertIsNone(self.connect())
                self.assertIsNone(server_state.master_sock)  # set only after the whole handshake


class TestHandshakePsync(HandshakeTestCase):
    """Stage JU6: the last step, PSYNC ? -1 ("no history: send me everything"). The master
    answers +FULLRESYNC <its replid> <its offset>; the RDB file follows the line."""

    PSYNC = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"

    def test_psync_comes_last(self):
        m = self.master()
        self.connect()
        self.assertEqual(len(m.received), 4)
        self.assertEqual(m.received[3], self.PSYNC)

    def test_the_masters_id_and_offset_are_taken(self):
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 12\r\n" + RDB_FILE)
        self.assertIsInstance(self.connect(), socket.socket)
        self.assertEqual((server_state.master_replid, server_state.master_repl_offset), (FakeMaster.REPLID.decode(), 12))

    def test_a_malformed_fullresync_is_logged_not_fatal(self):
        # Redis: "Master replied with wrong +FULLRESYNC syntax." and carries on
        for reply in [b"+FULLRESYNC", b"+FULLRESYNC abc 0", b"+FULLRESYNC " + FakeMaster.REPLID + b" x",
                      b"+FULLRESYNC " + FakeMaster.REPLID + b" 0 extra"]:
            with self.subTest(reply=reply):
                server_state.master_replid, server_state.master_repl_offset = "f" * 40, 0
                self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", reply + b"\r\n" + RDB_FILE)
                self.assertIsInstance(self.connect(), socket.socket)
                self.assertEqual(server_state.master_replid, "f" * 40)

    def test_any_other_reply_ends_the_handshake(self):
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"-ERR no\r\n")
        self.assertIsNone(self.connect())
        self.assertIsNone(server_state.master_sock)

    def test_what_follows_the_file_is_left_unread(self):
        # The file, then at once the stream, often in the same packet: reading the file must
        # stop at exactly <len> bytes, leaving the first command for the event loop
        ping = b"*1\r\n$4\r\nPING\r\n"
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n" + RDB_FILE + ping)
        sock = self.connect()
        sock.settimeout(2)
        self.assertEqual(sock.recv(100), ping)


class TestReadingTheMastersFile(HandshakeTestCase):
    """Stage YG4, lesson 1: after +FULLRESYNC the replica reads $<len>\r\n and exactly <len>
    bytes, empties its keyspace, and loads the file (Redis's readSyncBulkPayload). It takes the
    master's ID only once the load has worked. Failures end the link; they never raise."""

    def file_with(self, *pairs: tuple[bytes, bytes]) -> bytes:
        db.g_map.clear()
        for key, value in pairs:
            db.db_set(key, value)
        data = rdb_dump()
        db.g_map.clear()
        return b"$%d\r\n" % len(data) + data

    def sync(self, after_fullresync: bytes):
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 7\r\n" + after_fullresync)
        return self.connect()

    def test_the_masters_keys_are_loaded(self):
        self.assertIsNotNone(self.sync(self.file_with((b"fruit", b"apple"), (b"colour", b"red"))))
        self.assertEqual((db.db_get(b"fruit"), db.db_get(b"colour")), (b"apple", b"red"))

    def test_the_replicas_own_keys_are_replaced(self):
        # Redis: "Flushing old data". What it loaded from its own dump.rdb isn't the master's
        db.db_set(b"stale", b"from my own dump.rdb")
        self.sync(self.file_with((b"fruit", b"apple")))
        self.assertEqual((db.db_get(b"stale"), db.db_keys()), (None, [b"fruit"]))

    def test_an_empty_file_from_the_tester(self):
        self.assertIsNotNone(self.sync(RDB_FILE))
        self.assertEqual(db.db_keys(), [])

    def test_keepalive_newlines_before_the_header_are_skipped(self):
        # A Redis master sends a bare \n every second while its snapshot is being made
        self.assertIsNotNone(self.sync(b"\n\n\n" + self.file_with((b"k", b"v"))))
        self.assertEqual(db.db_get(b"k"), b"v")

    def test_the_masters_id_and_offset_are_taken_after_the_load(self):
        self.sync(RDB_FILE)
        self.assertEqual((server_state.master_replid, server_state.master_repl_offset), (FakeMaster.REPLID.decode(), 7))

    def test_a_malformed_fullresync_still_reads_the_file(self):
        # Redis logs "wrong +FULLRESYNC syntax" and carries on: the file follows regardless,
        # and must be read, or the event loop would later take it for commands
        ping = b"*1\r\n$4\r\nPING\r\n"
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC abc 0\r\n" + self.file_with((b"k", b"v")) + ping)
        sock = self.connect()
        self.assertIsNotNone(sock)
        self.assertEqual(db.db_get(b"k"), b"v")
        self.assertIs(server_state.master_sock, sock)
        self.assertEqual(server_state.master_replid, "f" * 40, "a malformed line gives no ID to take")
        sock.settimeout(2)
        self.assertEqual(sock.recv(100), ping)

    def test_a_header_that_is_not_a_length_ends_the_link(self):
        for header in (b"+OK\r\n", b"$abc\r\n", b"$-1\r\n"):
            with self.subTest(header=header):
                self.assertIsNone(self.sync(header))

    def test_a_master_that_hangs_up_mid_file_ends_the_link(self):
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n$88\r\nREDIS0011", None)
        self.assertIsNone(self.connect())

    def test_a_corrupt_file_ends_the_link_and_is_not_raised(self):
        # Redis: "Failed trying to load the MASTER synchronization DB". Raising here, before the
        # event loop starts, would stop the replica altogether
        self.assertIsNone(self.sync(b"$5\r\nhello"))
        self.assertIsNone(server_state.master_sock)

    def test_a_corrupt_file_leaves_the_replicas_own_keys(self):
        # The whole file is checked (rdb_parse) before the keyspace is flushed, as Redis
        # rejects a file with a wrong signature before emptying anything
        db.db_set(b"mine", b"still here")
        self.sync(b"$5\r\nhello")
        self.assertEqual(db.db_get(b"mine"), b"still here")

    def test_a_failed_load_does_not_take_the_masters_id(self):
        # It doesn't hold the master's history, so it mustn't claim it
        self.sync(b"$5\r\nhello")
        self.assertEqual(server_state.master_replid, "f" * 40)


class TestCommandAndLine(unittest.TestCase):
    """_send_command writes a command the way clients send one; _read_line reads one reply line."""

    def pair(self):
        a, b = socket.socketpair()
        self.addCleanup(a.close)
        self.addCleanup(b.close)
        return a, b

    def test_send_command(self):
        a, b = self.pair()
        replication._send_command(a, b"REPLCONF", b"listening-port", b"6380")
        self.assertEqual(b.recv(200), b"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$4\r\n6380\r\n")

    def test_send_command_is_binary_safe(self):
        a, b = self.pair()
        replication._send_command(a, b"ECHO", b"a\r\nb")
        self.assertEqual(b.recv(200), b"*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n")

    def test_read_line_strips_the_crlf(self):
        a, b = self.pair()
        b.sendall(b"+PONG\r\n")
        self.assertEqual(replication._read_line(a), b"+PONG")

    def test_read_line_waits_for_the_whole_line(self):
        a, b = self.pair()
        b.sendall(b"+PO")
        threading.Timer(0.2, lambda: b.sendall(b"NG\r\n")).start()
        self.assertEqual(replication._read_line(a), b"+PONG")

    def test_read_line_stops_at_the_first_line(self):
        # What follows (the RDB file after FULLRESYNC, later) must stay unread
        a, b = self.pair()
        b.sendall(b"+FULLRESYNC id 0\r\n$88\r\n")
        self.assertEqual(replication._read_line(a), b"+FULLRESYNC id 0")
        self.assertEqual(a.recv(100), b"$88\r\n")

    def test_a_lone_newline_does_not_end_the_line(self):
        a, b = self.pair()
        b.sendall(b"+a\nb\r\n")
        self.assertEqual(replication._read_line(a), b"+a\nb")

    def test_a_hang_up_is_a_connection_error(self):
        a, b = self.pair()
        b.sendall(b"+PO")
        b.close()
        with self.assertRaises(ConnectionError):
            replication._read_line(a)


if __name__ == "__main__":
    unittest.main()
