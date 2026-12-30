"""Unit tests for pyredis/resp/replication.py: replication state (CodeCrafters replication stages)."""

import os
import socket
import subprocess
import sys
import threading
import time
import unittest
from unittest import mock

from pyredis.resp import replication
from pyredis.resp.protocol import try_parse
from pyredis.resp.state import server_state
from tests.helpers import ROOT, free_port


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


class FakeMaster:
    """A listening socket standing in for the master. On a thread it accepts connections,
    reads one whole command at a time (parsed with the server's own request parser), records
    it, and answers with the next of `replies`; None hangs up. Then it keeps the link open."""

    REPLID = b"8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
    HANDSHAKE = [b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + REPLID + b" 0\r\n"]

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
        self.enterContext(mock.patch("builtins.print"))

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
                self.master(reply, b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n")
                self.assertIsNone(self.connect())
                self.assertIsNone(server_state.master_sock)

    def test_nothing_listening(self):
        port = free_port()
        server_state.master_host, server_state.master_port = "127.0.0.1", port
        self.assertIsNone(self.connect())

    def test_the_timeout_is_redis_repl_timeout(self):
        self.assertEqual(replication.REPL_TIMEOUT_S, 60)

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
        for replies in [(b"+PONG\r\n", b"-ERR unknown command\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n"),
                        (b"+PONG\r\n", b"+OK\r\n", b"-ERR unknown command\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n")]:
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
    answers +FULLRESYNC <its replid> <its offset>; the RDB file follows the line, unread here."""

    PSYNC = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"

    def test_psync_comes_last(self):
        m = self.master()
        self.connect()
        self.assertEqual(len(m.received), 4)
        self.assertEqual(m.received[3], self.PSYNC)

    def test_the_masters_id_and_offset_are_taken(self):
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 12\r\n")
        self.assertIsInstance(self.connect(), socket.socket)
        self.assertEqual((server_state.master_replid, server_state.master_repl_offset), (FakeMaster.REPLID.decode(), 12))

    def test_a_malformed_fullresync_is_logged_not_fatal(self):
        # Redis: "Master replied with wrong +FULLRESYNC syntax." and carries on
        for reply in [b"+FULLRESYNC", b"+FULLRESYNC abc 0", b"+FULLRESYNC " + FakeMaster.REPLID + b" x",
                      b"+FULLRESYNC " + FakeMaster.REPLID + b" 0 extra"]:
            with self.subTest(reply=reply):
                server_state.master_replid, server_state.master_repl_offset = "f" * 40, 0
                self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", reply + b"\r\n")
                self.assertIsInstance(self.connect(), socket.socket)
                self.assertEqual(server_state.master_replid, "f" * 40)

    def test_any_other_reply_ends_the_handshake(self):
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"-ERR no\r\n")
        self.assertIsNone(self.connect())
        self.assertIsNone(server_state.master_sock)

    def test_what_follows_the_line_is_left_unread(self):
        # The RDB file comes straight after +FULLRESYNC, often in the same packet
        self.master(b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + FakeMaster.REPLID + b" 0\r\n$88\r\n")
        sock = self.connect()
        sock.settimeout(2)
        self.assertEqual(sock.recv(100), b"$88\r\n")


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
