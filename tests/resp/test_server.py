"""Tests for pyredis/resp/server.py: the CodeCrafters RESP server, one class per stage.

Each server runs through the launcher (python3 -m pyredis --port N), exactly as
CodeCrafters runs it, except on a free port: the real redis-server may hold 6379.
"""

import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import tempfile
import threading
import time
import unittest

from pyredis.resp.rdb import crc64, rdb_parse
from tests.helpers import free_port, launch, recv_exact, wait_for_port

PING = b"*1\r\n$4\r\nPING\r\n"


def resp_cmd(*args: bytes) -> bytes:
    # A command as clients send it: a RESP array of bulk strings
    out = b"*%d\r\n" % len(args)
    for a in args:
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


def read_resp(sock: socket.socket) -> bytes:
    # One RESP reply as raw bytes: its first line, plus the data if it's a bulk string
    line = recv_line(sock)
    if line.startswith(b"$") and not line.startswith(b"$-"):
        return line + recv_exact(sock, int(line[1:-2]) + 2)
    return line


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


# A replica's once-a-second REPLCONF ACK to its master, whatever the offset
PERIODIC_ACK = re.compile(rb"\*3\r\n\$8\r\nREPLCONF\r\n\$3\r\nACK\r\n\$[0-9]+\r\n[0-9]+\r\n")


def sent_besides_acks(conn: socket.socket, seconds: float) -> bytes:
    """What a replica sends its master in that time, without its periodic ACKs: a replica
    answers nothing else the master sends, except GETACK."""
    conn.settimeout(seconds)
    data = b""
    try:
        while chunk := conn.recv(4096):
            data += chunk
    except socket.timeout:
        pass
    return PERIODIC_ACK.sub(b"", data)


class RespServerTestCase(unittest.TestCase):
    def setUp(self):
        self.port = free_port()
        # Its own --dir, so nothing it saves (a SAVE, a save point, a replica's full resync)
        # lands in the repo, and no file there is loaded at startup
        self.server_dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.server_dir, True)
        self.proc = launch("--port", str(self.port), "--dir", self.server_dir)  # no --protocol: RESP is the default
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


class TestStage3MultiplePings(RespServerTestCase):
    """The tester sends PING three times on one connection, waiting for each +PONG.
    Pipelined and split requests need a parser, so their tests arrive with Stage 5."""

    def connect(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def test_three_pings_on_one_connection(self):
        s = self.connect()
        for _ in range(3):
            s.sendall(PING)
            self.assertEqual(recv_line(s), b"+PONG\r\n")

    def test_connection_stays_open_after_a_reply(self):
        s = self.connect()
        s.sendall(PING)
        self.assertEqual(recv_line(s), b"+PONG\r\n")
        s.settimeout(0.5)
        with self.assertRaises(TimeoutError, msg="the server closed after one reply"):
            s.recv(1024)  # nothing more to say, but still listening for the next command
        s.settimeout(3)
        s.sendall(PING)
        self.assertEqual(recv_line(s), b"+PONG\r\n")

    def test_server_closes_after_the_client_says_eof(self):
        # shutdown(SHUT_WR) sends FIN: the server's recv() returns b"" while we can still read.
        # One PING must get exactly one PONG, then the server closes its side too
        s = self.connect()
        s.sendall(PING)
        s.shutdown(socket.SHUT_WR)
        self.assertEqual(recv_line(s), b"+PONG\r\n")
        s.settimeout(1)
        self.assertEqual(s.recv(1024), b"", "more bytes after EOF: is b'' answered as a command?")

    def test_request_arriving_with_the_close_is_answered(self):
        # PING and FIN back-to-back land in one poll event; reading until EOF before
        # processing used to drop the PING unanswered (0 of 20 in the demo)
        for _ in range(10):
            s = self.connect()
            time.sleep(0.02)  # let the server register the connection first
            s.sendall(PING)
            s.shutdown(socket.SHUT_WR)
            self.assertEqual(recv_line(s), b"+PONG\r\n")

    def test_complete_requests_before_eof_are_answered_and_half_a_request_dropped(self):
        s = self.connect()
        time.sleep(0.02)
        s.sendall(PING * 3 + b"*2\r\n$4\r\nECH")
        s.shutdown(socket.SHUT_WR)
        s.settimeout(2)
        data = b""
        while chunk := s.recv(4096):
            data += chunk
        self.assertEqual(data, b"+PONG\r\n" * 3)  # then EOF: the half command can never complete

    @unittest.skipUnless(shutil.which("redis-cli"), "redis-cli not installed")
    def test_redis_cli_three_pings_on_one_connection(self):
        result = subprocess.run(
            ["redis-cli", "-p", str(self.port)],
            input="PING\nPING\nPING\n", capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.stdout.split(), ["PONG", "PONG", "PONG"], result.stderr)

    def test_next_client_is_served_after_the_first_leaves(self):
        first = self.connect()
        for _ in range(2):
            first.sendall(PING)
            self.assertEqual(recv_line(first), b"+PONG\r\n")
        first.close()
        second = self.connect()
        second.sendall(PING)
        self.assertEqual(recv_line(second), b"+PONG\r\n")

    def test_client_resetting_mid_conversation_does_not_kill_the_server(self):
        s = self.connect()
        s.sendall(PING)
        self.assertEqual(recv_line(s), b"+PONG\r\n")
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        s.close()  # RST while the server is blocked in recv()
        time.sleep(0.3)
        self.assertIsNone(self.proc.poll(), "a reset mid-conversation took the server down")
        t = self.connect()
        t.sendall(PING)
        self.assertEqual(recv_line(t), b"+PONG\r\n")


class TestStage5Echo(RespServerTestCase):
    """The tester sends ECHO with a random argument and expects it back as a bulk string."""

    def connect(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def assert_nothing_more(self, s: socket.socket) -> None:
        s.settimeout(0.3)
        with self.assertRaises(TimeoutError, msg="unexpected extra bytes from the server"):
            s.recv(1024)
        s.settimeout(3)

    def test_echo(self):
        s = self.connect()
        s.sendall(resp_cmd(b"ECHO", b"hey"))
        self.assertEqual(read_resp(s), b"$3\r\nhey\r\n")

    def test_random_argument_like_the_tester(self):
        word = os.urandom(8).hex().encode()
        s = self.connect()
        s.sendall(resp_cmd(b"echo", word))
        self.assertEqual(read_resp(s), b"$16\r\n" + word + b"\r\n")

    def test_names_are_case_insensitive_over_the_wire(self):
        s = self.connect()
        for name in (b"ECHO", b"echo", b"EcHo"):
            s.sendall(resp_cmd(name, b"x"))
            self.assertEqual(read_resp(s), b"$1\r\nx\r\n")

    @unittest.skipUnless(shutil.which("redis-cli"), "redis-cli not installed")
    def test_redis_cli_echo(self):
        for args, expected in ((["ECHO", "hey"], "hey"), (["ECHO", "hello world"], "hello world")):
            result = subprocess.run(
                ["redis-cli", "-p", str(self.port), *args], capture_output=True, text=True, timeout=10
            )
            self.assertEqual(result.stdout.rstrip("\n"), expected, result.stderr)

    def test_pipelined_commands_each_get_a_reply_in_order(self):
        # Lesson 3's failure: three commands in one write used to get one reply
        s = self.connect()
        s.sendall(resp_cmd(b"PING") + resp_cmd(b"ECHO", b"a") + resp_cmd(b"PING"))
        self.assertEqual([read_resp(s) for _ in range(3)], [b"+PONG\r\n", b"$1\r\na\r\n", b"+PONG\r\n"])
        self.assert_nothing_more(s)

    def test_command_split_across_many_writes_gets_one_reply(self):
        # Lesson 3's other failure: one command in pieces used to get one reply per piece
        s = self.connect()
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        for byte in resp_cmd(b"ECHO", b"hey"):
            s.sendall(bytes([byte]))
            time.sleep(0.005)
        self.assertEqual(read_resp(s), b"$3\r\nhey\r\n")
        self.assert_nothing_more(s)

    def test_large_value_round_trips(self):
        # Larger than one recv() and one send(): exercises rbuf and wbuf across many calls
        value = os.urandom(200_000)
        s = self.connect()
        s.sendall(resp_cmd(b"ECHO", value))
        self.assertEqual(read_resp(s), b"$200000\r\n" + value + b"\r\n")

    def test_unknown_command_keeps_the_connection_usable(self):
        s = self.connect()
        s.sendall(resp_cmd(b"FOO", b"a"))
        self.assertTrue(read_resp(s).startswith(b"-ERR unknown command 'FOO'"))
        s.sendall(resp_cmd(b"PING"))
        self.assertEqual(read_resp(s), b"+PONG\r\n")

    def test_arity_error_keeps_the_connection_usable(self):
        s = self.connect()
        s.sendall(resp_cmd(b"ECHO"))
        self.assertEqual(read_resp(s), b"-ERR wrong number of arguments for 'echo' command\r\n")
        s.sendall(resp_cmd(b"ECHO", b"ok"))
        self.assertEqual(read_resp(s), b"$2\r\nok\r\n")

    def test_protocol_error_closes_only_that_connection(self):
        bad = self.connect()
        bad.sendall(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        bad.settimeout(2)
        try:
            self.assertEqual(bad.recv(1024), b"", "the server kept a garbage connection open")
        except ConnectionResetError:
            pass  # closing with unread bytes sends RST: also a close
        self.assertIsNone(self.proc.poll(), "a protocol error took the server down")
        good = self.connect()
        good.sendall(resp_cmd(b"ECHO", b"still here"))
        self.assertEqual(read_resp(good), b"$10\r\nstill here\r\n")


class TestStage6SetGet(RespServerTestCase):
    """The tester SETs a random key to a random value, expects +OK, then GETs it back."""

    def connect(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def call(self, s: socket.socket, *args: bytes) -> bytes:
        s.sendall(resp_cmd(*args))
        return read_resp(s)

    def test_set_then_get_like_the_tester(self):
        key, value = os.urandom(6).hex().encode(), os.urandom(6).hex().encode()
        s = self.connect()
        self.assertEqual(self.call(s, b"set", key, value), b"+OK\r\n")
        self.assertEqual(self.call(s, b"get", key), b"$12\r\n" + value + b"\r\n")

    def test_missing_key_is_null(self):
        self.assertEqual(self.call(self.connect(), b"GET", b"nope"), b"$-1\r\n")

    def test_another_connection_sees_the_value(self):
        # One keyspace per server, shared by every client
        writer, reader = self.connect(), self.connect()
        self.assertEqual(self.call(writer, b"SET", b"shared", b"yes"), b"+OK\r\n")
        self.assertEqual(self.call(reader, b"GET", b"shared"), b"$3\r\nyes\r\n")

    def test_value_outlives_the_connection_that_set_it(self):
        s = self.connect()
        self.call(s, b"SET", b"k", b"v")
        s.close()
        self.assertEqual(self.call(self.connect(), b"GET", b"k"), b"$1\r\nv\r\n")

    def test_pipelined_set_and_get(self):
        s = self.connect()
        s.sendall(resp_cmd(b"SET", b"p", b"1") + resp_cmd(b"GET", b"p") + resp_cmd(b"SET", b"p", b"2") + resp_cmd(b"GET", b"p"))
        self.assertEqual(
            [read_resp(s) for _ in range(4)],
            [b"+OK\r\n", b"$1\r\n1\r\n", b"+OK\r\n", b"$1\r\n2\r\n"],
        )

    def test_many_clients_each_with_their_own_key(self):
        clients = [self.connect() for _ in range(20)]
        for i, c in enumerate(clients):
            c.sendall(resp_cmd(b"SET", b"client:%d" % i, b"value:%d" % i))
        for c in clients:
            self.assertEqual(read_resp(c), b"+OK\r\n")
        for i, c in enumerate(reversed(clients)):
            j = len(clients) - 1 - i
            self.assertEqual(self.call(c, b"GET", b"client:%d" % j), b"$%d\r\nvalue:%d\r\n" % (len(b"value:%d" % j), j))

    def test_large_value(self):
        value = os.urandom(200_000)
        s = self.connect()
        self.assertEqual(self.call(s, b"SET", b"big", value), b"+OK\r\n")
        self.assertEqual(self.call(s, b"GET", b"big"), b"$200000\r\n" + value + b"\r\n")

    @unittest.skipUnless(shutil.which("redis-cli"), "redis-cli not installed")
    def test_redis_cli_set_and_get_from_separate_connections(self):
        def cli(*args):
            r = subprocess.run(["redis-cli", "-p", str(self.port), *args], capture_output=True, text=True, timeout=10)
            return r.stdout.rstrip("\n")
        self.assertEqual(cli("SET", "foo", "hello world"), "OK")
        self.assertEqual(cli("GET", "foo"), "hello world")


class TestStage7Expiry(RespServerTestCase):
    """The tester: SET key value PX 100, GET at once, sleep 101 ms, GET again and expect $-1."""

    def connect(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def call(self, s: socket.socket, *args: bytes) -> bytes:
        s.sendall(resp_cmd(*args))
        return read_resp(s)

    def test_like_the_tester(self):
        key, value = os.urandom(5).hex().encode(), os.urandom(5).hex().encode()
        s = self.connect()
        self.assertEqual(self.call(s, b"set", key, value, b"px", b"100"), b"+OK\r\n")
        self.assertEqual(self.call(s, b"get", key), b"$10\r\n" + value + b"\r\n")
        time.sleep(0.101)
        self.assertEqual(self.call(s, b"get", key), b"$-1\r\n")

    def test_expiry_is_seen_by_every_client(self):
        writer, reader = self.connect(), self.connect()
        self.call(writer, b"SET", b"k", b"v", b"PX", b"100")
        self.assertEqual(self.call(reader, b"GET", b"k"), b"$1\r\nv\r\n")
        time.sleep(0.15)
        self.assertEqual(self.call(reader, b"GET", b"k"), b"$-1\r\n")

    def test_key_without_ttl_does_not_expire(self):
        s = self.connect()
        self.call(s, b"SET", b"forever", b"v")
        self.call(s, b"SET", b"brief", b"v", b"PX", b"50")
        time.sleep(0.1)
        self.assertEqual(self.call(s, b"GET", b"forever"), b"$1\r\nv\r\n")
        self.assertEqual(self.call(s, b"GET", b"brief"), b"$-1\r\n")

    def test_invalid_expiry_is_rejected_and_the_connection_stays_usable(self):
        s = self.connect()
        self.assertEqual(self.call(s, b"SET", b"k", b"v", b"PX", b"0"), b"-ERR invalid expire time in 'set' command\r\n")
        self.assertEqual(self.call(s, b"GET", b"k"), b"$-1\r\n")
        self.assertEqual(self.call(s, b"PING"), b"+PONG\r\n")

    @unittest.skipUnless(shutil.which("redis-cli"), "redis-cli not installed")
    def test_redis_cli_px(self):
        def cli(*args):
            r = subprocess.run(["redis-cli", "-p", str(self.port), *args], capture_output=True, text=True, timeout=10)
            return r.stdout.rstrip("\n")
        self.assertEqual(cli("SET", "foo", "bar", "PX", "100"), "OK")
        self.assertEqual(cli("GET", "foo"), "bar")
        time.sleep(0.2)
        self.assertEqual(cli("GET", "foo"), "")  # nil prints as an empty line when stdout isn't a terminal


class TestRdbStage1Config(RespServerTestCase):
    """RDB persistence, stage zg5: the tester starts the server with --dir and --dbfilename,
    then reads both back with CONFIG GET."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="rdbfiles")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.port = free_port()
        self.proc = launch("--port", str(self.port), "--dir", self.dir, "--dbfilename", "pear.rdb")
        self.addCleanup(self.stop_server)
        wait_for_port(self.proc, self.port)

    def config_get(self, name: bytes) -> bytes:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(b"CONFIG", b"GET", name))
        header = recv_line(s)
        return header + b"".join(read_resp(s) for _ in range(int(header[1:-2])))

    def test_config_get_dir_like_the_tester(self):
        d = self.dir.encode()
        self.assertEqual(self.config_get(b"dir"), b"*2\r\n$3\r\ndir\r\n$%d\r\n%s\r\n" % (len(d), d))

    def test_config_get_dbfilename(self):
        self.assertEqual(self.config_get(b"dbfilename"), b"*2\r\n$10\r\ndbfilename\r\n$8\r\npear.rdb\r\n")


# The CodeCrafters tester's file (written with the Go library hdt3213/rdb): version 0011,
# two metadata pairs, one key, then a real CRC64, little-endian
_CODECRAFTERS_BODY = bytes.fromhex(
    "524544495330303131"  # REDIS0011
    "fa0972656469732d76657205372e322e30"  # redis-ver 7.2.0
    "fa0a72656469732d62697473c040"  # redis-bits 64
    "fe00fb0100"  # database 0: 1 key, 0 with an expiry
    "0003666f6f03626172"  # foo = bar
    "ff"
)
CODECRAFTERS_RDB = _CODECRAFTERS_BODY + struct.pack("<Q", crc64(_CODECRAFTERS_BODY))


class TestRdbStage2ReadKey(RespServerTestCase):
    """RDB persistence, stage jz6: the server loads the tester's RDB file at startup, and
    KEYS * lists its key. A missing file is an empty database."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="rdbfiles")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def start(self, rdb: bytes | None) -> None:
        if rdb is not None:
            with open(os.path.join(self.dir, "dump.rdb"), "wb") as f:
                f.write(rdb)
        self.port = free_port()
        self.proc = launch("--port", str(self.port), "--dir", self.dir, "--dbfilename", "dump.rdb")
        self.addCleanup(self.stop_server)
        wait_for_port(self.proc, self.port)

    def call(self, *args: bytes) -> bytes:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(*args))
        first = recv_line(s)
        if first.startswith(b"*"):
            return first + b"".join(read_resp(s) for _ in range(int(first[1:-2])))
        return first if not first.startswith(b"$") or first.startswith(b"$-") else first + recv_exact(s, int(first[1:-2]) + 2)

    def test_keys_star_like_the_tester(self):
        self.start(CODECRAFTERS_RDB)
        self.assertEqual(self.call(b"KEYS", b"*"), b"*1\r\n$3\r\nfoo\r\n")

    def test_the_loaded_value_can_be_read(self):
        # Stage gc6 sends GET for the key
        self.start(CODECRAFTERS_RDB)
        self.assertEqual(self.call(b"GET", b"foo"), b"$3\r\nbar\r\n")

    def test_missing_file_is_an_empty_database(self):
        self.start(None)
        self.assertEqual(self.call(b"KEYS", b"*"), b"*0\r\n")

    def test_a_file_written_by_redis(self):
        with open(os.path.join(os.path.dirname(__file__), "data", "redis-8.4-one-key.rdb"), "rb") as f:
            self.start(f.read())
        self.assertEqual(self.call(b"KEYS", b"*"), b"*1\r\n$3\r\nfoo\r\n")

    def test_a_file_with_a_wrong_checksum_stops_the_server(self):
        with open(os.path.join(self.dir, "dump.rdb"), "wb") as f:
            f.write(CODECRAFTERS_RDB.replace(b"\x03bar", b"\x03baz"))
        proc = launch("--port", str(free_port()), "--dir", self.dir, "--dbfilename", "dump.rdb")
        out, err = proc.communicate(timeout=5)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("wrong RDB checksum", err)

    def test_a_corrupt_file_stops_the_server(self):
        # Like Redis: refuse to start rather than serve part of the data
        with open(os.path.join(self.dir, "dump.rdb"), "wb") as f:
            f.write(CODECRAFTERS_RDB[:-12])
        proc = launch("--port", str(free_port()), "--dir", self.dir, "--dbfilename", "dump.rdb")
        out, err = proc.communicate(timeout=5)
        self.assertEqual(proc.returncode, 1)
        self.assertIn("Fatal error loading the DB", err)


class SnapshotServerTestCase(RespServerTestCase):
    """A server whose --dir is a fresh temp directory, and a client to talk to it."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="snapshot")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def start(self) -> socket.socket:
        self.port = free_port()
        self.proc = launch("--port", str(self.port), "--dir", self.dir)
        self.addCleanup(self.stop_server)
        wait_for_port(self.proc, self.port)
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def call(self, s: socket.socket, *args: bytes) -> bytes:
        s.sendall(resp_cmd(*args))
        first = recv_line(s)
        if first.startswith(b"*"):
            return first + b"".join(read_resp(s) for _ in range(int(first[1:-2])))
        if first.startswith(b"$") and not first.startswith(b"$-"):
            return first + recv_exact(s, int(first[1:-2]) + 2)
        return first


class TestSnapshot(SnapshotServerTestCase):
    """SET some keys, SAVE, stop the server, start it again from the same file: the keys and
    their TTLs are back, and a key whose TTL ran out in between is not."""

    def test_keys_survive_a_restart(self):
        s = self.start()
        self.call(s, b"SET", b"plain", b"1")
        self.call(s, b"SET", b"long", b"2", b"PX", b"600000")
        self.call(s, b"SET", b"short", b"3", b"PX", b"200")
        self.assertEqual(self.call(s, b"SAVE"), b"+OK\r\n")
        self.assertEqual(os.listdir(self.dir), ["dump.rdb"])
        self.stop_server()
        time.sleep(0.3)  # "short" expires while the server is down

        s = self.start()
        self.assertEqual(self.call(s, b"GET", b"plain"), b"$1\r\n1\r\n")
        self.assertEqual(self.call(s, b"GET", b"long"), b"$1\r\n2\r\n")
        self.assertEqual(self.call(s, b"GET", b"short"), b"$-1\r\n")

    def test_without_save_nothing_survives(self):
        s = self.start()
        self.call(s, b"SET", b"plain", b"1")
        self.stop_server()
        s = self.start()
        self.assertEqual(self.call(s, b"KEYS", b"*"), b"*0\r\n")
        self.assertEqual(os.listdir(self.dir), [])


class TestBackgroundSave(SnapshotServerTestCase):
    """BGSAVE with a real fork: the server keeps answering while the child writes, refuses a
    second save until the child is done, then LASTSAVE moves and a restart loads the file."""

    def fill(self, s: socket.socket, n: int) -> None:
        # Enough keys that the child takes a while to write them (~0.5 s for 100,000)
        for start in range(0, n, 1000):
            s.sendall(b"".join(resp_cmd(b"SET", b"key:%d" % i, b"value") for i in range(start, min(start + 1000, n))))
            recv_exact(s, 5 * (min(start + 1000, n) - start))  # 1000 x "+OK\r\n"

    def wait_for_lastsave_after(self, s: socket.socket, before: bytes, timeout: float = 5.0) -> bytes:
        deadline = time.time() + timeout
        while time.time() < deadline:
            now = self.call(s, b"LASTSAVE")
            if now != before:
                return now
            time.sleep(0.05)
        self.fail("LASTSAVE never changed: the parent didn't notice the child finish")

    def test_bgsave_then_restart(self):
        s = self.start()
        self.call(s, b"SET", b"plain", b"1")
        self.call(s, b"SET", b"long", b"2", b"PX", b"600000")
        time.sleep(1.1)  # so LASTSAVE (whole seconds) can show the save
        before = self.call(s, b"LASTSAVE")
        self.assertEqual(self.call(s, b"BGSAVE"), b"+Background saving started\r\n")
        self.wait_for_lastsave_after(s, before)
        self.assertEqual(os.listdir(self.dir), ["dump.rdb"])
        self.stop_server()

        s = self.start()
        self.assertEqual(self.call(s, b"GET", b"plain"), b"$1\r\n1\r\n")
        self.assertEqual(self.call(s, b"GET", b"long"), b"$1\r\n2\r\n")

    def test_the_server_keeps_answering_while_the_child_writes(self):
        s = self.start()
        self.fill(s, 100_000)
        time.sleep(1.1)
        before = self.call(s, b"LASTSAVE")
        self.assertEqual(self.call(s, b"BGSAVE"), b"+Background saving started\r\n")

        # The child is still writing: everything below is answered at once, by the parent
        t = time.perf_counter()
        self.assertEqual(self.call(s, b"PING"), b"+PONG\r\n")
        self.assertEqual(self.call(s, b"BGSAVE"), b"-ERR Background save already in progress\r\n")
        self.assertEqual(self.call(s, b"SAVE"), b"-ERR Background save already in progress\r\n")
        self.assertEqual(self.call(s, b"BGSAVE", b"NOW"), b"-ERR syntax error\r\n")
        self.assertEqual(self.call(s, b"LASTSAVE"), before)
        self.assertEqual(self.call(s, b"GET", b"key:99999"), b"$5\r\nvalue\r\n")
        self.assertLess(time.perf_counter() - t, 0.3, "the parent waited for the child")

        self.wait_for_lastsave_after(s, before)
        self.assertEqual(self.call(s, b"BGSAVE"), b"+Background saving started\r\n")  # free again


class TestAutomaticSave(SnapshotServerTestCase):
    """With --save "1 1", a server saves by itself about 2 s after a write, with no client
    sending anything; then a restart has the key. No write, or --save "", means no file."""

    def start_with(self, *flags: str) -> socket.socket:
        self.port = free_port()
        self.proc = launch("--port", str(self.port), "--dir", self.dir, *flags)
        self.addCleanup(self.stop_server)
        wait_for_port(self.proc, self.port)
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def wait_for_file(self, seconds: float) -> bool:
        # Watch the disk, not the server: asking the server would wake its loop
        deadline = time.time() + seconds
        while time.time() < deadline:
            if os.path.exists(os.path.join(self.dir, "dump.rdb")):
                return True
            time.sleep(0.05)
        return False

    def test_saves_by_itself_and_the_restart_has_the_key(self):
        s = self.start_with("--save", "1 1")
        self.assertEqual(self.call(s, b"SET", b"k", b"v"), b"+OK\r\n")
        self.assertTrue(self.wait_for_file(4), "no automatic save")
        time.sleep(0.3)  # let the parent notice the child finish
        self.proc.kill()
        out, _ = self.proc.communicate(timeout=5)
        self.assertIn("1 changes in 1 seconds. Saving...", out)
        self.assertIn("Background saving terminated with success", out)
        s = self.start_with("--save", "1 1")
        self.assertEqual(self.call(s, b"GET", b"k"), b"$1\r\nv\r\n")

    def test_no_write_no_save(self):
        self.start_with("--save", "1 1")
        self.assertFalse(self.wait_for_file(3))

    def test_save_points_turned_off(self):
        s = self.start_with("--save", "")
        self.call(s, b"SET", b"k", b"v")
        self.assertFalse(self.wait_for_file(3))


class TestReplicationStage2Info(RespServerTestCase):
    """Replication, stage YE5: started with --port, the server answers "info replication"
    (sent lower case, as redis-cli sends it) with a bulk string holding role:master."""

    def test_info_replication_like_the_tester(self):
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(b"info", b"replication"))
        reply = read_resp(s)
        self.assertTrue(reply.startswith(b"$"), reply)
        lines = reply.split(b"\r\n")[1:]
        self.assertIn(b"role:master", lines)


class TestReplicationStage3Replicaof(unittest.TestCase):
    """Replication, stage HC6: started with --replicaof, INFO replication says role:slave.
    Nothing connects to the master yet, so the master's port needn't exist."""

    def start(self, *flags: str):
        port = free_port()
        proc = launch("--port", str(port), "--dir", tempfile.mkdtemp(), *flags)
        self.addCleanup(lambda: (proc.poll() is None and proc.kill(), proc.communicate(timeout=5)))
        return proc, port

    def info_replication(self, *flags: str) -> list[bytes]:
        proc, port = self.start(*flags)
        wait_for_port(proc, port)
        s = socket.create_connection(("127.0.0.1", port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(b"INFO", b"replication"))
        return read_resp(s).split(b"\r\n")[1:]

    def test_like_the_tester(self):
        self.assertIn(b"role:slave", self.info_replication("--replicaof", f"localhost {free_port()}"))

    def test_two_words(self):
        self.assertIn(b"role:slave", self.info_replication("--replicaof", "localhost", str(free_port())))

    def test_without_the_flag_still_a_master(self):
        self.assertIn(b"role:master", self.info_replication())

    def test_no_one_is_a_master(self):
        self.assertIn(b"role:master", self.info_replication("--replicaof", "no one"))

    def test_a_bad_value_stops_the_server_like_redis(self):
        for value, message in [("localhost abc", "Invalid master port"), ("localhost", "wrong number of arguments")]:
            with self.subTest(value=value):
                proc, _ = self.start("--replicaof", value)
                out, err = proc.communicate(timeout=10)
                self.assertEqual(proc.returncode, 1)
                self.assertIn(message, err)


class TestReplicationStage4IdAndOffset(RespServerTestCase):
    """Replication, stage XC1: INFO replication has role:master, a 40-character alphanumeric
    master_replid and master_repl_offset:0. A restarted server has a different ID."""

    def info(self) -> dict[bytes, bytes]:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(b"INFO", b"replication"))
        return dict(l.split(b":", 1) for l in read_resp(s).split(b"\r\n")[1:] if b":" in l)

    def test_like_the_tester(self):
        fields = self.info()
        self.assertEqual(fields[b"role"], b"master")
        self.assertEqual(len(fields[b"master_replid"]), 40)
        self.assertTrue(fields[b"master_replid"].isalnum())
        self.assertEqual(fields[b"master_repl_offset"], b"0")

    def test_the_id_stays_the_same_while_running_and_changes_on_restart(self):
        first = self.info()[b"master_replid"]
        self.assertEqual(self.info()[b"master_replid"], first)
        self.stop_server()
        self.setUp()
        self.assertNotEqual(self.info()[b"master_replid"], first)


class TestReplicationStage5Ping(unittest.TestCase):
    """Replication, stage GL7: started with --replicaof, the server connects to the master
    (here a socket the test controls) and sends PING as a RESP array; then it serves clients."""

    def setUp(self):
        self.master = socket.socket()
        self.master.bind(("127.0.0.1", 0))
        self.master.listen(5)
        self.master.settimeout(10)
        self.addCleanup(self.master.close)

    def start(self) -> tuple:
        port = free_port()
        proc = launch("--port", str(port), "--dir", tempfile.mkdtemp(),
                      "--replicaof", f"localhost {self.master.getsockname()[1]}")
        self.addCleanup(lambda: (proc.poll() is None and proc.kill(), proc.communicate(timeout=5)))
        return proc, port

    def test_like_the_tester(self):
        proc, port = self.start()
        conn, _ = self.master.accept()
        self.addCleanup(conn.close)
        conn.settimeout(5)
        self.assertEqual(recv_exact(conn, 14), b"*1\r\n$4\r\nPING\r\n")
        conn.sendall(b"+PONG\r\n")
        # Stage EH4: the two REPLCONFs, with the replica's own --port
        listening = b"*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$%d\r\n%d\r\n" % (len(str(port)), port)
        self.assertEqual(recv_exact(conn, len(listening)), listening)
        conn.sendall(b"+OK\r\n")
        capa = b"*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"
        self.assertEqual(recv_exact(conn, len(capa)), capa)
        conn.sendall(b"+OK\r\n")
        # Stage JU6: PSYNC ? -1
        psync = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"
        self.assertEqual(recv_exact(conn, len(psync)), psync)
        # Stage YG4: the file follows the line (the tester's empty RDB, 88 bytes)
        empty_rdb = bytes.fromhex(
            "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa0563"
            "74696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2")
        conn.sendall(b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n$88\r\n" + empty_rdb)
        # The handshake done, the event loop starts and clients are served
        wait_for_port(proc, port)
        s = socket.create_connection(("127.0.0.1", port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(b"PING"))
        self.assertEqual(recv_line(s), b"+PONG\r\n")
        self.master.settimeout(0.5)
        with self.assertRaises(socket.timeout):
            self.master.accept()  # one connection, no second one

    def test_a_master_that_hangs_up_does_not_stop_the_replica(self):
        proc, port = self.start()
        conn, _ = self.master.accept()
        conn.close()
        wait_for_port(proc, port)
        s = socket.create_connection(("127.0.0.1", port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(b"INFO", b"replication"))
        self.assertIn(b"role:slave", read_resp(s))


class TestReplicationStage13ReplicaAppliesTheStream(unittest.TestCase):
    """Replication, stage YG4: the tester plays the master. After the handshake it sends the
    empty RDB file, then SET foo 1, SET bar 2, SET baz 3 (maybe all in one segment); then it
    GETs them from the replica as an ordinary client. The replica never replies to its master."""

    EMPTY_RDB = bytes.fromhex(
        "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa0563"
        "74696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2")

    def setUp(self):
        self.master = socket.socket()
        self.master.bind(("127.0.0.1", 0))
        self.master.listen(1)
        self.master.settimeout(10)
        self.addCleanup(self.master.close)
        self.port = free_port()
        proc = launch("--port", str(self.port), "--dir", tempfile.mkdtemp(),
                      "--replicaof", f"127.0.0.1 {self.master.getsockname()[1]}")
        self.addCleanup(lambda: (proc.poll() is None and proc.kill(), proc.communicate(timeout=5)))
        self.proc = proc

    def handshake(self, after_fullresync: bytes) -> socket.socket:
        conn, _ = self.master.accept()
        self.addCleanup(conn.close)
        conn.settimeout(5)
        buf = b""
        for reply in (b"+PONG\r\n", b"+OK\r\n", b"+OK\r\n", b"+FULLRESYNC " + b"8" * 40 + b" 0\r\n" + after_fullresync):
            while (parsed := self.parse(buf)) is None:
                buf += conn.recv(1024)
            buf = buf[parsed:]
            conn.sendall(reply)
        return conn

    @staticmethod
    def parse(buf: bytes) -> int | None:
        from pyredis.resp.protocol import try_parse
        result = try_parse(bytearray(buf))
        return None if result is None else result[1]

    def get(self, key: bytes) -> bytes:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(b"GET", key))
        return read_resp(s)

    def test_like_the_tester_all_in_one_segment(self):
        stream = resp_cmd(b"SET", b"foo", b"1") + resp_cmd(b"SET", b"bar", b"2") + resp_cmd(b"SET", b"baz", b"3")
        conn = self.handshake(b"$88\r\n" + self.EMPTY_RDB + stream)
        wait_for_port(self.proc, self.port)
        deadline = time.time() + 5
        while self.get(b"baz") != b"$1\r\n3\r\n" and time.time() < deadline:
            time.sleep(0.05)
        self.assertEqual([self.get(k) for k in (b"foo", b"bar", b"baz")], [b"$1\r\n1\r\n", b"$1\r\n2\r\n", b"$1\r\n3\r\n"])
        self.assertEqual(sent_besides_acks(conn, 0.5), b"")  # not a single +OK back to the master

    def test_commands_sent_later_are_applied_too(self):
        conn = self.handshake(b"$88\r\n" + self.EMPTY_RDB)
        wait_for_port(self.proc, self.port)
        conn.sendall(resp_cmd(b"SET", b"later", b"yes"))
        deadline = time.time() + 5
        while self.get(b"later") != b"$3\r\nyes\r\n" and time.time() < deadline:
            time.sleep(0.05)
        self.assertEqual(self.get(b"later"), b"$3\r\nyes\r\n")


class TestReplicationStage14And15Acks(unittest.TestCase):
    """Replication, stages XV6 and YD3: the master (the tester) sends REPLCONF GETACK *, and the
    replica answers REPLCONF ACK <offset>: the bytes of every command it processed from the
    master before that GETACK. Nothing else is ever answered."""

    setUp = TestReplicationStage13ReplicaAppliesTheStream.setUp
    handshake = TestReplicationStage13ReplicaAppliesTheStream.handshake
    parse = staticmethod(TestReplicationStage13ReplicaAppliesTheStream.parse)
    EMPTY_RDB = TestReplicationStage13ReplicaAppliesTheStream.EMPTY_RDB

    def ack(self, offset: int) -> bytes:
        return resp_cmd(b"REPLCONF", b"ACK", str(offset).encode())

    def test_ack_0_like_the_tester(self):
        conn = self.handshake(b"$88\r\n" + self.EMPTY_RDB)
        conn.sendall(resp_cmd(b"replconf", b"getack", b"*"))
        self.assertEqual(recv_exact(conn, len(self.ack(0))), self.ack(0))

    def test_offsets_like_the_tester(self):
        conn = self.handshake(b"$88\r\n" + self.EMPTY_RDB)
        getack = resp_cmd(b"REPLCONF", b"GETACK", b"*")
        for sent, offset in [(getack, 0), (resp_cmd(b"PING") + getack, 51),
                             (resp_cmd(b"SET", b"foo", b"1") + resp_cmd(b"SET", b"bar", b"2") + getack, 146)]:
            conn.sendall(sent)
            self.assertEqual(recv_exact(conn, len(self.ack(offset))), self.ack(offset))
        self.assertEqual(sent_besides_acks(conn, 0.5), b"")  # nothing for the PING or the SETs

    def test_an_ack_every_second_without_being_asked(self):
        # The first a second after the link comes up, so the tester's GETACKs, right after the
        # handshake, get their replies alone; then one a second, with the offset processed so far
        conn = self.handshake(b"$88\r\n" + self.EMPTY_RDB)
        conn.settimeout(0.7)
        with self.assertRaises(socket.timeout):
            conn.recv(10)
        conn.settimeout(3)
        self.assertEqual(recv_exact(conn, len(self.ack(0))), self.ack(0))
        conn.sendall(resp_cmd(b"PING"))  # 14 bytes of stream, never answered
        start = time.monotonic()
        self.assertEqual(recv_exact(conn, len(self.ack(14))), self.ack(14))
        self.assertGreater(time.monotonic() - start, 0.5, "about a second after the last one")


class TestReplicationStage8Replconf(RespServerTestCase):
    """Replication, stage FJ0: Pyredis as the master. The tester plays a replica: PING, then
    REPLCONF listening-port <PORT>, then REPLCONF capa psync2, expecting +PONG, +OK, +OK."""

    def connect(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def test_like_the_tester(self):
        s = self.connect()
        s.sendall(resp_cmd(b"PING"))
        self.assertEqual(recv_line(s), b"+PONG\r\n")
        s.sendall(resp_cmd(b"REPLCONF", b"listening-port", str(self.port).encode()))
        self.assertEqual(recv_line(s), b"+OK\r\n")
        s.sendall(resp_cmd(b"REPLCONF", b"capa", b"psync2"))
        self.assertEqual(recv_line(s), b"+OK\r\n")

    def test_like_a_real_redis_replica(self):
        # Redis sends both REPLCONFs at once, the second with two pairs (recorded earlier)
        s = self.connect()
        s.sendall(resp_cmd(b"REPLCONF", b"listening-port", b"6380") + resp_cmd(b"REPLCONF", b"capa", b"eof", b"capa", b"psync2"))
        self.assertEqual(recv_exact(s, 10), b"+OK\r\n+OK\r\n")
        s.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            s.recv(10)  # nothing more: one reply per command


class TestReplicationStage9Psync(RespServerTestCase):
    """Replication, stage VM3: after the handshake the tester sends PSYNC ? -1 and expects
    +FULLRESYNC <REPL_ID> 0, where REPL_ID is the master's own ID from INFO replication."""

    def connect(self) -> socket.socket:
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        return s

    def master_replid(self) -> bytes:
        s = self.connect()
        s.sendall(resp_cmd(b"INFO", b"replication"))
        fields = dict(l.split(b":", 1) for l in read_resp(s).split(b"\r\n")[1:] if b":" in l)
        return fields[b"master_replid"]

    def test_like_the_tester(self):
        s = self.connect()
        for command, reply in [((b"PING",), b"+PONG\r\n"),
                               ((b"REPLCONF", b"listening-port", str(self.port).encode()), b"+OK\r\n"),
                               ((b"REPLCONF", b"capa", b"psync2"), b"+OK\r\n")]:
            s.sendall(resp_cmd(*command))
            self.assertEqual(recv_line(s), reply)
        s.sendall(resp_cmd(b"PSYNC", b"?", b"-1"))
        self.assertEqual(recv_line(s), b"+FULLRESYNC " + self.master_replid() + b" 0\r\n")

    def test_a_pyredis_replica_adopts_this_masters_id(self):
        # Both halves of the handshake are Pyredis: the replica's INFO shows the master's ID
        replica_port = free_port()
        replica = launch("--port", str(replica_port), "--dir", tempfile.mkdtemp(),
                         "--replicaof", f"127.0.0.1 {self.port}")
        self.addCleanup(lambda: (replica.poll() is None and replica.kill(), replica.communicate(timeout=5)))
        wait_for_port(replica, replica_port)
        s = socket.create_connection(("127.0.0.1", replica_port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(resp_cmd(b"INFO", b"replication"))
        lines = read_resp(s).split(b"\r\n")
        self.assertIn(b"role:slave", lines)
        self.assertIn(b"master_replid:" + self.master_replid(), lines)


class TestReplicationStage10RdbFile(unittest.TestCase):
    """Replication, stage CF8: after +FULLRESYNC the master sends its data as an RDB file,
    $<len>\r\n<file>, with no \r\n after it. The tester parses the file, then fails on any
    extra byte. Its own --dir, so the database is empty (the repo root has a dump.rdb)."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.port = free_port()
        proc = launch("--port", str(self.port), "--dir", self.dir)
        self.addCleanup(lambda: (proc.poll() is None and proc.kill(), proc.communicate(timeout=5)))
        wait_for_port(proc, self.port)

    def handshake(self) -> tuple[socket.socket, bytes]:
        # The tester's steps; returns the connection and the RDB file
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        for command, reply in [((b"PING",), b"+PONG\r\n"),
                               ((b"REPLCONF", b"listening-port", str(self.port).encode()), b"+OK\r\n"),
                               ((b"REPLCONF", b"capa", b"eof", b"capa", b"psync2"), b"+OK\r\n")]:
            s.sendall(resp_cmd(*command))
            self.assertEqual(recv_line(s), reply)
        s.sendall(resp_cmd(b"PSYNC", b"?", b"-1"))
        self.assertRegex(recv_line(s), rb"^\+FULLRESYNC [A-Za-z0-9]{40} 0\r\n$")
        header = recv_line(s)
        self.assertRegex(header, rb"^\$[0-9]+\r\n$")
        n = int(header[1:-2])
        file = recv_exact(s, n)
        self.assertEqual(len(file), n)
        return s, file

    def test_like_the_tester(self):
        s, file = self.handshake()
        self.assertTrue(file.startswith(b"REDIS0012"))  # the tester's parser takes versions up to 12
        self.assertEqual(rdb_parse(file), [])  # valid, and empty
        s.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            s.recv(10)  # no \r\n after the file, nor anything else; the connection stays open

    def test_the_file_holds_the_masters_keys(self):
        c = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(c.close)
        c.sendall(resp_cmd(b"SET", b"fruit", b"apple"))
        self.assertEqual(recv_line(c), b"+OK\r\n")
        _, file = self.handshake()
        self.assertEqual([(e.key, e.value) for e in rdb_parse(file)], [(b"fruit", b"apple")])

    @unittest.skipUnless(shutil.which("redis-check-rdb"), "needs redis-check-rdb (Redis's own file checker)")
    def test_redis_checks_the_file_as_valid(self):
        _, file = self.handshake()
        path = os.path.join(self.dir, "received.rdb")
        with open(path, "wb") as f:
            f.write(file)
        r = subprocess.run(["redis-check-rdb", path], capture_output=True, text=True, timeout=10)
        self.assertIn("RDB looks OK", r.stdout + r.stderr)


class TestReplicationStage11Propagation(TestReplicationStage10RdbFile):
    """Replication, stage ZN8: after the file, the tester sends SET foo 1, SET bar 2, SET baz 3
    from another client and expects them, in order, as RESP arrays, on the replication
    connection. (Inherits the handshake; its own tests run again here, harmlessly.)"""

    def client(self) -> socket.socket:
        c = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(c.close)
        return c

    def stream(self, s: socket.socket, n: int) -> bytes:
        return recv_exact(s, n)

    def test_writes_are_propagated_like_the_tester_expects(self):
        s, _ = self.handshake()
        c = self.client()
        for k, v in [(b"foo", b"1"), (b"bar", b"2"), (b"baz", b"3")]:
            c.sendall(resp_cmd(b"SET", k, v))
            self.assertEqual(recv_line(c), b"+OK\r\n")
        expected = resp_cmd(b"SET", b"foo", b"1") + resp_cmd(b"SET", b"bar", b"2") + resp_cmd(b"SET", b"baz", b"3")
        self.assertEqual(self.stream(s, len(expected)), expected)

    def test_reads_are_not_propagated(self):
        s, _ = self.handshake()
        c = self.client()
        for command in [(b"GET", b"foo"), (b"PING",), (b"ECHO", b"x")]:
            c.sendall(resp_cmd(*command))
            recv_line(c)
        c.sendall(resp_cmd(b"SET", b"last", b"1"))
        recv_line(c)
        expected = resp_cmd(b"SET", b"last", b"1")
        self.assertEqual(self.stream(s, len(expected)), expected)  # nothing before it

    def test_an_ack_from_the_replica_gets_no_reply(self):
        s, _ = self.handshake()
        s.sendall(resp_cmd(b"REPLCONF", b"ACK", b"0"))
        s.settimeout(0.3)
        with self.assertRaises(socket.timeout):
            s.recv(10)


class TestReplicationStage12ManyReplicas(unittest.TestCase):
    """Replication, stage HD5: several replicas each do the handshake and get the file; then
    every one of them receives SET foo 1, SET bar 2, SET baz 3, in order."""

    setUp = TestReplicationStage10RdbFile.setUp
    handshake = TestReplicationStage10RdbFile.handshake
    EXPECTED = resp_cmd(b"SET", b"foo", b"1") + resp_cmd(b"SET", b"bar", b"2") + resp_cmd(b"SET", b"baz", b"3")

    def set_three(self) -> None:
        c = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(c.close)
        for k, v in [(b"foo", b"1"), (b"bar", b"2"), (b"baz", b"3")]:
            c.sendall(resp_cmd(b"SET", k, v))
            self.assertEqual(recv_line(c), b"+OK\r\n")

    def test_like_the_tester(self):
        replicas = [self.handshake()[0] for _ in range(3)]
        self.set_three()
        for i, s in enumerate(replicas):
            with self.subTest(replica=i):
                self.assertEqual(recv_exact(s, len(self.EXPECTED)), self.EXPECTED)

    def test_replicas_arriving_together_all_get_their_file_and_the_writes(self):
        # Some arrive while the first one's fork is still running: they wait for the next fork
        done, errors = {}, []

        def replica(i):
            try:
                done[i] = self.handshake()[0]
            except Exception as e:  # reported below: a thread's assertion wouldn't fail the test
                errors.append(e)

        threads = [threading.Thread(target=replica, args=(i,)) for i in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(15)
        self.assertEqual((errors, sorted(done)), ([], [0, 1, 2]))
        self.set_three()
        for i, s in sorted(done.items()):
            with self.subTest(replica=i):
                self.assertEqual(recv_exact(s, len(self.EXPECTED)), self.EXPECTED)


class TestReplicationStage16And17Wait(unittest.TestCase):
    """Replication, stages MY8 and TU8: WAIT numreplicas timeout, before any write. With no
    replicas the tester expects :0 at once; with several connected (their number is random) it
    expects that number, whatever numreplicas asks for."""

    setUp = TestReplicationStage10RdbFile.setUp
    handshake = TestReplicationStage10RdbFile.handshake

    def wait(self, *args: bytes) -> bytes:
        c = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(c.close)
        c.sendall(resp_cmd(b"WAIT", *args))
        return recv_line(c)

    def test_no_replicas_replies_zero_at_once(self):
        start = time.monotonic()
        self.assertEqual(self.wait(b"0", b"60000"), b":0\r\n")
        self.assertLess(time.monotonic() - start, 1.0)

    def test_replies_with_the_number_of_connected_replicas(self):
        replicas = [self.handshake()[0] for _ in range(4)]
        for asked in (b"3", b"4", b"9"):
            with self.subTest(numreplicas=asked):
                self.assertEqual(self.wait(asked, b"500"), b":4\r\n")
        self.assertEqual(len(replicas), 4)

    def test_a_replica_that_leaves_is_no_longer_counted(self):
        replicas = [self.handshake()[0] for _ in range(3)]
        replicas[0].close()
        deadline = time.monotonic() + 3
        while self.wait(b"0", b"0") != b":2\r\n" and time.monotonic() < deadline:
            time.sleep(0.05)  # until the master's loop has seen the connection close
        self.assertEqual(self.wait(b"0", b"0"), b":2\r\n")


class TestReplicationStage18WaitAfterWrites(unittest.TestCase):
    """Replication, stage NA2: after writes, WAIT sends REPLCONF GETACK * to the replicas and
    replies once enough of them have acked the client's writes, or at the timeout, with the
    number that have. The tester's replicas only ACK when asked, and some never do."""

    setUp = TestReplicationStage10RdbFile.setUp
    handshake = TestReplicationStage10RdbFile.handshake
    GETACK = resp_cmd(b"REPLCONF", b"GETACK", b"*")

    def client(self) -> socket.socket:
        c = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(c.close)
        return c

    def write(self, c: socket.socket, replicas, key: bytes, value: bytes) -> None:
        c.sendall(resp_cmd(b"SET", key, value))
        self.assertEqual(recv_line(c), b"+OK\r\n")
        for s in replicas:
            self.assertEqual(recv_exact(s, len(resp_cmd(b"SET", key, value))), resp_cmd(b"SET", key, value))

    def test_like_the_tester(self):
        replicas = [self.handshake()[0] for _ in range(3)]
        c = self.client()
        self.write(c, replicas, b"foo", b"123")
        start = time.monotonic()
        c.sendall(resp_cmd(b"WAIT", b"1", b"500"))
        for s in replicas:
            self.assertEqual(recv_exact(s, len(self.GETACK)), self.GETACK)
        for s in replicas[:2]:
            s.sendall(resp_cmd(b"REPLCONF", b"ACK", b"31"))  # the offset before the GETACK
        self.assertIn(recv_line(c), (b":1\r\n", b":2\r\n"))
        self.assertLess(time.monotonic() - start, 0.4, "answered when the first ACK came, not at the timeout")

        # 3 asked, 2 answer: the timeout decides, and the reply is the number that did
        self.write(c, replicas, b"bar", b"456")
        start = time.monotonic()
        c.sendall(resp_cmd(b"WAIT", b"3", b"500"))
        for s in replicas:
            self.assertEqual(recv_exact(s, len(self.GETACK)), self.GETACK)
        for s in replicas[:2]:
            s.sendall(resp_cmd(b"REPLCONF", b"ACK", b"%d" % (31 + 37 + 31)))
        self.assertEqual(recv_line(c), b":2\r\n")
        self.assertGreaterEqual(time.monotonic() - start, 0.45)

    def test_replies_keep_their_order_behind_a_wait(self):
        replicas = [self.handshake()[0]]
        c = self.client()
        c.sendall(resp_cmd(b"SET", b"foo", b"123") + resp_cmd(b"WAIT", b"1", b"2000") + resp_cmd(b"PING"))
        self.assertEqual(recv_line(c), b"+OK\r\n")
        recv_exact(replicas[0], len(resp_cmd(b"SET", b"foo", b"123")) + len(self.GETACK))
        replicas[0].sendall(resp_cmd(b"REPLCONF", b"ACK", b"31"))
        self.assertEqual(recv_line(c), b":1\r\n")
        self.assertEqual(recv_line(c), b"+PONG\r\n")

    def test_timeout_zero_waits_until_enough_replicas_ack(self):
        replicas = [self.handshake()[0]]
        c = self.client()
        self.write(c, replicas, b"foo", b"123")
        c.sendall(resp_cmd(b"WAIT", b"1", b"0"))
        self.assertEqual(recv_exact(replicas[0], len(self.GETACK)), self.GETACK)
        c.settimeout(0.7)
        with self.assertRaises(socket.timeout):
            c.recv(10)
        replicas[0].sendall(resp_cmd(b"REPLCONF", b"ACK", b"31"))
        c.settimeout(3)
        self.assertEqual(recv_line(c), b":1\r\n")

    def test_a_client_that_leaves_while_waiting_does_not_disturb_the_server(self):
        replicas = [self.handshake()[0]]
        c = self.client()
        self.write(c, replicas, b"foo", b"123")
        c.sendall(resp_cmd(b"WAIT", b"1", b"2000"))
        recv_exact(replicas[0], len(self.GETACK))
        c.close()
        time.sleep(0.2)
        replicas[0].sendall(resp_cmd(b"REPLCONF", b"ACK", b"31"))
        other = self.client()
        other.sendall(resp_cmd(b"PING") + resp_cmd(b"WAIT", b"0", b"0"))
        self.assertEqual(recv_line(other), b"+PONG\r\n")
        self.assertEqual(recv_line(other), b":1\r\n")


@unittest.skipUnless(shutil.which("redis-server") and shutil.which("redis-cli"), "needs redis-server and redis-cli")
class TestARealRedisReplica(unittest.TestCase):
    """A throwaway redis-server (8.4 here) replicating from Pyredis: it loads the RDB file, then
    applies the stream. It sends REPLCONF ACK every second, so a reply would make it drop
    the link: still up after a few seconds means the ACKs were left unanswered."""

    def setUp(self):
        self.master_port, self.replica_port = free_port(), free_port()
        master_dir, replica_dir = tempfile.mkdtemp(), tempfile.mkdtemp()
        for d in (master_dir, replica_dir):
            self.addCleanup(shutil.rmtree, d, True)
        master = launch("--port", str(self.master_port), "--dir", master_dir)
        self.addCleanup(lambda: (master.poll() is None and master.kill(), master.communicate(timeout=5)))
        wait_for_port(master, self.master_port)
        self.redis(self.master_port, "SET", "before", "the-file")
        replica = subprocess.Popen(
            ["redis-server", "--port", str(self.replica_port), "--dir", replica_dir, "--save", "",
             "--replicaof", "127.0.0.1", str(self.master_port), "--repl-rdb-channel", "no",
             "--logfile", os.path.join(replica_dir, "replica.log")])
        self.addCleanup(lambda: (replica.poll() is None and replica.kill(), replica.wait(timeout=5)))

    def redis(self, port: int, *args: str) -> str:
        return subprocess.run(["redis-cli", "-p", str(port), *args], capture_output=True, text=True, timeout=10).stdout.strip()

    def wait_for(self, key: str, value: str) -> None:
        deadline = time.time() + 10
        while time.time() < deadline:
            if self.redis(self.replica_port, "GET", key) == value:
                return
            time.sleep(0.1)
        self.fail(f"the replica never had {key}={value}")

    def test_the_file_then_the_stream_and_the_link_stays_up(self):
        self.wait_for("before", "the-file")      # from the RDB file
        self.redis(self.master_port, "SET", "after", "the-stream")
        self.wait_for("after", "the-stream")     # from the stream
        time.sleep(2.5)                          # two ACKs later
        info = self.redis(self.replica_port, "INFO", "replication")
        self.assertIn("master_link_status:up", info)


class TestNoIdleTimeout(RespServerTestCase):
    def test_a_quiet_client_stays_connected(self):
        # Redis: timeout 0. The book server closes clients after 5 s; this one must not
        s = socket.create_connection(("127.0.0.1", self.port), timeout=3)
        self.addCleanup(s.close)
        time.sleep(5.5)
        s.sendall(PING)
        self.assertEqual(recv_line(s), b"+PONG\r\n")


if __name__ == "__main__":
    unittest.main()
