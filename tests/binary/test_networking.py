"""Unit tests for pyredis/binary/networking.py: buffers and the connection state machine,
using a socketpair instead of a real server."""

import os
import select
import socket
import struct
import time
import unittest
from unittest import mock

from pyredis.binary import db, networking
from pyredis.datastructures.dlist import DList
from pyredis.binary.networking import STATE_READ, STATE_WRITE, STATE_DELETE
from pyredis.binary.protocol import ERR_2BIG, ERR_UNKNOWN, MAX_MSG_SIZE
from pyredis.datastructures.zset import ZSet
from tests.helpers import recv_exact
from tests.binary.helpers import (
    BAD_REQ,
    NIL,
    OK,
    frame,
    make_conn,
    quiet,
    read_reply,
    req,
    split_replies,
)

# Any framed reply, for tests that only move bytes around (a NIL reply)
SOME_REPLY = frame(b"\x00")


class TestProcessReadBuffer(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()
        self.conn, self.peer = make_conn()

    def tearDown(self):
        self.conn.con_socket.close()
        self.peer.close()

    def process(self):
        quiet(networking.process_read_buffer, self.conn)

    def test_empty_buffer_does_nothing(self):
        self.process()
        self.assertEqual(self.conn.state, STATE_READ)
        self.assertEqual(self.conn.wbuf, b"")

    def test_incomplete_header_waits(self):
        self.conn.rbuf.extend(b"\x07\x00\x00")  # 3 of 4 header bytes
        self.process()
        self.assertEqual(self.conn.state, STATE_READ)
        self.assertEqual(self.conn.rbuf, b"\x07\x00\x00")  # kept, not dropped
        self.assertEqual(self.conn.wbuf, b"")

    def test_incomplete_body_waits(self):
        data = req(b"set", b"k", b"v")
        self.conn.rbuf.extend(data[:10])  # header + part of the body
        self.process()
        self.assertEqual(self.conn.state, STATE_READ)
        self.assertEqual(len(self.conn.rbuf), 10)
        self.assertEqual(self.conn.wbuf, b"")

    def test_one_complete_request(self):
        self.conn.rbuf.extend(req(b"set", b"k", b"v"))
        self.process()
        self.assertEqual(self.conn.state, STATE_WRITE)
        self.assertEqual(self.conn.rbuf, b"")
        self.assertEqual(split_replies(self.conn.wbuf), [OK])
        self.assertEqual(db.db_get(b"k"), b"v")
        self.assertEqual(db.g_map.size(), 1)

    def test_split_3_then_rest(self):
        data = req(b"set", b"k", b"v")
        self.conn.rbuf.extend(data[:3])
        self.process()
        self.assertEqual(self.conn.state, STATE_READ)
        self.conn.rbuf.extend(data[3:])
        self.process()
        self.assertEqual(self.conn.state, STATE_WRITE)
        self.assertEqual(split_replies(self.conn.wbuf), [OK])

    def test_pipelined_requests_reply_in_order(self):
        self.conn.rbuf.extend(
            req(b"set", b"k", b"v") + req(b"get", b"k") + req(b"get", b"nope")
        )
        self.process()
        self.assertEqual(self.conn.state, STATE_WRITE)
        self.assertEqual(self.conn.rbuf, b"")
        self.assertEqual(split_replies(self.conn.wbuf), [OK, ("str", b"v"), NIL])

    def test_complete_request_then_partial(self):
        partial = req(b"get", b"k")[:6]
        self.conn.rbuf.extend(req(b"set", b"k", b"v") + partial)
        self.process()
        self.assertEqual(self.conn.state, STATE_WRITE)  # reply to first is ready
        self.assertEqual(split_replies(self.conn.wbuf), [OK])
        self.assertEqual(self.conn.rbuf, partial)  # second kept for later

    def test_zero_length_frame_is_bad_request(self):
        self.conn.rbuf.extend(frame(b""))
        self.process()
        self.assertEqual(self.conn.state, STATE_WRITE)
        self.assertEqual(split_replies(self.conn.wbuf), [BAD_REQ])

    def test_malformed_payload_keeps_connection(self):
        self.conn.rbuf.extend(frame(b"Hello, server!") + req(b"get", b"k"))
        self.process()
        self.assertEqual(self.conn.state, STATE_WRITE)
        self.assertEqual(split_replies(self.conn.wbuf), [BAD_REQ, NIL])

    def test_max_size_request_is_accepted(self):
        # nstr + (len + "set") + (len + "k") + (len + value) == MAX_MSG_SIZE
        value = b"x" * (MAX_MSG_SIZE - 4 - 7 - 5 - 4)
        data = req(b"set", b"k", value)
        self.assertEqual(len(data), 4 + MAX_MSG_SIZE)
        self.conn.rbuf.extend(data)
        self.process()
        self.assertEqual(split_replies(self.conn.wbuf), [OK])
        self.assertEqual(db.db_get(b"k"), value)

    def test_oversized_message_marks_delete(self):
        self.conn.rbuf.extend(struct.pack("<I", MAX_MSG_SIZE + 1))
        self.process()
        self.assertEqual(self.conn.state, STATE_DELETE)
        self.assertEqual(self.conn.wbuf, b"")

    def test_command_exception_becomes_error_reply(self):
        with mock.patch.object(
            networking, "process_command", side_effect=RuntimeError("boom")
        ):
            self.conn.rbuf.extend(req(b"get", b"k"))
            self.process()
        self.assertEqual(self.conn.state, STATE_WRITE)
        self.assertEqual(self.conn.rbuf, b"")
        self.assertEqual(
            split_replies(self.conn.wbuf), [("err", ERR_UNKNOWN, b"internal error")]
        )

    def test_command_writing_partial_reply_then_failing(self):
        # Half a reply must not leak out ahead of the error
        def fail_midway(cmd, out):
            out.extend(b"\x02\x05\x00")
            raise RuntimeError("boom")

        with mock.patch.object(networking, "process_command", side_effect=fail_midway):
            self.conn.rbuf.extend(req(b"get", b"k"))
            self.process()
        self.assertEqual(
            split_replies(self.conn.wbuf), [("err", ERR_UNKNOWN, b"internal error")]
        )

    def test_oversized_reply_becomes_2big_error(self):
        def huge_reply(cmd, out):
            out.extend(b"x" * (MAX_MSG_SIZE + 1))

        with mock.patch.object(networking, "process_command", side_effect=huge_reply):
            self.conn.rbuf.extend(req(b"get", b"k"))
            self.process()
        self.assertEqual(self.conn.state, STATE_WRITE)
        self.assertEqual(
            split_replies(self.conn.wbuf), [("err", ERR_2BIG, b"response too large")]
        )

    def test_max_size_reply_is_sent(self):
        # A reply of exactly MAX_MSG_SIZE bytes is allowed
        def max_reply(cmd, out):
            out.extend(
                b"\x02"
                + struct.pack("<I", MAX_MSG_SIZE - 5)
                + b"x" * (MAX_MSG_SIZE - 5)
            )

        with mock.patch.object(networking, "process_command", side_effect=max_reply):
            self.conn.rbuf.extend(req(b"get", b"k"))
            self.process()
        self.assertEqual(
            split_replies(self.conn.wbuf), [("str", b"x" * (MAX_MSG_SIZE - 5))]
        )

    def keys_reply_for(self, n: int) -> tuple:
        # n keys of 8 bytes: each costs 13 bytes in the reply, plus a 5-byte header
        for i in range(n):
            db.db_set(b"key%05d" % i, b"v")
        self.conn.rbuf.extend(req(b"keys"))
        self.process()
        [reply] = split_replies(self.conn.wbuf)
        return reply

    def test_keys_reply_that_fits_is_sent(self):
        # 5 + 13 * 314 = 4087 bytes
        reply = self.keys_reply_for(314)
        self.assertEqual(reply[0], "arr")
        self.assertEqual(len(reply[1]), 314)

    def test_keys_reply_too_big_becomes_2big_error(self):
        # 5 + 13 * 315 = 4100 bytes > MAX_MSG_SIZE
        self.assertEqual(
            self.keys_reply_for(315), ("err", ERR_2BIG, b"response too large")
        )

    def zquery_reply_for(self, limit: int) -> tuple:
        # Members with 4-byte names: each costs 9 bytes (str) + 9 bytes (dbl)
        z = ZSet()
        for i in range(300):
            z.add(b"m%03d" % i, float(i))
        db.db_set(b"z", z)
        self.conn.rbuf.extend(req(b"zquery", b"z", b"-inf", b"", b"0", b"%d" % limit))
        self.process()
        [reply] = split_replies(self.conn.wbuf)
        return reply

    def test_zquery_reply_that_fits_is_sent(self):
        # 5 + 18 * 227 = 4091 bytes
        reply = self.zquery_reply_for(227)
        self.assertEqual(reply[0], "arr")
        self.assertEqual(len(reply[1]), 2 * 227)

    def test_zquery_reply_too_big_becomes_2big_error(self):
        # 5 + 18 * 228 = 4109 bytes > MAX_MSG_SIZE
        self.assertEqual(
            self.zquery_reply_for(228), ("err", ERR_2BIG, b"response too large")
        )


class TestFillBuffer(unittest.TestCase):
    def setUp(self):
        self.conn, self.peer = make_conn()

    def tearDown(self):
        self.conn.con_socket.close()
        self.peer.close()

    def test_no_data_returns_true_without_blocking(self):
        self.assertTrue(networking.fill_buffer(self.conn))
        self.assertEqual(self.conn.rbuf, b"")
        self.assertEqual(self.conn.state, STATE_READ)

    def test_reads_everything_available(self):
        # more than one recv(4096), but small enough to fit the socketpair buffer (~8 KB on macOS)
        data = os.urandom(6000)
        self.peer.sendall(data)
        self.assertTrue(networking.fill_buffer(self.conn))
        self.assertEqual(bytes(self.conn.rbuf), data)

    def test_appends_to_existing_buffer(self):
        data = req(b"set", b"k", b"v")
        self.conn.rbuf.extend(data[:3])
        self.peer.sendall(data[3:])
        networking.fill_buffer(self.conn)
        self.assertEqual(bytes(self.conn.rbuf), data)

    def test_eof_marks_delete(self):
        self.peer.close()
        self.assertFalse(networking.fill_buffer(self.conn))
        self.assertEqual(self.conn.state, STATE_DELETE)

    def test_data_then_eof_keeps_data(self):
        self.peer.sendall(b"abc")
        self.peer.close()
        self.assertFalse(networking.fill_buffer(self.conn))
        self.assertEqual(self.conn.rbuf, b"abc")
        self.assertEqual(self.conn.state, STATE_DELETE)


class TestFlushBuffer(unittest.TestCase):
    def setUp(self):
        self.conn, self.peer = make_conn()

    def tearDown(self):
        self.conn.con_socket.close()
        self.peer.close()

    def test_full_send_returns_to_read(self):
        self.conn.wbuf.extend(SOME_REPLY)
        self.conn.state = STATE_WRITE
        networking.flush_buffer(self.conn)
        self.assertEqual(self.conn.state, STATE_READ)
        self.assertEqual(self.conn.wbuf, b"")
        self.assertEqual(self.conn.wbuf_sent, 0)
        self.assertEqual(recv_exact(self.peer, len(SOME_REPLY)), SOME_REPLY)

    def test_empty_wbuf_returns_to_read(self):
        self.conn.state = STATE_WRITE
        networking.flush_buffer(self.conn)
        self.assertEqual(self.conn.state, STATE_READ)

    def test_partial_send_resumes_without_duplicating_bytes(self):
        # Bigger than the kernel send buffer, so send() must stop partway
        data = os.urandom(8 * 1024 * 1024)
        self.conn.wbuf.extend(data)
        self.conn.state = STATE_WRITE

        networking.flush_buffer(self.conn)
        self.assertEqual(self.conn.state, STATE_WRITE)
        self.assertGreater(self.conn.wbuf_sent, 0)
        self.assertLess(self.conn.wbuf_sent, len(data))

        # Drain the peer and keep flushing, like repeated POLLOUT events would
        received = bytearray()
        self.peer.setblocking(False)
        deadline = time.time() + 10
        while len(received) < len(data) and time.time() < deadline:
            try:
                received.extend(self.peer.recv(1 << 20))
            except BlockingIOError:
                pass
            if self.conn.state == STATE_WRITE:
                networking.flush_buffer(self.conn)

        self.assertEqual(self.conn.state, STATE_READ)
        self.assertEqual(bytes(received), data)

    def test_send_to_closed_peer_raises_oserror(self):
        # connection_io relies on this being an OSError so it can drop the client
        self.peer.close()
        self.conn.wbuf.extend(SOME_REPLY)
        self.conn.state = STATE_WRITE
        with self.assertRaises(OSError):
            networking.flush_buffer(self.conn)


class TestConnectionIO(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()
        networking.idle_list = DList()  # connection_io adds conns to the module-wide list
        self.conn, self.peer = make_conn()
        self.poller = select.poll()
        self.poller.register(self.conn.fd, select.POLLIN)
        self.connections = {self.conn.fd: self.conn}

    def tearDown(self):
        self.conn.con_socket.close()
        self.peer.close()

    def io(self, event):
        quiet(networking.connection_io, self.conn, event, self.poller, self.connections)

    def test_request_reply_cycle(self):
        self.peer.sendall(req(b"set", b"k", b"v"))
        self.io(select.POLLIN)
        # Small reply: process_and_flush sends it right away
        self.assertEqual(self.conn.state, STATE_READ)
        self.assertEqual(read_reply(self.peer), OK)
        self.assertIn(self.conn.fd, self.connections)

    def test_get_reply_carries_value(self):
        self.peer.sendall(req(b"set", b"k", b"hello") + req(b"get", b"k"))
        self.io(select.POLLIN)
        self.assertEqual(read_reply(self.peer), OK)
        self.assertEqual(read_reply(self.peer), ("str", b"hello"))

    def test_pollerr_removes_connection(self):
        fd = self.conn.fd
        self.io(select.POLLERR)
        self.assertNotIn(fd, self.connections)
        self.assertEqual(self.conn.con_socket.fileno(), -1)  # closed

    def test_eof_removes_connection(self):
        fd = self.conn.fd
        self.peer.close()
        self.io(select.POLLIN)
        self.assertNotIn(fd, self.connections)

    def test_data_then_eof_drops_request_and_removes_connection(self):
        fd = self.conn.fd
        self.peer.sendall(req(b"set", b"k", b"v"))
        self.peer.shutdown(socket.SHUT_WR)
        self.io(select.POLLIN)
        self.assertNotIn(fd, self.connections)
        self.assertIsNone(db.db_get(b"k"))  # request was not executed
        self.assertEqual(self.peer.recv(100), b"")  # no reply sent, just closed

    def test_oversized_message_removes_connection(self):
        fd = self.conn.fd
        self.peer.sendall(struct.pack("<I", MAX_MSG_SIZE + 1))
        self.io(select.POLLIN)
        self.assertNotIn(fd, self.connections)

    def test_write_to_closed_peer_removes_connection(self):
        fd = self.conn.fd
        self.conn.wbuf.extend(SOME_REPLY)
        self.conn.state = STATE_WRITE
        self.peer.close()
        self.io(select.POLLOUT)
        self.assertNotIn(fd, self.connections)


if __name__ == "__main__":
    unittest.main()
