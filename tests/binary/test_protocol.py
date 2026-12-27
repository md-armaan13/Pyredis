"""Unit tests for pyredis/binary/protocol.py: request parsing, framing, reply encoding."""

import struct
import unittest

from pyredis.binary import protocol
from pyredis.binary.protocol import (
    ERR_2BIG,
    ERR_UNKNOWN,
    MAX_ARGS,
    MAX_MSG_SIZE,
    ProtocolError,
    _encode_arr,
    _encode_err,
    _encode_int,
    _encode_nill,
    _encode_str,
)
from tests.binary.helpers import decode, quiet, req, req_payload, split_replies


class TestParseReq(unittest.TestCase):
    def parse(self, data):
        return quiet(protocol.parse_req, data)

    def test_set_command(self):
        self.assertEqual(
            self.parse(req_payload(b"set", b"k", b"v")), [b"set", b"k", b"v"]
        )

    def test_zero_args(self):
        self.assertEqual(self.parse(req_payload()), [])

    def test_empty_string_argument(self):
        self.assertEqual(self.parse(req_payload(b"get", b"")), [b"get", b""])

    def test_binary_argument(self):
        blob = bytes(range(256))
        self.assertEqual(
            self.parse(req_payload(b"set", b"k", blob)), [b"set", b"k", blob]
        )

    def test_payload_shorter_than_nstr(self):
        self.assertIsNone(self.parse(b""))
        self.assertIsNone(self.parse(b"\x01\x00\x00"))

    def test_too_many_args(self):
        # Well-formed in every other way, so only the MAX_ARGS check can reject it
        self.assertIsNone(self.parse(req_payload(*[b"x"] * (MAX_ARGS + 1))))

    def test_max_args_accepted(self):
        args = [b"x"] * MAX_ARGS
        self.assertEqual(self.parse(req_payload(*args)), args)

    def test_nstr_larger_than_args_present(self):
        # Claims 3 args but only carries 1
        data = struct.pack("<I", 3) + struct.pack("<I", 3) + b"get"
        self.assertIsNone(self.parse(data))

    def test_truncated_length_field(self):
        data = struct.pack("<I", 1) + b"\x03\x00"
        self.assertIsNone(self.parse(data))

    def test_length_points_past_end(self):
        data = struct.pack("<I", 1) + struct.pack("<I", 10) + b"get"
        self.assertIsNone(self.parse(data))

    def test_trailing_bytes_rejected(self):
        self.assertIsNone(self.parse(req_payload(b"get", b"k") + b"x"))

    def test_raw_text_rejected(self):
        self.assertIsNone(self.parse(b"Hello, server!"))


class TestEncoders(unittest.TestCase):
    """Each encoder against the exact bytes of the wire format."""

    def encode(self, fn, *args) -> bytes:
        out = bytearray()
        fn(out, *args)
        return bytes(out)

    def test_nil(self):
        self.assertEqual(self.encode(_encode_nill), b"\x00")

    def test_str(self):
        self.assertEqual(
            self.encode(_encode_str, b"v"), b"\x02" + b"\x01\x00\x00\x00" + b"v"
        )

    def test_empty_str_is_not_nil(self):
        self.assertEqual(self.encode(_encode_str, b""), b"\x02" + b"\x00\x00\x00\x00")

    def test_int_is_signed_64_bit(self):
        for n in (0, 1, -1, 2**63 - 1, -(2**63)):
            with self.subTest(n=n):
                self.assertEqual(
                    self.encode(_encode_int, n), b"\x03" + struct.pack("<q", n)
                )

    def test_err(self):
        self.assertEqual(
            self.encode(_encode_err, ERR_UNKNOWN, "unknown command"),
            b"\x01" + struct.pack("<II", ERR_UNKNOWN, 15) + b"unknown command",
        )

    def test_err_length_counts_bytes_not_characters(self):
        # "café" is 4 characters but 5 bytes in UTF-8
        data = self.encode(_encode_err, ERR_UNKNOWN, "café")
        self.assertEqual(decode(data), ("err", ERR_UNKNOWN, "café".encode()))

    def test_arr_header_then_elements(self):
        out = bytearray()
        _encode_arr(out, 2)
        _encode_str(out, b"a")
        _encode_str(out, b"bc")
        self.assertEqual(
            bytes(out),
            b"\x04\x02\x00\x00\x00"
            + b"\x02\x01\x00\x00\x00a"
            + b"\x02\x02\x00\x00\x00bc",
        )
        self.assertEqual(decode(out), ("arr", [("str", b"a"), ("str", b"bc")]))


class TestTryParse(unittest.TestCase):
    """try_parse's contract: None = wait for more bytes, (cmd, consumed) = one request
    framed, ProtocolError = close the connection. It never modifies rbuf."""

    def parse(self, rbuf):
        return quiet(protocol.try_parse, rbuf)

    def test_empty_buffer_waits(self):
        self.assertIsNone(self.parse(bytearray()))

    def test_partial_header_waits(self):
        self.assertIsNone(self.parse(bytearray(req(b"get", b"k")[:3])))

    def test_partial_payload_waits(self):
        wire = req(b"get", b"k")
        self.assertIsNone(self.parse(bytearray(wire[:-1])))

    def test_whole_request(self):
        wire = req(b"set", b"k", b"v")
        self.assertEqual(self.parse(bytearray(wire)), ([b"set", b"k", b"v"], len(wire)))

    def test_consumed_counts_only_the_first_pipelined_request(self):
        first, second = req(b"get", b"a"), req(b"get", b"bb")
        self.assertEqual(self.parse(bytearray(first + second)), ([b"get", b"a"], len(first)))

    def test_rbuf_is_not_modified(self):
        rbuf = bytearray(req(b"get", b"k") + req(b"get"))
        before = bytes(rbuf)
        self.parse(rbuf)
        self.assertEqual(rbuf, before)

    def test_malformed_payload_is_framed_with_cmd_none(self):
        # The length header is valid, so the next request's start is known:
        # the caller can reply "bad request" and carry on
        payload = struct.pack("<I", 3) + struct.pack("<I", 3) + b"get"  # claims 3 args, has 1
        wire = struct.pack("<I", len(payload)) + payload
        self.assertEqual(self.parse(bytearray(wire)), (None, len(wire)))

    def test_max_size_header_waits_for_payload(self):
        self.assertIsNone(self.parse(bytearray(struct.pack("<I", MAX_MSG_SIZE))))

    def test_oversized_header_raises(self):
        with self.assertRaises(ProtocolError):
            self.parse(bytearray(struct.pack("<I", MAX_MSG_SIZE + 1)))


class TestFrameReply(unittest.TestCase):
    def frame(self, data):
        wbuf = bytearray()
        quiet(protocol.frame_reply, wbuf, bytearray(data))
        return wbuf

    def test_length_header_then_reply(self):
        data = bytearray()
        _encode_str(data, b"bar")
        wbuf = self.frame(data)
        self.assertEqual(wbuf[:4], struct.pack("<I", len(data)))
        self.assertEqual(split_replies(wbuf), [("str", b"bar")])

    def test_appends_after_existing_replies(self):
        wbuf = bytearray()
        for n in (1, 2):
            data = bytearray()
            _encode_int(data, n)
            protocol.frame_reply(wbuf, data)
        self.assertEqual(split_replies(wbuf), [("int", 1), ("int", 2)])

    def test_max_size_reply_kept(self):
        data = b"\x02" + struct.pack("<I", MAX_MSG_SIZE - 5) + b"x" * (MAX_MSG_SIZE - 5)
        self.assertEqual(split_replies(self.frame(data)), [("str", b"x" * (MAX_MSG_SIZE - 5))])

    def test_oversized_reply_becomes_2big(self):
        wbuf = self.frame(b"x" * (MAX_MSG_SIZE + 1))
        # The header must describe the error that replaced the reply, not the reply
        self.assertEqual(struct.unpack("<I", wbuf[:4])[0], len(wbuf) - 4)
        self.assertEqual(split_replies(wbuf), [("err", ERR_2BIG, b"response too large")])


if __name__ == "__main__":
    unittest.main()
