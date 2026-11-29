"""Unit tests for pyredis/protocol.py: request parsing."""

import struct
import unittest

from pyredis import protocol
from pyredis.protocol import (
    ERR_UNKNOWN,
    MAX_ARGS,
    _encode_arr,
    _encode_err,
    _encode_int,
    _encode_nill,
    _encode_str,
)
from tests.helpers import decode, quiet, req_payload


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


if __name__ == "__main__":
    unittest.main()
