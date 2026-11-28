"""Unit tests for pyredis/protocol.py: request parsing."""
import struct
import unittest

from pyredis import protocol
from pyredis.protocol import MAX_ARGS
from tests.helpers import quiet, req_payload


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


if __name__ == "__main__":
    unittest.main()
