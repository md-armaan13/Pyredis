"""Unit tests for pyredis/commands.py: GET/SET/DEL against the keyspace."""

import unittest

from pyredis import commands, db
from tests.helpers import BAD_REQ, NIL, OK, UNKNOWN, decode, quiet, req_payload


class TestProcessCommand(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()

    def run_payload(self, payload: bytes) -> tuple:
        out = bytearray()
        quiet(commands.process_command, payload, out)
        return decode(out)

    def run_cmd(self, *args):
        return self.run_payload(req_payload(*args))

    def test_set_then_get(self):
        self.assertEqual(self.run_cmd(b"set", b"k", b"v"), OK)
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b"v"))

    def test_set_overwrites(self):
        self.run_cmd(b"set", b"k", b"v1")
        self.run_cmd(b"set", b"k", b"v2")
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b"v2"))

    def test_get_missing_key(self):
        self.assertEqual(self.run_cmd(b"get", b"nope"), NIL)

    def test_empty_value_is_not_missing(self):
        self.run_cmd(b"set", b"k", b"")
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b""))

    def test_del_existing_key(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"del", b"k"), ("int", 1))
        self.assertEqual(self.run_cmd(b"get", b"k"), NIL)

    def test_del_missing_key_returns_zero(self):
        self.assertEqual(self.run_cmd(b"del", b"nope"), ("int", 0))

    def test_del_twice_returns_one_then_zero(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"del", b"k"), ("int", 1))
        self.assertEqual(self.run_cmd(b"del", b"k"), ("int", 0))

    def test_command_name_case_insensitive(self):
        self.run_cmd(b"SET", b"k", b"v")
        self.assertEqual(self.run_cmd(b"GeT", b"k"), ("str", b"v"))

    def test_keys_are_case_sensitive(self):
        self.run_cmd(b"set", b"K", b"v")
        self.assertEqual(self.run_cmd(b"get", b"k"), NIL)

    def test_unknown_command(self):
        self.assertEqual(self.run_cmd(b"foo"), UNKNOWN)

    def test_wrong_arg_count(self):
        for args in [
            (b"get",),
            (b"get", b"a", b"b"),
            (b"set", b"k"),
            (b"set", b"k", b"v", b"x"),
            (b"del",),
            (b"del", b"a", b"b"),
            (b"keys", b"x"),
        ]:
            with self.subTest(args=args):
                self.assertEqual(self.run_cmd(*args), UNKNOWN)

    def test_zero_args_is_bad_request(self):
        self.assertEqual(self.run_cmd(), BAD_REQ)

    def test_malformed_payload_is_bad_request(self):
        self.assertEqual(self.run_payload(b"Hello, server!"), BAD_REQ)


class TestKeys(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()

    def run_cmd(self, *args):
        out = bytearray()
        quiet(commands.process_command, req_payload(*args), out)
        return decode(out)

    def keys(self) -> list[bytes]:
        # KEYS has no order, so return the keys sorted
        reply = self.run_cmd(b"keys")
        self.assertEqual(reply[0], "arr")
        return sorted(item[1] for item in reply[1])

    def test_empty_db(self):
        self.assertEqual(self.run_cmd(b"keys"), ("arr", []))

    def test_every_element_is_a_string(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"keys"), ("arr", [("str", b"k")]))

    def test_lists_every_key(self):
        for k in (b"a", b"b", b"c"):
            self.run_cmd(b"set", k, b"v")
        self.assertEqual(self.keys(), [b"a", b"b", b"c"])

    def test_update_does_not_duplicate(self):
        self.run_cmd(b"set", b"k", b"v1")
        self.run_cmd(b"set", b"k", b"v2")
        self.assertEqual(self.keys(), [b"k"])

    def test_deleted_key_is_gone(self):
        self.run_cmd(b"set", b"a", b"v")
        self.run_cmd(b"set", b"b", b"v")
        self.run_cmd(b"del", b"a")
        self.assertEqual(self.keys(), [b"b"])

    def test_binary_keys(self):
        key = b"\x00\xff key"
        self.run_cmd(b"set", key, b"v")
        self.assertEqual(self.keys(), [key])

    def test_mid_resize_lists_both_tables(self):
        # Keep inserting until a resize is in progress, so keys sit in both tables
        expected = []
        while db.g_map.ht2 is None:
            key = b"k%d" % len(expected)
            self.run_cmd(b"set", key, b"v")
            expected.append(key)
        self.assertGreater(db.g_map.ht2.size, 0)
        self.assertEqual(self.keys(), sorted(expected))
        self.assertEqual(len(self.keys()), db.g_map.size())


if __name__ == "__main__":
    unittest.main()
