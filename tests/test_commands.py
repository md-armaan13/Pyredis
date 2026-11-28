"""Unit tests for pyredis/commands.py: GET/SET/DEL against the keyspace."""
import unittest

from pyredis import commands, db
from pyredis.protocol import RES_OK, RES_ERR, RES_NX
from tests.helpers import quiet, req_payload


class TestProcessCommand(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()

    def run_cmd(self, *args):
        return quiet(commands.process_command, req_payload(*args))

    def test_set_then_get(self):
        self.assertEqual(self.run_cmd(b"set", b"k", b"v"), (RES_OK, b""))
        self.assertEqual(self.run_cmd(b"get", b"k"), (RES_OK, b"v"))

    def test_set_overwrites(self):
        self.run_cmd(b"set", b"k", b"v1")
        self.run_cmd(b"set", b"k", b"v2")
        self.assertEqual(self.run_cmd(b"get", b"k"), (RES_OK, b"v2"))

    def test_get_missing_key(self):
        self.assertEqual(self.run_cmd(b"get", b"nope"), (RES_NX, b""))

    def test_empty_value_is_not_missing(self):
        self.run_cmd(b"set", b"k", b"")
        self.assertEqual(self.run_cmd(b"get", b"k"), (RES_OK, b""))

    def test_del_existing_key(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"del", b"k"), (RES_OK, b""))
        self.assertEqual(self.run_cmd(b"get", b"k"), (RES_NX, b""))

    def test_del_missing_key_is_ok(self):
        self.assertEqual(self.run_cmd(b"del", b"nope"), (RES_OK, b""))

    def test_command_name_case_insensitive(self):
        self.run_cmd(b"SET", b"k", b"v")
        self.assertEqual(self.run_cmd(b"GeT", b"k"), (RES_OK, b"v"))

    def test_keys_are_case_sensitive(self):
        self.run_cmd(b"set", b"K", b"v")
        self.assertEqual(self.run_cmd(b"get", b"k"), (RES_NX, b""))

    def test_unknown_command(self):
        self.assertEqual(self.run_cmd(b"foo"), (RES_ERR, b"Unknown cmd"))

    def test_wrong_arg_count(self):
        for args in [
            (b"get",),
            (b"get", b"a", b"b"),
            (b"set", b"k"),
            (b"set", b"k", b"v", b"x"),
            (b"del",),
            (b"del", b"a", b"b"),
        ]:
            with self.subTest(args=args):
                self.assertEqual(self.run_cmd(*args), (RES_ERR, b"Unknown cmd"))

    def test_zero_args_is_bad_request(self):
        self.assertEqual(self.run_cmd(), (RES_ERR, b"bad req"))

    def test_malformed_payload_is_bad_request(self):
        self.assertEqual(
            quiet(commands.process_command, b"Hello, server!"), (RES_ERR, b"bad req")
        )


if __name__ == "__main__":
    unittest.main()
