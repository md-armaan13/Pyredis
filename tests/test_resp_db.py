"""Unit tests for pyredis/resp/db.py: the RESP server's keyspace, an HMap behind db_get/db_set."""

import os
import subprocess
import sys
import unittest

from pyredis.resp import db
from tests.helpers import ROOT


class TestKeyspace(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()

    def test_missing_key(self):
        self.assertIsNone(db.db_get(b"nope"))

    def test_set_then_get(self):
        db.db_set(b"foo", b"bar")
        self.assertEqual(db.db_get(b"foo"), b"bar")

    def test_set_replaces_the_old_value(self):
        db.db_set(b"foo", b"bar")
        db.db_set(b"foo", b"baz")
        self.assertEqual(db.db_get(b"foo"), b"baz")
        self.assertEqual(db.g_map.size(), 1)

    def test_keys_are_case_sensitive(self):
        # Command names are case-insensitive; keys are data and are not
        db.db_set(b"foo", b"lower")
        db.db_set(b"FOO", b"upper")
        self.assertEqual(db.db_get(b"foo"), b"lower")
        self.assertEqual(db.db_get(b"FOO"), b"upper")

    def test_empty_key_and_empty_value(self):
        db.db_set(b"", b"")
        self.assertEqual(db.db_get(b""), b"")

    def test_empty_value_is_not_a_missing_key(self):
        db.db_set(b"k", b"")
        self.assertIsNotNone(db.db_get(b"k"))

    def test_binary_keys_and_values(self):
        key, value = bytes(range(256)), bytes(reversed(range(256)))
        db.db_set(key, value)
        self.assertEqual(db.db_get(key), value)

    def test_keys_do_not_overwrite_each_other(self):
        db.db_set(b"a", b"1")
        db.db_set(b"b", b"2")
        self.assertEqual((db.db_get(b"a"), db.db_get(b"b")), (b"1", b"2"))

    def test_many_keys_survive_resizing(self):
        # Enough keys to make the HMap grow several times mid-way
        for i in range(10_000):
            db.db_set(b"key:%d" % i, b"value:%d" % i)
        for i in range(10_000):
            self.assertEqual(db.db_get(b"key:%d" % i), b"value:%d" % i)


class TestIsolation(unittest.TestCase):
    def test_does_not_load_the_binary_server(self):
        # binary/db.py has its own keyspace and starts a thread pool on import
        code = (
            "import sys, threading, pyredis.resp.db\n"
            "print(sorted(m for m in sys.modules if m.startswith('pyredis.binary')), threading.active_count())"
        )
        out = subprocess.run(
            [sys.executable, "-B", "-c", code], cwd=ROOT, capture_output=True, text=True,
            env={**os.environ, "PYTHONPATH": ROOT}, timeout=10,
        )
        self.assertEqual(out.stdout.strip(), "[] 1", out.stderr)


if __name__ == "__main__":
    unittest.main()
