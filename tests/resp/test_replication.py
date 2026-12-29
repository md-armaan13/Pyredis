"""Unit tests for pyredis/resp/replication.py: replication state (CodeCrafters replication stages)."""

import unittest
from unittest import mock

from pyredis.resp import replication


class TestReplicationInfo(unittest.TestCase):
    def test_a_master_by_default(self):
        self.assertEqual(replication.g_role, "master")
        self.assertEqual(replication.replication_info(), b"# Replication\r\nrole:master\r\n")

    def test_shows_the_role_at_the_moment_it_is_asked(self):
        with mock.patch.object(replication, "g_role", "slave"):
            self.assertEqual(replication.replication_info(), b"# Replication\r\nrole:slave\r\n")

    def test_every_line_ends_with_crlf(self):
        text = replication.replication_info()
        self.assertTrue(text.endswith(b"\r\n"))
        self.assertNotIn(b"\n", text.replace(b"\r\n", b""))


if __name__ == "__main__":
    unittest.main()
