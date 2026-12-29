"""Unit tests for pyredis/resp/replication.py: replication state (CodeCrafters replication stages)."""

import unittest
from unittest import mock

from pyredis.resp import replication


class TestReplicationInfo(unittest.TestCase):
    def test_a_master_by_default(self):
        self.assertIsNone(replication.g_master_host)
        self.assertEqual(replication.replication_info(), b"# Replication\r\nrole:master\r\n")

    def test_the_role_comes_from_the_master_address(self):
        # As in Redis: server.masterhost == NULL ? "master" : "slave". No role is stored
        with mock.patch.object(replication, "g_master_host", "localhost"), \
             mock.patch.object(replication, "g_master_port", 6379):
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


if __name__ == "__main__":
    unittest.main()
