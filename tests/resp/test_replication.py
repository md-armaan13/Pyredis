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


# Recorded from redis-server 8.4: --replicaof <value>, then INFO replication (None: started as a
# master; a string: it refused to start with that message)
REDIS_REPLICAOF = {
    "localhost 6379": ("localhost", 6379),
    "127.0.0.1 6379": ("127.0.0.1", 6379),
    "127.0.0.1 +06379": ("127.0.0.1", 6379),
    "127.0.0.1 0": ("127.0.0.1", 0),
    "no one": None,
    "NO ONE": None,
    "localhost": "wrong number of arguments",
    "127.0.0.1 99999": "Invalid master port",
    "127.0.0.1 abc": "Invalid master port",
    "127.0.0.1 6_379": "Invalid master port",
}


class TestParseReplicaof(unittest.TestCase):
    def test_matches_redis_for_every_recorded_value(self):
        for value, expected in REDIS_REPLICAOF.items():
            with self.subTest(value=value):
                if isinstance(expected, str):
                    with self.assertRaisesRegex(ValueError, f"^{expected}$"):
                        replication.parse_replicaof(value)
                else:
                    self.assertEqual(replication.parse_replicaof(value), expected)

    def test_the_host_is_kept_as_given(self):
        # Redis shows master_host:localhost, not an address it looked up
        self.assertEqual(replication.parse_replicaof("LocalHost 6379"), ("LocalHost", 6379))
        self.assertEqual(replication.parse_replicaof("redis.example.com 6379"), ("redis.example.com", 6379))

    def test_the_port_range(self):
        self.assertEqual(replication.parse_replicaof("h 65535"), ("h", 65535))
        for port in ("65536", "-1"):
            with self.subTest(port=port):
                with self.assertRaisesRegex(ValueError, "Invalid master port"):
                    replication.parse_replicaof(f"h {port}")

    def test_extra_or_missing_words(self):
        for value in ("", "localhost", "localhost 6379 extra", "no one more"):
            with self.subTest(value=value):
                with self.assertRaisesRegex(ValueError, "wrong number of arguments"):
                    replication.parse_replicaof(value)

    def test_any_whitespace_separates(self):
        self.assertEqual(replication.parse_replicaof("  localhost\t 6379 "), ("localhost", 6379))


class TestSetMaster(unittest.TestCase):
    """replication_set_master: what --replicaof sets. The role follows the master's address."""

    def setUp(self):
        self.enterContext(mock.patch.object(replication, "g_master_host", None))
        self.enterContext(mock.patch.object(replication, "g_master_port", None))

    def test_a_replica(self):
        replication.replication_set_master("localhost 6379")
        self.assertEqual((replication.g_master_host, replication.g_master_port), ("localhost", 6379))
        self.assertIn(b"role:slave\r\n", replication.replication_info())

    def test_no_one_makes_it_a_master_again(self):
        replication.replication_set_master("localhost 6379")
        replication.replication_set_master("NO ONE")
        self.assertEqual((replication.g_master_host, replication.g_master_port), (None, None))
        self.assertIn(b"role:master\r\n", replication.replication_info())

    def test_none_makes_it_a_master(self):
        replication.replication_set_master("localhost 6379")
        replication.replication_set_master(None)
        self.assertEqual((replication.g_master_host, replication.g_master_port), (None, None))

    def test_an_invalid_value_changes_nothing(self):
        replication.replication_set_master("localhost 6379")
        with self.assertRaises(ValueError):
            replication.replication_set_master("otherhost abc")
        self.assertEqual((replication.g_master_host, replication.g_master_port), ("localhost", 6379))


if __name__ == "__main__":
    unittest.main()
