"""Unit tests for pyredis/resp/db.py: the keyspace (an HMap) and key expiry (a min-heap of deadlines)."""

import os
import subprocess
import sys
import unittest
from unittest import mock

from pyredis.resp import db
from tests.helpers import ROOT


class TestKeyspace(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()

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


class TestExpiry(unittest.TestCase):
    """TTLs live in g_heap as HeapItem(deadline, node); node.heap_idx points back at its item.
    A fake clock replaces now_ms, so every deadline is exact and no test sleeps."""

    NOW = 1_000_000

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.now = self.NOW
        patcher = mock.patch("pyredis.resp.db.now_ms", side_effect=lambda: self.now)
        patcher.start()
        self.addCleanup(patcher.stop)

    def node(self, key):
        return db.g_map._get_hnode(key)

    def assert_heap_consistent(self):
        # Every timer points at its key, and every key with a timer points at its timer
        for i, item in enumerate(db.g_heap):
            self.assertEqual(item.ref.heap_idx, i)
            self.assertIs(self.node(item.ref.key), item.ref)

    # Lazy expiry: a read checks the deadline itself

    def test_readable_until_its_deadline(self):
        db.db_set(b"k", b"v", 100)
        self.now += 99
        self.assertEqual(db.db_get(b"k"), b"v")

    def test_expired_at_its_deadline(self):
        db.db_set(b"k", b"v", 100)
        self.now += 100
        self.assertIsNone(db.db_get(b"k"))

    def test_an_expired_read_deletes_the_key_and_its_timer(self):
        # Hiding the key is not enough: it would hold memory forever
        db.db_set(b"k", b"v", 100)
        self.now += 150
        db.db_get(b"k")
        self.assertIsNone(db.g_map.lookup(b"k"))
        self.assertEqual(db.g_heap, [])

    def test_the_soonest_key_sits_at_heap_index_0_and_still_expires(self):
        # heap_idx 0 is falsy: "if node.heap_idx:" would treat this key as having no TTL
        db.db_set(b"soon", b"v", 10)
        db.db_set(b"later", b"v", 1000)
        self.assertEqual(self.node(b"soon").heap_idx, 0)
        self.now += 20
        self.assertIsNone(db.db_get(b"soon"))
        self.assertEqual(db.db_get(b"later"), b"v")

    def test_zero_ttl_expires_on_the_next_read(self):
        db.db_set(b"k", b"v", 0)
        self.assertIsNone(db.db_get(b"k"))

    # SET and timers

    def test_plain_set_discards_the_old_ttl(self):
        # Redis: "Any previous time to live associated with the key is discarded on successful SET"
        db.db_set(b"k", b"v1", 100)
        db.db_set(b"k", b"v2")
        self.assertIsNone(self.node(b"k").heap_idx)
        self.assertEqual(db.g_heap, [])
        self.now += 1000
        self.assertEqual(db.db_get(b"k"), b"v2")

    def test_set_with_a_new_ttl_replaces_the_old_deadline(self):
        db.db_set(b"k", b"v", 100)
        db.db_set(b"k", b"v", 1000)
        self.assertEqual(len(db.g_heap), 1)
        self.now += 500
        self.assertEqual(db.db_get(b"k"), b"v")
        self.now += 500
        self.assertIsNone(db.db_get(b"k"))

    def test_shortening_a_ttl_moves_it_to_the_front(self):
        db.db_set(b"a", b"v", 1000)
        db.db_set(b"b", b"v", 500)
        db.db_set(b"a", b"v", 10)
        self.assertEqual(db.db_next_deadline(), self.NOW + 10)
        self.assert_heap_consistent()

    def test_ttl_on_a_key_that_had_none(self):
        db.db_set(b"k", b"v")
        db.db_set(b"k", b"v", 50)
        self.now += 50
        self.assertIsNone(db.db_get(b"k"))

    def test_get_ttl_reports_time_left(self):
        db.db_set(b"k", b"v", 100)
        self.now += 30
        self.assertEqual(db.get_ttl(self.node(b"k").heap_idx), 70)

    # db_del

    def test_del_removes_the_key_and_its_timer(self):
        db.db_set(b"k", b"v", 100)
        self.assertTrue(db.db_del(b"k"))
        self.assertIsNone(db.db_get(b"k"))
        self.assertEqual(db.g_heap, [])

    def test_del_missing_key(self):
        self.assertFalse(db.db_del(b"nope"))

    # Active expiry: process_key_deletion, for keys nobody reads again

    def test_deletes_only_keys_that_are_due(self):
        db.db_set(b"due", b"v", 10)
        db.db_set(b"future", b"v", 1000)
        db.db_set(b"forever", b"v")
        self.now += 10
        db.process_key_deletion(self.now)
        self.assertIsNone(db.g_map.lookup(b"due"))
        self.assertEqual(db.g_map.lookup(b"future"), b"v")
        self.assertEqual(db.g_map.lookup(b"forever"), b"v")
        self.assert_heap_consistent()

    def test_deletes_keys_without_anyone_reading_them(self):
        for i in range(100):
            db.db_set(b"k%d" % i, b"v", i)
        self.now += 1000
        db.process_key_deletion(self.now)
        self.assertEqual(db.g_map.size(), 0)
        self.assertEqual(db.g_heap, [])

    def test_at_most_k_max_expire_work_keys_per_pass(self):
        # A pass must not stall the event loop: the rest wait for the next pass
        n = db.K_MAX_EXPIRE_WORK + 500
        for i in range(n):
            db.db_set(b"k%d" % i, b"v", 1)
        self.now += 10
        db.process_key_deletion(self.now)
        self.assertEqual(db.g_map.size(), 500)
        db.process_key_deletion(self.now)
        self.assertEqual(db.g_map.size(), 0)

    def test_next_deadline(self):
        self.assertIsNone(db.db_next_deadline())
        db.db_set(b"a", b"v", 300)
        db.db_set(b"b", b"v", 100)
        db.db_set(b"c", b"v", 200)
        self.assertEqual(db.db_next_deadline(), self.NOW + 100)
        db.db_del(b"b")
        self.assertEqual(db.db_next_deadline(), self.NOW + 200)

    def test_heap_stays_consistent_through_mixed_operations(self):
        for i in range(200):
            db.db_set(b"k%d" % i, b"v", (i * 37) % 101)
        for i in range(0, 200, 3):
            db.db_set(b"k%d" % i, b"v")              # drop some timers
        for i in range(1, 200, 5):
            db.db_set(b"k%d" % i, b"v", 500 - i)     # move others
        for i in range(2, 200, 7):
            db.db_del(b"k%d" % i)
        self.assert_heap_consistent()
        self.now += 50
        db.process_key_deletion(self.now)
        self.assert_heap_consistent()
        self.assertTrue(all(item.value > self.now for item in db.g_heap))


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


class TestItems(unittest.TestCase):
    """db_items: what a snapshot saves. Every live key, its value, and how long it has left."""

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        self.now = 2_000_000
        patcher = mock.patch("pyredis.resp.db.now_ms", side_effect=lambda: self.now)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_keys_values_and_time_left(self):
        db.db_set(b"plain", b"1")
        db.db_set(b"ttl", b"2", 1000)
        self.now += 250
        self.assertEqual(sorted(db.db_items()), [(b"plain", b"1", None), (b"ttl", b"2", 750)])

    def test_expired_keys_are_left_out_but_not_deleted(self):
        db.db_set(b"gone", b"v", 100)
        self.now += 100
        self.assertEqual(db.db_items(), [])
        self.assertIsNotNone(db.g_map.lookup(b"gone"))

    def test_empty(self):
        self.assertEqual(db.db_items(), [])

    def test_keys_agrees(self):
        db.db_set(b"a", b"1")
        db.db_set(b"b", b"2", 10)
        db.db_set(b"c", b"3", 1000)
        self.now += 10
        self.assertEqual(sorted(db.db_keys()), sorted(k for k, _, _ in db.db_items()))


if __name__ == "__main__":
    unittest.main()
