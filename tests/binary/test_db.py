"""Unit tests for pyredis/binary/db.py: finding a key's HNode, the owner of its TTL timer (Ch 13)."""

import gc
import random
import threading
import time
import unittest
import weakref
from unittest import mock

from pyredis.binary import commands, db
from pyredis.datastructures.heap import heap_parent
from pyredis.datastructures.zset import ZSet, dispose
from tests.binary.helpers import decode, quiet


NOW = 1_000_000  # the frozen clock used by the TTL tests


def start_resize() -> None:
    """Insert keys until a resize is in progress, so some nodes still sit in ht2."""
    i = 0
    while db.g_map.ht2 is None:
        db.db_set(b"filler:%d" % i, b"x")
        i += 1


def make_key(key: bytes) -> db.HNode:
    db.db_set(key, b"v")
    return db.db_lookup_node(key)


class TestLookupNode(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()

    def test_missing_key(self):
        self.assertIsNone(db.db_lookup_node(b"nope"))

    def test_finds_the_node_holding_the_value(self):
        db.db_set(b"k", b"v")
        node = db.db_lookup_node(b"k")
        self.assertEqual(node.key, b"k")
        self.assertEqual(node.val, b"v")

    def test_zset_value(self):
        zset = ZSet()
        db.db_set(b"z", zset)
        self.assertIs(db.db_lookup_node(b"z").val, zset)

    def test_new_node_has_no_ttl(self):
        db.db_set(b"k", b"v")
        self.assertIsNone(db.db_lookup_node(b"k").heap_idx)

    def test_updating_a_key_keeps_the_same_node(self):
        # SET on an existing key changes node.val in place, so whatever heap_idx
        # the node holds survives (the value 3 just stands in for a real index)
        db.db_set(b"k", b"v1")
        node = db.db_lookup_node(b"k")
        node.heap_idx = 3
        db.db_set(b"k", b"v2")
        self.assertIs(db.db_lookup_node(b"k"), node)
        self.assertEqual(node.val, b"v2")
        self.assertEqual(node.heap_idx, 3)

    def test_deleted_key_is_gone(self):
        db.db_set(b"k", b"v")
        db.db_del(b"k")
        self.assertIsNone(db.db_lookup_node(b"k"))


class TestNodesSurviveResizing(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()

    def test_resizing_moves_nodes_never_copies_them(self):
        # item.ref points at the HNode, so a resize that copied nodes would
        # leave every TTL timer pointing at an orphan
        keys = [b"key:%d" % i for i in range(50)]
        for k in keys:
            db.db_set(k, b"v")
        before = {k: db.db_lookup_node(k) for k in keys}

        start_resize()
        for k in keys:
            self.assertIs(db.db_lookup_node(k), before[k])

        for _ in range(1000):  # bounded, so a resize that never finishes fails instead of hanging
            if db.g_map.ht2 is None:
                break
            db.db_get(keys[0])
        self.assertIsNone(db.g_map.ht2, "resize never finished")
        for k in keys:
            self.assertIs(db.db_lookup_node(k), before[k])

    def test_lookup_node_helps_the_resize_along(self):
        start_resize()
        left = db.g_map.ht2.size
        db.db_lookup_node(b"anything")
        now_left = db.g_map.ht2.size if db.g_map.ht2 is not None else 0
        self.assertLess(now_left, left)


class TTLTestCase(unittest.TestCase):
    """Shared setup for TTL tests: an empty keyspace and heap, and a frozen clock."""

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        # db.py did `from pyredis.utils import now_ms`, so the name to patch is db's own copy
        patcher = mock.patch("pyredis.binary.db.now_ms", return_value=NOW)
        patcher.start()
        self.addCleanup(patcher.stop)

    def assert_heap_ok(self):
        heap = db.g_heap
        for i in range(1, len(heap)):
            self.assertLessEqual(heap[heap_parent(i)].value, heap[i].value, "heap property broken")
        for i, item in enumerate(heap):
            self.assertEqual(item.ref.heap_idx, i, "an owner has the wrong heap_idx")

    def assert_every_timer_has_a_live_key(self):
        # The rule from lesson 13.7c: no timer may outlive its key
        for item in db.g_heap:
            self.assertIs(db.db_lookup_node(item.ref.key), item.ref, "a timer outlived its key")


class TestEntrySetTTL(TTLTestCase):
    """entry_set_ttl: the four cases from lesson 13.7b, on real keys and the real g_heap."""

    def test_negative_ttl_without_a_timer_does_nothing(self):
        a = make_key(b"a")
        db.entry_set_ttl(a, -1)
        self.assertEqual(db.g_heap, [])
        self.assertIsNone(a.heap_idx)

    def test_first_ttl_creates_a_timer(self):
        a = make_key(b"a")
        db.entry_set_ttl(a, 500)
        self.assertEqual(len(db.g_heap), 1)
        self.assertIs(db.g_heap[0].ref, a)
        self.assertEqual(db.g_heap[0].value, NOW + 500)
        self.assertEqual(a.heap_idx, 0)

    def test_ttl_zero_is_due_now(self):
        a = make_key(b"a")
        db.entry_set_ttl(a, 0)
        self.assertEqual(db.g_heap[a.heap_idx].value, NOW)

    def test_each_key_keeps_its_own_index(self):
        a, b = make_key(b"a"), make_key(b"b")
        db.entry_set_ttl(a, 500)
        db.entry_set_ttl(b, 700)
        self.assertEqual((a.heap_idx, b.heap_idx), (0, 1))
        self.assert_heap_ok()

    def test_new_timer_that_rises_gets_its_final_index(self):
        # b is due sooner, so heap_up moves it to the root; its heap_idx must say 0,
        # not the slot it was appended at
        a, b = make_key(b"a"), make_key(b"b")
        db.entry_set_ttl(a, 500)
        db.entry_set_ttl(b, 100)
        self.assertIs(db.g_heap[0].ref, b)
        self.assertEqual((b.heap_idx, a.heap_idx), (0, 1))
        self.assert_heap_ok()

    def test_changing_a_ttl_changes_the_deadline(self):
        a = make_key(b"a")
        db.entry_set_ttl(a, 500)
        db.entry_set_ttl(a, 2000)
        self.assertEqual(len(db.g_heap), 1)  # changed in place, not a second timer
        self.assertEqual(db.g_heap[a.heap_idx].value, NOW + 2000)

    def test_earlier_deadline_rises_later_deadline_sinks(self):
        a, b, c = make_key(b"a"), make_key(b"b"), make_key(b"c")
        db.entry_set_ttl(a, 500)
        db.entry_set_ttl(b, 300)
        db.entry_set_ttl(c, 400)
        db.entry_set_ttl(a, 100)
        self.assertIs(db.g_heap[0].ref, a)
        self.assert_heap_ok()
        db.entry_set_ttl(a, 900)
        self.assertIs(db.g_heap[0].ref, b)
        self.assertEqual(db.g_heap[a.heap_idx].value, NOW + 900)
        self.assert_heap_ok()

    def test_removing_the_only_timer(self):
        a = make_key(b"a")
        db.entry_set_ttl(a, 500)
        db.entry_set_ttl(a, -1)
        self.assertEqual(db.g_heap, [])
        self.assertIsNone(a.heap_idx)

    def test_removing_from_the_middle_keeps_the_others_in_sync(self):
        nodes = [make_key(b"k%d" % i) for i in range(10)]
        for i, node in enumerate(nodes):
            db.entry_set_ttl(node, (i * 37) % 10 * 100)
        victim = db.g_heap[3].ref
        db.entry_set_ttl(victim, -1)
        self.assertIsNone(victim.heap_idx)
        self.assertEqual(len(db.g_heap), 9)
        self.assertNotIn(victim, [item.ref for item in db.g_heap])
        self.assert_heap_ok()

    def test_random_set_change_remove(self):
        rng = random.Random(137)
        nodes = [make_key(b"key:%d" % i) for i in range(40)]
        expected = {}  # node -> deadline, for keys that should have a TTL
        for _ in range(3000):
            node = rng.choice(nodes)
            ttl = rng.choice([-1, rng.randint(0, 5000)])
            db.entry_set_ttl(node, ttl)
            if ttl < 0:
                expected.pop(node, None)
            else:
                expected[node] = NOW + ttl
            self.assert_heap_ok()
            self.assertEqual(len(db.g_heap), len(expected))
            for n in nodes:
                if n in expected:
                    self.assertEqual(db.g_heap[n.heap_idx].value, expected[n])
                else:
                    self.assertIsNone(n.heap_idx)


class TestNextDeadline(TTLTestCase):
    def test_no_ttls_is_none(self):
        make_key(b"a")
        self.assertIsNone(db.db_next_deadline())

    def test_is_the_soonest_deadline(self):
        for key, ttl in ((b"a", 900), (b"b", 200), (b"c", 500)):
            db.entry_set_ttl(make_key(key), ttl)
        self.assertEqual(db.db_next_deadline(), NOW + 200)

    def test_follows_changes_and_removals(self):
        a, b = make_key(b"a"), make_key(b"b")
        db.entry_set_ttl(a, 100)
        db.entry_set_ttl(b, 300)
        db.entry_set_ttl(a, -1)
        self.assertEqual(db.db_next_deadline(), NOW + 300)
        db.entry_set_ttl(b, 50)
        self.assertEqual(db.db_next_deadline(), NOW + 50)


class TestDeleteRemovesTimer(TTLTestCase):
    """db_del must take a key's timer with it (lesson 13.7c)."""

    def run_cmd(self, *args) -> tuple:
        out = bytearray()
        quiet(commands.process_command, list(args), out)
        return decode(out)

    def test_del_removes_the_timer(self):
        a = make_key(b"a")
        db.entry_set_ttl(a, 60_000)
        self.assertTrue(db.db_del(b"a"))
        self.assertEqual(db.g_heap, [])
        self.assertIsNone(a.heap_idx)

    def test_del_without_a_ttl_leaves_other_timers_alone(self):
        a, b = make_key(b"a"), make_key(b"b")
        db.entry_set_ttl(b, 500)
        self.assertTrue(db.db_del(b"a"))
        self.assertEqual([item.ref for item in db.g_heap], [b])
        self.assert_heap_ok()

    def test_del_missing_key(self):
        b = make_key(b"b")
        db.entry_set_ttl(b, 500)
        self.assertFalse(db.db_del(b"nope"))
        self.assertEqual(len(db.g_heap), 1)

    def test_del_from_the_middle_keeps_the_others_in_sync(self):
        nodes = [make_key(b"k%d" % i) for i in range(10)]
        for i, node in enumerate(nodes):
            db.entry_set_ttl(node, (i * 37) % 10 * 100)
        victim = db.g_heap[3].ref
        self.assertTrue(db.db_del(victim.key))
        self.assertEqual(len(db.g_heap), 9)
        self.assert_heap_ok()
        self.assert_every_timer_has_a_live_key()

    def test_del_then_set_gives_a_key_without_a_ttl(self):
        # The old timer must not survive to delete the new key later
        old = make_key(b"a")
        db.entry_set_ttl(old, 60_000)
        db.db_del(b"a")
        new = make_key(b"a")
        self.assertIsNot(new, old)
        self.assertIsNone(new.heap_idx)
        self.assertEqual(db.g_heap, [])

    def test_del_command_removes_the_timer(self):
        self.run_cmd(b"set", b"a", b"v")
        db.entry_set_ttl(db.db_lookup_node(b"a"), 60_000)
        self.assertEqual(self.run_cmd(b"del", b"a"), ("int", 1))
        self.assertEqual(db.g_heap, [])

    def test_zrem_of_the_last_member_removes_the_timer(self):
        self.run_cmd(b"zadd", b"z", b"1", b"m")
        db.entry_set_ttl(db.db_lookup_node(b"z"), 60_000)
        self.assertEqual(self.run_cmd(b"zrem", b"z", b"m"), ("int", 1))
        self.assertIsNone(db.db_lookup_node(b"z"))
        self.assertEqual(db.g_heap, [])

    def test_random_ttls_and_deletes(self):
        rng = random.Random(1307)
        keys = [b"key:%d" % i for i in range(30)]
        for _ in range(3000):
            key = rng.choice(keys)
            op = rng.random()
            if op < 0.35:
                db.db_set(key, b"v")
            elif op < 0.7:
                node = db.db_lookup_node(key)
                if node is not None:
                    db.entry_set_ttl(node, rng.choice([-1, rng.randint(0, 5000)]))
            else:
                db.db_del(key)
            self.assert_heap_ok()
            self.assert_every_timer_has_a_live_key()


class RecordingDict(dict):
    """A ZSet index that remembers which thread started emptying it."""

    def __init__(self, *args):
        super().__init__(*args)
        self.cleared_on = []

    def clear(self):
        self.cleared_on.append(threading.current_thread())
        super().clear()

    def popitem(self):
        if not self.cleared_on:
            self.cleared_on.append(threading.current_thread())
        return super().popitem()


class TestLargeSortedSetDeletion(unittest.TestCase):
    """Ch 14: sorted sets above K_LARGE_CONTAINER_SIZE are disposed on a worker thread."""

    LIMIT = 10_000  # the book's k_large_container_size

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()

    def make_zset(self, key: bytes, members: int) -> ZSet:
        zset = ZSet()
        for i in range(members):
            zset.add(b"m%d" % i, float(i))
        zset.index = RecordingDict(zset.index)
        db.db_set(key, zset)
        return zset

    def wait_until_cleared(self, zset: ZSet):
        # dispose() empties the index first and drops the root last, so wait for both
        deadline = time.time() + 5
        while (not zset.index.cleared_on or zset.tree.root is not None) and time.time() < deadline:
            time.sleep(0.01)
        self.assertTrue(zset.index.cleared_on, "the sorted set was never disposed")
        self.assertIsNone(zset.tree.root, "dispose() never finished")

    def collect_leftovers(self, make_garbage) -> int:
        """Run make_garbage with automatic GC off; return how many objects gc.collect() then frees."""
        gc.collect()
        gc.disable()
        self.addCleanup(gc.enable)
        make_garbage()
        return gc.collect()

    def test_large_set_is_disposed_on_a_worker_thread(self):
        zset = self.make_zset(b"big", self.LIMIT + 1)
        self.assertTrue(db.db_del(b"big"))
        self.wait_until_cleared(zset)
        worker = zset.index.cleared_on[0]
        self.assertIsNot(worker, threading.main_thread())
        self.assertTrue(worker.daemon)
        self.assertEqual(len(zset.index), 0)
        self.assertIsNone(zset.tree.root)

    def test_key_and_ttl_are_gone_before_db_del_returns(self):
        # Detach and remove the timer on the main thread first; only then hand over
        self.make_zset(b"big", self.LIMIT + 1)
        db.entry_set_ttl(db.db_lookup_node(b"big"), 60_000)
        db.db_del(b"big")
        self.assertIsNone(db.db_lookup_node(b"big"))
        self.assertEqual(db.g_heap, [])

    def test_exactly_at_the_limit_is_disposed_inline(self):
        # The book uses `>`: a set of exactly 10,000 members stays on the main thread
        zset = self.make_zset(b"edge", self.LIMIT)
        db.db_del(b"edge")
        self.assertEqual(zset.index.cleared_on, [threading.main_thread()])

    def test_small_set_is_disposed_inline(self):
        zset = self.make_zset(b"small", 5)
        db.db_del(b"small")
        self.assertEqual(zset.index.cleared_on, [threading.main_thread()])
        self.assertIsNone(zset.tree.root)

    def test_string_values_still_delete(self):
        db.db_set(b"s", b"v")
        self.assertTrue(db.db_del(b"s"))
        self.assertIsNone(db.db_lookup_node(b"s"))

    def test_dispose_leaves_nothing_for_the_garbage_collector(self):
        # Lesson 14.6: tree nodes point at each other (left/right and parent), so a
        # dispose() that only drops the root leaves every node as cyclic garbage
        # for a later gc pass. A real dispose breaks the links so refcounting frees
        # each node right away
        def make_garbage():
            zset = ZSet()
            for i in range(2000):
                zset.add(b"m%d" % i, float(i))
            dispose(zset)

        self.assertEqual(self.collect_leftovers(make_garbage), 0)

    def test_background_dispose_leaves_nothing_for_the_garbage_collector(self):
        def make_garbage():
            zset = self.make_zset(b"big", self.LIMIT + 1)
            db.db_del(b"big")
            self.wait_until_cleared(zset)

        self.assertEqual(self.collect_leftovers(make_garbage), 0)

    def test_the_worker_does_not_keep_a_disposed_set_alive(self):
        # A worker sleeping in wait() must not still hold its last job's argument
        zset = self.make_zset(b"big", self.LIMIT + 1)
        alive = weakref.ref(zset)
        db.db_del(b"big")
        self.wait_until_cleared(zset)
        del zset
        gc.collect()
        time.sleep(0.1)
        self.assertIsNone(alive(), "the sorted set is still referenced after it was disposed")


if __name__ == "__main__":
    unittest.main()
