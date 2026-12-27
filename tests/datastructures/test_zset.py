"""Unit tests for pyredis/datastructures/zset.py: members ordered by (score, name)."""

import bisect
import random
import unittest

from pyredis.datastructures.zset import ZSet
from tests.datastructures.test_avl import verify


def members(z: ZSet) -> list[tuple[bytes, float]]:
    # (name, score) in tree order, after checking every AVL rule and that
    # the index and the tree hold exactly the same objects
    nodes = verify(z.tree, z.tree.root)
    assert len(nodes) == z.size()
    for n in nodes:
        assert z.index[n.name] is n, "index and tree point at different objects"
    return [(n.name, n.score) for n in nodes]


class TestAdd(unittest.TestCase):
    def setUp(self):
        self.z = ZSet()

    def test_new_member_returns_true(self):
        self.assertTrue(self.z.add(b"alice", 50.0))
        self.assertEqual(members(self.z), [(b"alice", 50.0)])

    def test_kept_in_score_order(self):
        for name, score in [(b"alice", 50.0), (b"bob", 30.0), (b"carol", 80.0)]:
            self.z.add(name, score)
        self.assertEqual(
            members(self.z), [(b"bob", 30.0), (b"alice", 50.0), (b"carol", 80.0)]
        )

    def test_equal_scores_ordered_by_name(self):
        for name in (b"carol", b"alice", b"bob"):
            self.z.add(name, 50.0)
        self.assertEqual([n for n, _ in members(self.z)], [b"alice", b"bob", b"carol"])

    def test_same_score_again_changes_nothing(self):
        self.z.add(b"alice", 50.0)
        self.assertFalse(self.z.add(b"alice", 50.0))
        self.assertEqual(members(self.z), [(b"alice", 50.0)])

    def test_update_moves_member_and_keeps_object(self):
        for name, score in [(b"alice", 50.0), (b"bob", 30.0), (b"carol", 80.0)]:
            self.z.add(name, score)
        alice = self.z.lookup(b"alice")
        self.assertFalse(self.z.add(b"alice", 90.0))
        self.assertIs(self.z.lookup(b"alice"), alice)
        self.assertEqual(
            members(self.z), [(b"bob", 30.0), (b"carol", 80.0), (b"alice", 90.0)]
        )
        self.z.add(b"alice", -5.0)
        self.assertEqual(members(self.z)[0], (b"alice", -5.0))

    def test_infinite_scores(self):
        self.z.add(b"mid", 0.0)
        self.z.add(b"top", float("inf"))
        self.z.add(b"bottom", float("-inf"))
        self.assertEqual([n for n, _ in members(self.z)], [b"bottom", b"mid", b"top"])


class TestRemoveLookupRank(unittest.TestCase):
    def setUp(self):
        self.z = ZSet()
        for name, score in [(b"alice", 50.0), (b"bob", 30.0), (b"carol", 80.0)]:
            self.z.add(name, score)

    def test_lookup(self):
        self.assertEqual(self.z.lookup(b"alice").score, 50.0)
        self.assertIsNone(self.z.lookup(b"nobody"))

    def test_remove(self):
        self.assertTrue(self.z.remove(b"bob"))
        self.assertFalse(self.z.remove(b"bob"))
        self.assertFalse(self.z.remove(b"nobody"))
        self.assertEqual(members(self.z), [(b"alice", 50.0), (b"carol", 80.0)])
        self.assertIsNone(self.z.lookup(b"bob"))

    def test_remove_all_then_add_again(self):
        for name in (b"alice", b"bob", b"carol"):
            self.z.remove(name)
        self.assertEqual(self.z.size(), 0)
        self.assertIsNone(self.z.tree.root)
        self.assertTrue(self.z.add(b"bob", 1.0))
        self.assertEqual(members(self.z), [(b"bob", 1.0)])

    def test_rank(self):
        self.assertEqual(self.z.rank(b"bob"), 0)
        self.assertEqual(self.z.rank(b"alice"), 1)
        self.assertEqual(self.z.rank(b"carol"), 2)
        self.assertIsNone(self.z.rank(b"nobody"))

    def test_rank_follows_updates(self):
        self.z.add(b"bob", 100.0)
        self.assertEqual(self.z.rank(b"bob"), 2)
        self.assertEqual(self.z.rank(b"alice"), 0)


class TestRandom(unittest.TestCase):
    def test_matches_a_dict(self):
        rng = random.Random(3)
        z, ref = ZSet(), {}
        for i in range(10000):
            name = b"m%d" % rng.randrange(300)
            if rng.random() < 0.7:
                score = float(rng.randrange(40))
                self.assertEqual(z.add(name, score), name not in ref)
                ref[name] = score
            else:
                self.assertEqual(z.remove(name), name in ref)
                ref.pop(name, None)
            if i % 200 == 0:
                expected = sorted(ref.items(), key=lambda kv: (kv[1], kv[0]))
                self.assertEqual(members(z), expected)
        expected = sorted(ref.items(), key=lambda kv: (kv[1], kv[0]))
        self.assertEqual(members(z), expected)
        for rank, (name, _) in enumerate(expected):
            self.assertEqual(z.rank(name), rank)


BOARD = [(b"amy", 10.0), (b"ben", 20.0), (b"cat", 30.0), (b"dan", 40.0),
         (b"eve", 50.0), (b"fay", 60.0), (b"gus", 70.0)]
INF = float("inf")


def board() -> ZSet:
    z = ZSet()
    for name, score in BOARD:
        z.add(name, score)
    return z


def names(nodes) -> list[bytes]:
    return [n.name for n in nodes]


class TestSeek(unittest.TestCase):
    def setUp(self):
        self.z = board()

    def test_seek(self):
        for score, name, expected in [
            (40.0, b"", b"dan"),     # exact score
            (45.0, b"", b"eve"),     # between scores: the next one up
            (-INF, b"", b"amy"),     # before everything
            (40.0, b"dan", b"dan"),  # an exact match counts as >=
            (40.0, b"danny", b"eve"),  # just past dan
        ]:
            with self.subTest(score=score, name=name):
                self.assertEqual(self.z.seek(score, name).name, expected)

    def test_seek_past_the_end(self):
        self.assertIsNone(self.z.seek(100.0, b""))
        self.assertIsNone(self.z.seek(70.0, b"zz"))
        self.assertIsNone(ZSet().seek(0.0, b""))


class TestQuery(unittest.TestCase):
    def setUp(self):
        self.z = board()

    def test_query(self):
        for args, expected in [
            ((40.0, b"", 0, 3), [b"dan", b"eve", b"fay"]),
            ((40.0, b"", 1, 2), [b"eve", b"fay"]),
            ((40.0, b"", -2, 3), [b"ben", b"cat", b"dan"]),
            ((45.0, b"", 0, 10), [b"eve", b"fay", b"gus"]),  # fewer than limit left
            ((40.0, b"dan", 1, 10), [b"eve", b"fay", b"gus"]),  # continue after dan
        ]:
            with self.subTest(args=args):
                self.assertEqual(names(self.z.query(*args)), expected)

    def test_pages(self):
        pages = [names(self.z.query(-INF, b"", offset, 3)) for offset in (0, 3, 6, 9)]
        self.assertEqual(
            pages, [[b"amy", b"ben", b"cat"], [b"dan", b"eve", b"fay"], [b"gus"], []]
        )

    def test_empty_results(self):
        self.assertEqual(self.z.query(100.0, b"", 0, 5), [])   # nothing >= start
        self.assertEqual(self.z.query(40.0, b"", 0, 0), [])    # limit 0
        self.assertEqual(self.z.query(40.0, b"", 0, -1), [])   # negative limit
        self.assertEqual(self.z.query(40.0, b"", -10, 3), [])  # moved before the start
        self.assertEqual(self.z.query(40.0, b"", 10, 3), [])   # moved past the end
        self.assertEqual(ZSet().query(0.0, b"", 0, 5), [])

    def test_matches_a_sorted_list(self):
        rng = random.Random(7)
        for _ in range(100):
            z, ref = ZSet(), {}
            for _ in range(rng.randrange(60)):
                name = b"m%02d" % rng.randrange(50)
                score = float(rng.randrange(12))
                z.add(name, score)
                ref[name] = score
            order = sorted((score, name) for name, score in ref.items())
            for _ in range(20):
                start = (float(rng.randrange(-1, 14)),
                         b"m%02d" % rng.randrange(50) if rng.random() < 0.5 else b"")
                offset, limit = rng.randrange(-5, 8), rng.randrange(-1, 8)
                i = bisect.bisect_left(order, start)
                if i == len(order) or i + offset < 0:
                    expected = []
                else:
                    expected = [n for _, n in order[i + offset : i + offset + max(limit, 0)]]
                self.assertEqual(names(z.query(*start, offset, limit)), expected)


if __name__ == "__main__":
    unittest.main()
