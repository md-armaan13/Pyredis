"""Unit tests for pyredis/datastructures/dlist.py: the circular doubly linked list."""

import random
import unittest

from pyredis.datastructures.dlist import DList, DNode


def items(lst: DList) -> list[DNode]:
    """Return the nodes front to back, after checking the links both ways."""
    forward, node = [], lst.head.next
    while node is not lst.head:
        forward.append(node)
        node = node.next
        assert len(forward) <= 100_000, "next links never get back to head"
    backward, node = [], lst.head.prev
    while node is not lst.head:
        backward.append(node)
        node = node.prev
        assert len(backward) <= 100_000, "prev links never get back to head"
    assert backward == forward[::-1], "prev links don't match next links"
    return forward


class TestDList(unittest.TestCase):
    def test_new_node_points_at_itself(self):
        n = DNode()
        self.assertIs(n.prev, n)
        self.assertIs(n.next, n)

    def test_empty_list(self):
        lst = DList()
        self.assertTrue(lst.is_empty())
        self.assertIsNone(lst.front())
        self.assertEqual(items(lst), [])

    def test_push_back_keeps_order(self):
        lst, a, b, c = DList(), DNode(), DNode(), DNode()
        for n in (a, b, c):
            lst.push_back(n)
        self.assertFalse(lst.is_empty())
        self.assertIs(lst.front(), a)
        self.assertEqual(items(lst), [a, b, c])

    def test_detach_front_middle_back(self):
        for victim in range(3):
            with self.subTest(victim=victim):
                lst, nodes = DList(), [DNode(), DNode(), DNode()]
                for n in nodes:
                    lst.push_back(n)
                lst.detach(nodes[victim])
                self.assertEqual(items(lst), [n for i, n in enumerate(nodes) if i != victim])

    def test_detached_node_points_at_itself(self):
        lst, a, b = DList(), DNode(), DNode()
        lst.push_back(a)
        lst.push_back(b)
        lst.detach(a)
        self.assertIs(a.prev, a)
        self.assertIs(a.next, a)

    def test_detach_only_node_empties_list(self):
        lst, a = DList(), DNode()
        lst.push_back(a)
        lst.detach(a)
        self.assertTrue(lst.is_empty())
        self.assertIsNone(lst.front())

    def test_detach_twice_after_list_changed(self):
        # A stale second detach must not touch the list
        lst, a, b, c, d = DList(), DNode(), DNode(), DNode(), DNode()
        for n in (a, b, c):
            lst.push_back(n)
        lst.detach(b)
        lst.detach(c)
        lst.push_back(d)
        lst.push_back(c)
        lst.detach(b)
        self.assertEqual(items(lst), [a, d, c])

    def test_move_to_back(self):
        # What the server does when a connection is active
        lst, a, b, c = DList(), DNode(), DNode(), DNode()
        for n in (a, b, c):
            lst.push_back(n)
        lst.detach(a)
        lst.push_back(a)
        self.assertIs(lst.front(), b)
        self.assertEqual(items(lst), [b, c, a])

    def test_random_against_a_python_list(self):
        rng = random.Random(1)
        lst, ref = DList(), []
        pool = [DNode() for _ in range(50)]
        for _ in range(20000):
            n = rng.choice(pool)
            lst.detach(n)  # may already be out of the list
            if n in ref:
                ref.remove(n)
            if rng.random() < 0.5:
                lst.push_back(n)
                ref.append(n)
            self.assertEqual(items(lst), ref)
            self.assertIs(lst.front(), ref[0] if ref else None)


if __name__ == "__main__":
    unittest.main()
