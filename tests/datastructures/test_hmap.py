"""Unit tests for pyredis/datastructures/hmap.py: insert returns the key's HNode."""

import unittest

from pyredis.datastructures.hmap import HMap, HNode


class TestInsertReturnsTheNode(unittest.TestCase):
    """A TTL timer is attached to the HNode, so callers need the exact node insert used."""

    def test_new_key_returns_its_node(self):
        m = HMap()
        node = m.insert(b"k", b"v")
        self.assertIsInstance(node, HNode)
        self.assertEqual((node.key, node.val), (b"k", b"v"))

    def test_returned_node_is_the_one_stored(self):
        m = HMap()
        node = m.insert(b"k", b"v")
        self.assertIs(m._get_hnode(b"k"), node)

    def test_update_returns_the_same_node(self):
        # The existing node is reused, so a timer attached to it stays attached
        m = HMap()
        first = m.insert(b"k", b"v1")
        second = m.insert(b"k", b"v2")
        self.assertIs(second, first)
        self.assertEqual(second.val, b"v2")

    def test_node_survives_resizing(self):
        # Progressive resizing moves nodes between tables; it must not copy them
        m = HMap()
        node = m.insert(b"k", b"v")
        for i in range(5000):
            m.insert(b"key:%d" % i, b"x")
        self.assertIs(m._get_hnode(b"k"), node)


if __name__ == "__main__":
    unittest.main()
