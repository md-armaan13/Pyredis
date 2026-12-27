"""Unit tests for pyredis/datastructures/avl.py: insert, delete, balance and rank."""

import math
import random
import unittest

from pyredis.datastructures.avl import AVLNode, AVLTree


class Data(AVLNode):
    # A minimal node for testing the tree on its own: ordered by val
    def __init__(self, val: int):
        super().__init__()
        self.val = val

    def __lt__(self, other: "Data") -> bool:
        return self.val < other.val


def verify(tree: AVLTree, node, parent=None) -> list:
    """Check every AVL rule below node and return its nodes in order.

    For every node: both sides of each link agree, depth and cnt match the
    children, the two sides differ in depth by at most 1, and values are sorted.
    """
    if node is None:
        return []
    assert node.parent is parent, "child.parent does not match parent.left/right"
    left = verify(tree, node.left, node)
    right = verify(tree, node.right, node)
    assert node.depth == 1 + max(tree.get_depth(node.left), tree.get_depth(node.right))
    assert node.cnt == 1 + tree.get_cnt(node.left) + tree.get_cnt(node.right)
    assert abs(tree.get_balance(node)) <= 1, "unbalanced"
    if node.left:
        assert not node < node.left, "left child is bigger"
    if node.right:
        assert not node.right < node, "right child is smaller"
    return left + [node] + right


def values(tree: AVLTree) -> list[int]:
    # Verify the whole tree, then return its values in order
    return [n.val for n in verify(tree, tree.root)]


def build(vals) -> tuple[AVLTree, list[Data]]:
    tree = AVLTree()
    nodes = [Data(v) for v in vals]
    for n in nodes:
        tree.insert(n)
    return tree, nodes


class TestInsert(unittest.TestCase):
    def test_empty_tree(self):
        self.assertIsNone(AVLTree().root)

    def test_single_node_is_root(self):
        tree, [n] = build([5])
        self.assertIs(tree.root, n)
        self.assertEqual(values(tree), [5])

    def test_sorted_inserts_stay_balanced(self):
        # The worst case for a plain BST: it would become a straight line
        for vals in (range(1000), range(1000, 0, -1)):
            with self.subTest(first=vals[0]):
                tree, _ = build(vals)
                self.assertEqual(values(tree), sorted(vals))
                self.assertLessEqual(tree.root.depth, 1.45 * math.log2(1000 + 2))

    def test_insert_at_every_position(self):
        # Trees of size 0..60 with even values; insert an odd value into each gap
        for size in range(61):
            for gap in range(size + 1):
                tree, _ = build(range(0, 2 * size, 2))
                tree.insert(Data(2 * gap - 1))
                expected = sorted(list(range(0, 2 * size, 2)) + [2 * gap - 1])
                self.assertEqual(values(tree), expected)

    def test_duplicates(self):
        tree, _ = build([3, 1, 3, 3, 2, 1])
        self.assertEqual(values(tree), [1, 1, 2, 3, 3, 3])


class TestDelete(unittest.TestCase):
    def test_delete_only_node(self):
        tree, [n] = build([5])
        tree.delete(n)
        self.assertIsNone(tree.root)

    def test_delete_every_position(self):
        # Covers leaves, one child, two children and the root, at every size
        for size in range(1, 61):
            for k in range(size):
                tree, nodes = build(range(size))
                tree.delete(nodes[k])
                expected = [v for v in range(size) if v != k]
                self.assertEqual(values(tree), expected)

    def test_deleted_node_is_reset(self):
        tree, nodes = build(range(7))
        victim = nodes[3]  # the root, with two children
        tree.delete(victim)
        self.assertIsNone(victim.left)
        self.assertIsNone(victim.right)
        self.assertIsNone(victim.parent)
        self.assertEqual((victim.depth, victim.cnt), (1, 1))

    def test_deleted_node_can_be_inserted_again(self):
        tree, nodes = build(range(10))
        n = nodes[4]
        tree.delete(n)
        n.val = 100
        tree.insert(n)
        self.assertEqual(values(tree), [0, 1, 2, 3, 5, 6, 7, 8, 9, 100])

    def test_two_children_moves_nodes_not_values(self):
        # Every node still in the tree must be one of the original objects
        tree, nodes = build(range(15))
        tree.delete(nodes[7])
        remaining = []

        def walk(n):
            if n:
                walk(n.left)
                remaining.append(n)
                walk(n.right)

        walk(tree.root)
        self.assertEqual([n.val for n in remaining], [v for v in range(15) if v != 7])
        for n in remaining:
            self.assertIs(n, nodes[n.val])

    def test_random_inserts_and_deletes(self):
        rng = random.Random(1)
        for _ in range(100):
            tree, alive = AVLTree(), []
            for _ in range(300):
                if alive and rng.random() < 0.4:
                    n = alive.pop(rng.randrange(len(alive)))
                    tree.delete(n)
                else:
                    n = Data(rng.randrange(100))
                    tree.insert(n)
                    alive.append(n)
                self.assertEqual(values(tree), sorted(n.val for n in alive))


class TestRank(unittest.TestCase):
    def test_rank_of_every_node(self):
        for size in range(1, 61):
            tree, nodes = build(range(size))
            for i, n in enumerate(nodes):
                self.assertEqual(tree.rank(n), i)

    def test_rank_after_random_changes(self):
        rng = random.Random(2)
        tree, alive = AVLTree(), []
        for _ in range(2000):
            if alive and rng.random() < 0.4:
                tree.delete(alive.pop(rng.randrange(len(alive))))
            else:
                n = Data(rng.randrange(10**6))
                tree.insert(n)
                alive.append(n)
        alive.sort(key=lambda n: n.val)
        self.assertEqual([tree.rank(n) for n in alive], list(range(len(alive))))


class TestSelect(unittest.TestCase):
    def test_every_position(self):
        for size in range(61):
            tree, nodes = build(range(size))
            for i, n in enumerate(nodes):
                self.assertIs(tree.select(i), n)

    def test_out_of_range(self):
        self.assertIsNone(AVLTree().select(0))
        tree, _ = build(range(7))
        for r in (-1, -100, 7, 100):
            with self.subTest(r=r):
                self.assertIsNone(tree.select(r))

    def test_select_is_the_reverse_of_rank(self):
        rng = random.Random(5)
        tree, alive = AVLTree(), []
        for _ in range(2000):
            if alive and rng.random() < 0.4:
                tree.delete(alive.pop(rng.randrange(len(alive))))
            else:
                n = Data(rng.randrange(10**6))
                tree.insert(n)
                alive.append(n)
        for n in alive:
            self.assertIs(tree.select(tree.rank(n)), n)


if __name__ == "__main__":
    unittest.main()
