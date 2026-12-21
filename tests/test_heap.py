"""Unit tests for pyredis/heap.py: the binary min-heap behind TTL timers (Ch 13)."""

import random
import unittest

from pyredis.heap import (
    HeapItem,
    heap_down,
    heap_left_child,
    heap_parent,
    heap_right_child,
    heap_up,
    heap_update,
)


class Owner:
    """Stands in for a key's record (the HNode from lesson 13.7 on).

    All the heap needs from it is a place to write where its item now sits.
    """

    def __init__(self, name: str = ""):
        self.name = name
        self.heap_idx = -1  # -1 means "not in the heap"


def make_heap(vals: list[int]) -> list[HeapItem]:
    """Wrap vals in items exactly as given (no reordering), each with an owner."""
    heap = []
    for i, v in enumerate(vals):
        item = HeapItem(v)
        item.ref = Owner()
        item.ref.heap_idx = i
        heap.append(item)
    return heap


def push(heap: list[HeapItem], value: int, owner: Owner | None = None) -> HeapItem:
    """Insert like the book: append as a leaf, then let heap_up place it."""
    item = HeapItem(value)
    item.ref = owner if owner is not None else Owner()
    heap.append(item)
    heap_up(heap, len(heap) - 1)
    return item


def pop_min(heap: list[HeapItem]) -> HeapItem:
    """Remove the root like the book: move the last item into the root's slot, then sink it."""
    top = heap[0]
    last = heap.pop()
    if heap:
        heap[0] = last
        heap_down(heap, 0)
    return top


def delete_at(heap: list[HeapItem], index: int) -> HeapItem:
    """Delete like the book: move the last item into index, shrink, then fix index."""
    removed = heap[index]
    last = heap.pop()
    if index < len(heap):
        heap[index] = last
        heap_update(heap, index)
    return removed


def values(heap: list[HeapItem]) -> list[int]:
    return [item.value for item in heap]


def is_heap(heap: list[HeapItem]) -> bool:
    """The heap property: no parent is bigger than its kids."""
    return all(heap[heap_parent(i)].value <= heap[i].value for i in range(1, len(heap)))


def positions_in_sync(heap: list[HeapItem]) -> bool:
    """The back-reference rule: every item's owner knows the item's index."""
    return all(item.ref.heap_idx == i for i, item in enumerate(heap))


class TestIndexMath(unittest.TestCase):
    def test_matches_the_lesson_table(self):
        self.assertEqual([heap_parent(i) for i in (1, 2, 4, 9, 13)], [0, 0, 1, 4, 6])
        self.assertEqual((heap_left_child(0), heap_right_child(0)), (1, 2))
        self.assertEqual((heap_left_child(6), heap_right_child(6)), (13, 14))

    def test_parent_of_a_child_is_the_node_itself(self):
        for i in range(1000):
            self.assertEqual(heap_parent(heap_left_child(i)), i)
            self.assertEqual(heap_parent(heap_right_child(i)), i)


class TestHeapUp(unittest.TestCase):
    def test_lesson_walkthrough_insert_2(self):
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        push(heap, 2)
        self.assertEqual(values(heap), [1, 2, 3, 5, 6, 4, 8, 9])

    def test_new_minimum_rises_to_the_root(self):
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        item = push(heap, 0)
        self.assertIs(heap[0], item)
        self.assertEqual(values(heap), [0, 1, 3, 5, 6, 4, 8, 9])

    def test_push_into_empty_heap(self):
        heap = []
        item = push(heap, 7)
        self.assertEqual(heap, [item])

    def test_bigger_than_parent_stays_a_leaf(self):
        heap = make_heap([1, 5, 3])
        item = push(heap, 10)
        self.assertIs(heap[3], item)
        self.assertEqual(values(heap), [1, 5, 3, 10])

    def test_equal_to_parent_does_not_move(self):
        # The comparison is strict: an equal deadline stops the climb
        heap = make_heap([1, 5, 3])
        item = push(heap, 5)
        self.assertIs(heap[3], item)

    def test_decreased_value_in_the_middle_rises(self):
        # PEXPIRE with a shorter TTL: an item that isn't the last one gets smaller
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        heap[4].value = 0
        heap_up(heap, 4)
        self.assertEqual(values(heap), [0, 1, 3, 9, 5, 4, 8])

    def test_items_are_moved_not_copied(self):
        heap = make_heap([1, 5, 3, 9, 6, 4, 8, 2])
        before = [id(item) for item in heap]
        heap_up(heap, 7)
        self.assertCountEqual([id(item) for item in heap], before)

    def test_random_pushes_keep_the_heap_property(self):
        rng = random.Random(13)
        for _ in range(500):
            heap = []
            for _ in range(rng.randint(1, 60)):
                push(heap, rng.randint(0, 20))  # small range: lots of equal values
                self.assertTrue(is_heap(heap), values(heap))
            self.assertEqual(heap[0].value, min(values(heap)))


class TestHeapDown(unittest.TestCase):
    def test_lesson_walkthrough_pop_min(self):
        # [1, 2, 3, 5, 6, 4, 8, 9] with the root replaced by the last item
        heap = make_heap([9, 2, 3, 5, 6, 4, 8])
        heap_down(heap, 0)
        self.assertEqual(values(heap), [2, 5, 3, 9, 6, 4, 8])
        self.assertTrue(positions_in_sync(heap))

    def test_right_child_is_compared_with_the_smallest_so_far(self):
        # Regression: at the second level the right child was compared with
        # the stale copy left in the gap instead of the sinking item
        heap = make_heap([10, 1, 50, 20, 5])
        heap_down(heap, 0)
        self.assertEqual(values(heap), [1, 5, 50, 20, 10])
        self.assertTrue(positions_in_sync(heap))

    def test_picks_the_smaller_child(self):
        for vals, expected in (([9, 3, 5], [3, 9, 5]), ([9, 5, 3], [3, 5, 9])):
            with self.subTest(vals=vals):
                heap = make_heap(vals)
                heap_down(heap, 0)
                self.assertEqual(values(heap), expected)

    def test_equal_children_left_one_moves_up(self):
        heap = make_heap([9, 4, 4])
        left = heap[1]
        heap_down(heap, 0)
        self.assertIs(heap[0], left)

    def test_only_a_left_child(self):
        heap = make_heap([9, 1])
        heap_down(heap, 0)
        self.assertEqual(values(heap), [1, 9])
        self.assertTrue(positions_in_sync(heap))

    def test_not_bigger_than_children_stays(self):
        heap = make_heap([1, 5, 3])
        root = heap[0]
        heap_down(heap, 0)
        self.assertIs(heap[0], root)
        self.assertEqual(values(heap), [1, 5, 3])

    def test_equal_to_smaller_child_does_not_move(self):
        # The comparison is strict: an equal deadline stops the sinking
        heap = make_heap([5, 5, 7])
        root = heap[0]
        heap_down(heap, 0)
        self.assertIs(heap[0], root)

    def test_leaf_does_not_move(self):
        heap = make_heap([1, 5, 3, 9])
        heap[3].value = 100
        heap_down(heap, 3)
        self.assertEqual(values(heap), [1, 5, 3, 100])

    def test_increased_value_in_the_middle_sinks(self):
        # PEXPIRE with a longer TTL: an item that isn't the root gets bigger
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        heap[1].value = 10
        heap_down(heap, 1)
        self.assertEqual(values(heap), [1, 6, 3, 9, 10, 4, 8])
        self.assertTrue(positions_in_sync(heap))

    def test_random_pop_min_until_empty(self):
        rng = random.Random(14)
        for _ in range(500):
            heap = []
            for _ in range(rng.randint(1, 60)):
                push(heap, rng.randint(0, 20))
            popped = []
            while heap:
                popped.append(pop_min(heap).value)
                self.assertTrue(is_heap(heap), values(heap))
                self.assertTrue(positions_in_sync(heap))
            self.assertEqual(popped, sorted(popped))


class TestHeapUpdate(unittest.TestCase):
    def test_insert_rises_like_heap_up(self):
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        item = HeapItem(2)
        item.ref = Owner()
        heap.append(item)
        heap_update(heap, 7)
        self.assertEqual(values(heap), [1, 2, 3, 5, 6, 4, 8, 9])
        self.assertTrue(positions_in_sync(heap))

    def test_earlier_deadline_rises(self):
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        heap[4].value = 0
        heap_update(heap, 4)
        self.assertEqual(values(heap), [0, 1, 3, 9, 5, 4, 8])
        self.assertTrue(positions_in_sync(heap))

    def test_later_deadline_sinks(self):
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        heap[1].value = 10
        heap_update(heap, 1)
        self.assertEqual(values(heap), [1, 6, 3, 9, 10, 4, 8])
        self.assertTrue(positions_in_sync(heap))

    def test_root_with_later_deadline_sinks(self):
        # Without the index > 0 guard, the root's "parent" is heap[-1] (9 here),
        # 6 < 9 sends the root up instead of down, and it never sinks
        heap = make_heap([1, 5, 3, 9])
        heap[0].value = 6
        heap_update(heap, 0)
        self.assertEqual(values(heap), [3, 5, 6, 9])
        self.assertTrue(positions_in_sync(heap))

    def test_unchanged_value_does_not_move(self):
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        before = list(heap)
        for i in range(len(heap)):
            heap_update(heap, i)
        self.assertEqual(heap, before)

    def test_delete_replacement_goes_up(self):
        # The lesson example: the last item comes from the right branch
        # and is smaller than the deleted slot's parent
        heap = make_heap([1, 10, 2, 11, 12, 3, 4])
        delete_at(heap, 3)
        self.assertEqual(values(heap), [1, 4, 2, 10, 12, 3])
        self.assertTrue(positions_in_sync(heap))

    def test_delete_replacement_goes_down(self):
        heap = make_heap([1, 5, 3, 9, 6, 4, 8])
        delete_at(heap, 2)
        self.assertEqual(values(heap), [1, 5, 4, 9, 6, 8])
        self.assertTrue(positions_in_sync(heap))

    def test_delete_the_last_item(self):
        heap = make_heap([1, 5, 3, 9])
        removed = delete_at(heap, 3)
        self.assertEqual(removed.value, 9)
        self.assertEqual(values(heap), [1, 5, 3])

    def test_delete_the_root(self):
        heap = make_heap([1, 2, 3, 5, 6, 4, 8, 9])
        removed = delete_at(heap, 0)
        self.assertEqual(removed.value, 1)
        self.assertEqual(values(heap), [2, 5, 3, 9, 6, 4, 8])

    def test_delete_the_only_item(self):
        heap = make_heap([7])
        delete_at(heap, 0)
        self.assertEqual(heap, [])

    def test_random_insert_update_delete_by_owner(self):
        # What the TTL code will do: PEXPIRE inserts or changes a deadline,
        # DEL finds the key's item through heap_idx alone, never by searching
        rng = random.Random(15)
        for _ in range(200):
            heap, live = [], []
            for _ in range(rng.randint(1, 200)):
                op = rng.random()
                if op < 0.4 or not live:
                    owner = Owner()
                    item = HeapItem(rng.randint(0, 50))
                    item.ref = owner
                    heap.append(item)
                    heap_update(heap, len(heap) - 1)
                    live.append(owner)
                elif op < 0.7:
                    owner = rng.choice(live)
                    heap[owner.heap_idx].value = rng.randint(0, 50)
                    heap_update(heap, owner.heap_idx)
                else:
                    owner = live.pop(rng.randrange(len(live)))
                    removed = delete_at(heap, owner.heap_idx)
                    self.assertIs(removed.ref, owner)
                self.assertTrue(is_heap(heap), values(heap))
                self.assertTrue(positions_in_sync(heap))
                self.assertEqual(len(heap), len(live))


class TestBackReferences(unittest.TestCase):
    """heap[i].ref.heap_idx == i must hold after every move (lesson 13.6)."""

    def test_new_item_learns_its_index(self):
        heap, a = [], Owner("a")
        push(heap, 50, a)
        self.assertEqual(a.heap_idx, 0)

    def test_lesson_example_a_b_c_d(self):
        heap = []
        a, b, c, d = Owner("a"), Owner("b"), Owner("c"), Owner("d")
        push(heap, 50, a)
        push(heap, 30, b)
        push(heap, 40, c)
        push(heap, 10, d)
        self.assertEqual([item.ref for item in heap], [d, b, c, a])
        self.assertEqual([d.heap_idx, b.heap_idx, c.heap_idx, a.heap_idx], [0, 1, 2, 3])

    def test_random_pushes_keep_positions_in_sync(self):
        rng = random.Random(6)
        for _ in range(500):
            heap = []
            for _ in range(rng.randint(1, 60)):
                push(heap, rng.randint(0, 20))
                self.assertTrue(positions_in_sync(heap))


if __name__ == "__main__":
    unittest.main()
