from typing import Optional

from pyredis.heap import HeapItem, heap_delete, heap_insert, heap_update
from pyredis.utils import now_ms
from pyredis.zset import ZSet, dispose
from pyredis.thread_pool import ThreadPool

K_RESIZING_WORK = 128  # move at most 128 nodes per command
K_MAX_LOAD_FACTOR = 8  # grow when there are 8 nodes per bucket on average
K_MAX_EXPIRE_WORK = 2000
K_LARGE_CONTAINER_SIZE = 10000

thread_pool = ThreadPool(4)

class HNode:
    """One key/value pair, and a link to the next node in the same bucket."""

    def __init__(self, key: bytes, val: bytes | ZSet, hcode: int):
        """hcode is the key's hash, saved so the node is never hashed again."""
        self.key = key
        self.val = val
        self.next: Optional[HNode] = None
        self.hcode = hcode
        self.heap_idx: Optional[int] = None


class HTable:
    """A fixed-size hashtable: n buckets, each a linked list of HNodes.

    It never grows and never hashes keys itself; HMap does both.
    """

    def __init__(self, n: int = 8):
        """Create n empty buckets. n must be a power of 2."""
        # n (number of buckets) must be a power of 2 (1, 2, 4, 8, 16, ...)
        # so that the mask below works. See the explanation on self.mask
        assert n > 0 and (n & (n - 1)) == 0
        self.tab: list[Optional[HNode]] = [None] * n

        # mask turns a huge hash into a bucket index from 0 to n-1:
        #     idx = hcode & mask      (same result as hcode % n, but faster)

        # & keeps a bit only if it is 1 in both numbers, so a mask made of
        # all 1s keeps the last few bits of the hash and drops the rest.
        # With n = 8, mask = 7 = 0b0111 keeps the last 3 bits, giving 0..7:
        #     hcode  = 13 = 0b1101
        #     mask   =  7 = 0b0111
        #     result =  5 = 0b0101  -> bucket 5   (and 13 % 8 == 5 too)

        # Bonus: when the table doubles (8 -> 16), the mask gains one bit, so
        # a node in bucket i moves to either bucket i or bucket i + 8
        self.mask: int = n - 1
        self.size: int = 0

    def _get_index(self, _hash: int) -> int:
        """Return the bucket a hash belongs to (same as _hash % n, but faster)."""
        return _hash & self.mask

    def _find(self, key: bytes, hcode: int) -> tuple[Optional[HNode], Optional[HNode]]:
        """Search one bucket for key.

        Returns (prev, node). node is None if the key is missing; prev is the
        node before it (None if node is the bucket head), which _detach needs.
        """
        prev = None
        node = self.tab[self._get_index(hcode)]
        while node:
            if node.hcode == hcode and node.key == key:
                return prev, node
            prev = node
            node = node.next
        return None, None

    def _insert_node(self, node: HNode) -> None:
        """Push a node onto the front of its bucket.

        No search and no hashing: it uses the saved hcode, so resizing can
        move existing nodes as they are. The caller makes sure the key is new.
        """
        bucket_index = self._get_index(node.hcode)
        node.next = self.tab[bucket_index]
        self.tab[bucket_index] = node
        self.size += 1

    def _detach(self, prev: Optional[HNode], node: HNode) -> None:
        """Unlink a node located by _find, given the node before it (or None)."""
        if prev is None:
            self.tab[self._get_index(node.hcode)] = node.next
        else:
            prev.next = node.next
        node.next = None
        self.size -= 1


class HMap:
    """The keyspace: two HTables that let the table grow without pausing.

    ht1 is the newer, bigger table and receives every new node. ht2 is the
    older table being emptied during a resize, and is None otherwise.
    """

    def __init__(self):
        """Start with one table and no resize in progress."""
        self.ht1 = HTable()  # newer
        self.ht2: Optional[HTable] = None  # older; None means "not resizing"
        self.resizing_pos = 0  # which bucket of ht2 to move next

    @staticmethod
    def fnv1a_hash(data: bytes) -> int:
        """Hash a key into a 64-bit number with FNV-1a.

        For each byte: XOR it into the low bits, then multiply by the FNV prime
        to spread it through all 64 bits. The & keeps the result at 64 bits,
        because Python ints never overflow the way C ints do.
        """
        hcode = 0xCBF29CE484222325
        for byte in data:
            hcode ^= byte
            hcode = (hcode * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
        return hcode

    def _help_resizing(self) -> None:
        """Move up to K_RESIZING_WORK nodes from ht2 (older) into ht1 (newer).

        Called by every operation so a resize finishes a little at a time
        instead of pausing the server. Sets ht2 to None once it is empty.
        """
        if self.ht2 is None:
            return

        node_processed = 0
        while node_processed < K_RESIZING_WORK and self.ht2.size > 0:
            bucket_head = self.ht2.tab[self.resizing_pos]
            if bucket_head is None:
                self.resizing_pos += 1
                continue

            self.ht2._detach(None, bucket_head)
            self.ht1._insert_node(bucket_head)
            node_processed += 1

        if self.ht2.size == 0:
            self.ht2 = None
            self.resizing_pos = 0

    def _start_resizing(self) -> None:
        """Begin a resize: ht1 becomes ht2, and ht1 is a new table twice as big.

        Moves no nodes, so it's instant; _help_resizing does the moving.
        """
        assert self.ht2 is None
        self.ht2 = self.ht1
        self.ht1 = HTable(len(self.ht2.tab) * 2)
        self.resizing_pos = 0

    def _find(
        self, key: bytes, hcode: int
    ) -> tuple[Optional[HTable], Optional[HNode], Optional[HNode]]:
        """Search ht1, then ht2 if a resize is in progress.

        Returns (table, prev, node), where table is the HTable the key was
        found in (delete needs it), or (None, None, None) if the key is missing.
        """
        prev, node = self.ht1._find(key, hcode)
        if node is not None:
            return (self.ht1, prev, node)
        if self.ht2 is not None:
            prev, node = self.ht2._find(key, hcode)
            if node is not None:
                return (self.ht2, prev, node)
        return (None, None, None)

    def _get_hnode(self, key: bytes) -> Optional[HNode]:
        """Find a key and return its HNode, or None if the key is missing."""
        self._help_resizing()
        _, _, node = self._find(key, self.fnv1a_hash(key))
        return node

    def lookup(self, key: bytes) -> Optional[bytes] | ZSet | None:
        """Find a key and return its value, or None if the key is missing."""
        node = self._get_hnode(key)
        if node is None:
            return None
        return node.val

    def insert(self, key: bytes, val: bytes) -> None:
        """Set key to val: update the node if the key exists, else add a new one.

        New nodes always go into ht1. Starts a resize once ht1 averages
        K_MAX_LOAD_FACTOR nodes per bucket, unless one is already running.
        """
        hcode = self.fnv1a_hash(key)
        _, _, node = self._find(key, hcode)
        if node is not None:
            node.val = val
        else:
            node = HNode(key, val, hcode)
            self.ht1._insert_node(node)
            _is_full = self.ht1.size >= len(self.ht1.tab) * K_MAX_LOAD_FACTOR
            if self.ht2 is None and _is_full:
                self._start_resizing()

        self._help_resizing()

    def delete(self, key: bytes) -> HNode | None:
        """Delete a key and return its HNode, or None if the key is missing."""
        self._help_resizing()
        hcode = self.fnv1a_hash(key)
        table, prev, node = self._find(key, hcode)
        if node is None:
            return None
        table._detach(prev, node)
        return node

    def size(self) -> int:
        """Return the number of keys in the database."""
        return self.ht1.size + (self.ht2.size if self.ht2 is not None else 0)

    def clear(self) -> None:
        """Remove all keys from the database."""
        self.ht1 = HTable()
        self.ht2 = None
        self.resizing_pos = 0

    def keys(self) -> list[bytes]:
        """Return a list of all keys in the database."""
        result = []
        for table in (self.ht1, self.ht2):
            if table is None:  # ht2 is None when not resizing
                continue
            for node in table.tab:
                while node:
                    result.append(node.key)
                    node = node.next
        return result


# The keyspace. Commands only go through the functions below, so swapping
# the storage only changes this file
g_map = HMap()
g_heap: list[HeapItem] = []

def get_front_node() -> HeapItem | None:
    if len(g_heap) > 0:
        return g_heap[0].ref
    else:
        return None

def process_key_deletion(now : int) -> None:
    """Delete all expired keys."""
    nworks = 0
    while(len(g_heap) > 0 and g_heap[0].value <= now):
        node = get_front_node()
        if node is None:

            break
        db_del(node.key)
        nworks += 1
        if nworks >= K_MAX_EXPIRE_WORK:
            break
def get_ttl(index: int) -> int:
    deadline = g_heap[index].value
    ttl_ms =  max(0,deadline - now_ms())
    return ttl_ms

def entry_set_ttl(node: HNode, ttl_ms: int) -> None:
    if ttl_ms < 0 and node.heap_idx is not None:
        index = node.heap_idx
        heap_delete(g_heap, index)
        node.heap_idx = None

    elif ttl_ms >= 0:
        if node.heap_idx is None:
            deadline = now_ms() + ttl_ms
            heap_insert(g_heap, HeapItem(deadline, node))

        else:
            index = node.heap_idx
            heap_node = g_heap[index]
            heap_node.value = now_ms() + ttl_ms
            heap_update(g_heap, index)

def db_next_deadline() -> int | None:
    """Return the next deadline, or None if there are no entries with a deadline."""
    if len(g_heap) == 0:
        return None
    return g_heap[0].value


def db_get(key: bytes) -> Optional[bytes]:
    return g_map.lookup(key)


def db_set(key: bytes, value: bytes) -> None:
    g_map.insert(key, value)


def db_del(key: bytes) -> bool:

    node = g_map.delete(key)
    if node is not None:
        entry_set_ttl(node, -1)
        if isinstance(node.val, ZSet):
            if node.val.size() > K_LARGE_CONTAINER_SIZE:
                    thread_pool.submit(dispose, node.val)
            else:
                dispose(node.val)
        return True
    return False


def db_keys() -> list[bytes]:
    return g_map.keys()


def db_lookup_node(key: bytes) -> Optional[HNode]:
    return g_map._get_hnode(key)