from typing import Optional

# The keyspace. Commands only go through the functions below, so swapping
# this dict for our own hashtable later only changes this file
g_map: dict[bytes, bytes] = {}

K_RESIZING_WORK = 128  # move at most 128 nodes per command
K_MAX_LOAD_FACTOR = 8  # grow when there are 8 nodes per bucket on average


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


class HNode:
    """One key/value pair, and a link to the next node in the same bucket."""

    def __init__(self, key: bytes, val: bytes, hcode: int):
        """hcode is the key's hash, saved so the node is never hashed again."""
        self.key = key
        self.val = val
        self.next: Optional[HNode] = None
        self.hcode = hcode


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

            node = bucket_head
            self.ht2._detach(None, node)
            self.ht1._insert_node(node)
            node_processed += 1

        if self.ht2.size == 0:
            self.ht2 = None
            self.resizing_pos = 0

        return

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


def db_get(key: bytes) -> Optional[bytes]:
    return g_map.get(key)


def db_set(key: bytes, value: bytes) -> None:
    g_map[key] = value


def db_del(key: bytes) -> bool:
    # True if the key existed
    if key in g_map:
        del g_map[key]
        return True
    return False
