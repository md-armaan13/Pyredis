from typing import Optional

# The keyspace. Commands only go through the functions below, so swapping
# this dict for our own hashtable later only changes this file
g_map: dict[bytes, bytes] = {}


def fnv1a_hash(data: bytes) -> int:
    hcode = 0xCBF29CE484222325
    for byte in data:
        hcode ^= byte
        hcode = (hcode * 0x100000001B3) & 0xFFFFFFFFFFFFFFFF
    return hcode


class HNode:
    def __init__(self, key: bytes, val: bytes, hcode: int):
        self.key = key
        self.val = val
        self.next: Optional[HNode] = None
        self.hcode = hcode


class HTable:
    def __init__(self, n: int = 8):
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
        return _hash & self.mask

    def _find(
        self, key: bytes, hcode: int
    ) -> tuple[Optional[HNode], Optional[HNode]]:
        prev = None
        node = self.tab[self._get_index(hcode)]
        while node:
            if node.hcode == hcode and node.key == key:
                return prev, node
            prev = node
            node = node.next
        return None, None

    def _insert_node(self, node: HNode) -> None:
        # Push a node onto the front of its bucket. No search and no hashing:
        bucket_index = self._get_index(node.hcode)
        node.next = self.tab[bucket_index]
        self.tab[bucket_index] = node
        self.size += 1

    def _detach(self, prev: Optional[HNode], node: HNode) -> None:
        # Unlink a node that _find located
        if prev is None:
            self.tab[self._get_index(node.hcode)] = node.next
        else:
            prev.next = node.next
        node.next = None
        self.size -= 1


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
