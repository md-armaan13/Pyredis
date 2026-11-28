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

    def _insert(self, key: bytes, val: bytes) -> None:
        _hashcode = fnv1a_hash(key)
        bucket_index = self._get_index(_hashcode)
        head = self.tab[bucket_index]

        # iterate through the linked list
        while head:
            if head.hcode == _hashcode and head.key == key:
                head.val = val
                return
            head = head.next
        # create a new node
        node = HNode(key, val, _hashcode)
        node.next = self.tab[bucket_index]
        self.tab[bucket_index] = node
        self.size += 1

    def _lookup(self, key: bytes) -> Optional[bytes]:
        _hashcode = fnv1a_hash(key)
        bucket_index = self._get_index(_hashcode)
        head = self.tab[bucket_index]

        while head:
            if head.hcode == _hashcode and head.key == key:
                return head.val
            head = head.next
        return None

    def _delete(self, key: bytes) -> Optional[bytes]:
        _hashcode = fnv1a_hash(key)
        bucket_index = self._get_index(_hashcode)
        head = self.tab[bucket_index]
        prev = None
        while head:
            if head.hcode == _hashcode and head.key == key:
                if prev is None:
                    self.tab[bucket_index] = head.next
                else:
                    prev.next = head.next

                self.size -= 1
                return head.val

            prev = head
            head = head.next
        return None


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
