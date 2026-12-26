from pyredis.datastructures.heap import HeapItem
from pyredis.datastructures.hmap import HMap

from typing import Optional

from pyredis.utils import now_ms

g_map = HMap()
g_heap: list[HeapItem] = []


def get_ttl(index: int) -> int:
    deadline = g_heap[index].value
    ttl_ms = max(0, deadline - now_ms())
    return ttl_ms


def db_get(key: bytes) -> Optional[bytes]:
    return g_map.lookup(key)


def db_set(key: bytes, value: bytes) -> None:
    g_map.insert(key, value)
