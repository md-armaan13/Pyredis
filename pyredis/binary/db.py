from typing import Optional

from pyredis.datastructures.heap import HeapItem, heap_delete, heap_insert, heap_update
from pyredis.datastructures.hmap import HMap, HNode
from pyredis.datastructures.zset import ZSet, dispose
from pyredis.thread_pool import ThreadPool
from pyredis.utils import now_ms

K_MAX_EXPIRE_WORK = 2000
K_LARGE_CONTAINER_SIZE = 10000

thread_pool = ThreadPool(4)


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