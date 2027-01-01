from typing import Optional
from pyredis.datastructures.heap import HeapItem, heap_delete, heap_insert, heap_update
from pyredis.datastructures.hmap import HMap, HNode


from pyredis.utils import now_ms

g_map = HMap()
g_heap: list[HeapItem] = []

K_MAX_EXPIRE_WORK = 2000


def get_ttl(index: int) -> int:
    deadline = g_heap[index].value
    ttl_ms = max(0, deadline - now_ms())
    return ttl_ms


def get_front_node() -> HNode | None:
    if len(g_heap) > 0:
        return g_heap[0].ref
    else:
        return None


def process_key_deletion(now: int) -> None:
    """Delete all expired keys."""
    nworks = 0
    while len(g_heap) > 0 and g_heap[0].value <= now:
        node = get_front_node()
        if node is None:
            break
        db_del(node.key)
        nworks += 1
        if nworks >= K_MAX_EXPIRE_WORK:
            break


def db_next_deadline() -> int | None:
    """Return the next deadline, or None if there are no entries with a deadline."""
    if len(g_heap) == 0:
        return None
    return g_heap[0].value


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


def db_get(key: bytes) -> Optional[bytes]:
    node = g_map._get_hnode(key)
    if node is None:
        return None
    if node.heap_idx is not None:
        ttl = get_ttl(node.heap_idx)
        if ttl == 0:
            db_del(key)
            return None
    return node.val


def db_set(key: bytes, value: bytes, ttl_ms: Optional[int] = None) -> None:

    node = g_map.insert(key, value)
    if ttl_ms is not None:
        entry_set_ttl(node, ttl_ms)
    else:
        entry_set_ttl(node, -1)


def db_del(key: bytes) -> bool:

    node = g_map.delete(key)
    if node is not None:
        entry_set_ttl(node, -1)
        return True
    return False


def db_items() -> list[tuple[bytes, bytes, int | None]]:
    """(key, value, ms left to live, or None for no TTL) for every key that hasn't expired,
    in hash table order. Expired keys are left out but not deleted here."""
    now = now_ms()
    items = []
    for key in g_map.keys():
        node = g_map._get_hnode(key)
        if node.heap_idx is None:
            items.append((key, node.val, None))
        elif g_heap[node.heap_idx].value > now:
            items.append((key, node.val, g_heap[node.heap_idx].value - now))
    return items


def db_keys() -> list[bytes]:
    """Every key that hasn't expired, as Redis's KEYS lists them."""
    return [key for key, _, _ in db_items()]


def db_flush() -> None:
    """Delete all keys and their TTLs."""
    g_map.clear()
    g_heap.clear()
