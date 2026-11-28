from typing import Optional

# The keyspace. Commands only go through the functions below, so swapping
# this dict for our own hashtable later only changes this file
g_map: dict[bytes, bytes] = {}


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
