import math
from typing import Optional

from pyredis.binary.db import db_del, db_get, db_keys, db_lookup_node, db_set, entry_set_ttl, get_ttl
from pyredis.binary.protocol import (
    ERR_ARG,
    ERR_TYPE,
    ERR_UNKNOWN,
    _encode_arr,
    _encode_dbl,
    _encode_err,
    _encode_int,
    _encode_nill,
    _encode_str,
)
from pyredis.datastructures.zset import ZSet

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1

def _get(cmd: list[bytes], data: bytearray) -> None:
    value = db_get(cmd[1])
    if value is None:
        _encode_nill(data)
    elif isinstance(value, bytes):
        _encode_str(data, value)
    else:
        _encode_err(data, ERR_TYPE, "expect string")

def _set(cmd: list[bytes], data: bytearray) -> None:
    key, value = cmd[1], cmd[2]
    db_set(key, value)
    _encode_str(data, b"OK")


def _del(cmd: list[bytes], data: bytearray) -> None:
    _encode_int(data, db_del(cmd[1]))


def _keys(data: bytearray) -> None:
    keys = db_keys()
    _encode_arr(data, len(keys))
    for key in keys:
        _encode_str(data, key)

def _zadd(cmd: list[bytes], data: bytearray) -> None:
    key, score, member = cmd[1], cmd[2], cmd[3]
    try:
        score = float(score)
        if math.isnan(score):
            _encode_err(data, ERR_ARG, "expect float")
            return
    except ValueError:
        _encode_err(data, ERR_ARG, "expect float")
        return
    zset = db_get(key)
    added = 0
    if zset is None:
        zset = ZSet()
        added = zset.add(member, score)
        db_set(key, zset)
    else:
        if isinstance(zset, ZSet):
            added = zset.add(member, score)
        else:
            _encode_err(data, ERR_TYPE, "expect zset")
            return
    _encode_int(data, added)

def _zscore(cmd: list[bytes], data: bytearray) -> None:
    key , member = cmd[1], cmd[2]
    zset = db_get(key)
    if zset is None:
        _encode_nill(data)
        return
    if isinstance(zset, ZSet):
        node = zset.lookup(member)
        if node is None:
            _encode_nill(data)
        else:
            _encode_dbl(data, node.score)
    else:
        _encode_err(data, ERR_TYPE, "expect zset")

def _zrem(cmd: list[bytes], data: bytearray) -> None:
    key, member = cmd[1], cmd[2]
    zset = db_get(key)
    if zset is None:
        _encode_int(data, 0)
        return
    if isinstance(zset, ZSet):
        removed = zset.remove(member)
        if(zset.size() == 0):
            db_del(key)
        _encode_int(data, removed)
    else:
        _encode_err(data, ERR_TYPE, "expect zset")

def _zquery(cmd: list[bytes], data: bytearray) -> None:
    key, score, name, offset, limit = cmd[1], cmd[2], cmd[3], cmd[4], cmd[5]
    try:

        offset = int(offset)
        limit = int(limit)
    except ValueError:
        _encode_err(data, ERR_ARG, "expect int")
        return
    try:
        score = float(score)
        if math.isnan(score):
            _encode_err(data, ERR_ARG, "expect float")
            return
    except ValueError:
        _encode_err(data, ERR_ARG, "expect float")
        return

    zset = db_get(key)
    if zset is None:
        _encode_arr(data, 0)
        return
    elif not isinstance(zset, ZSet):
        _encode_err(data, ERR_TYPE, "expect zset")
        return
    nodes = zset.query(score, name, offset, limit)
    _encode_arr(data, 2 * len(nodes))
    for node in nodes:
        _encode_str(data, node.name)
        _encode_dbl(data, node.score)

def _pexpire(cmd: list[bytes], data: bytearray) -> None:
    key, ttl_ms = cmd[1], cmd[2]
    try:
        ttl_ms = int(ttl_ms)
        if ttl_ms < INT64_MIN or ttl_ms > INT64_MAX:
            _encode_err(data, ERR_ARG, "ttl_ms out of range")
            return
    except ValueError:
        _encode_err(data, ERR_ARG, "expect int")
        return

    node = db_lookup_node(key)
    if node is None:
        _encode_int(data, 0)
        return

    entry_set_ttl(node, ttl_ms)
    _encode_int(data, 1)

def _pttl(cmd: list[bytes], data: bytearray) -> None:
    key = cmd[1]
    node = db_lookup_node(key)
    if node is None:
        _encode_int(data, -2)
        return
    heap_idx = node.heap_idx
    if heap_idx is None:
        _encode_int(data, -1)
        return
    ttl_ms = get_ttl(heap_idx)
    _encode_int(data, ttl_ms)

def process_command(cmd: Optional[list[bytes]], data: bytearray) -> None:
    # cmd is None when the protocol framed a request but couldn't parse its payload
    if cmd is None or len(cmd) == 0:
        _encode_err(data, ERR_ARG, "bad request")
        return

    cmd_name = cmd[0].lower()

    if len(cmd) == 2 and cmd_name == b"get":
        _get(cmd, data)
    elif len(cmd) == 3 and cmd_name == b"set":
        _set(cmd, data)
    elif len(cmd) == 2 and cmd_name == b"del":
        _del(cmd, data)
    elif len(cmd) == 1 and cmd_name == b"keys":
        _keys(data)
    elif len(cmd) == 4 and cmd_name == b"zadd":
        _zadd(cmd, data)
    elif len(cmd) == 3 and cmd_name == b"zscore":
        _zscore(cmd, data)
    elif len(cmd) == 3 and cmd_name == b"zrem":
        _zrem(cmd, data)
    elif len(cmd) == 6 and cmd_name == b"zquery":
        _zquery(cmd, data)
    elif len(cmd) == 3 and cmd_name == b"pexpire":
        _pexpire(cmd, data)
    elif len(cmd) == 2 and cmd_name == b"pttl":
        _pttl(cmd, data)
    else:
        _encode_err(data, ERR_UNKNOWN, "unknown command")
