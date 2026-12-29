"""Command handlers. Each gets the whole request (cmd[0] is the command's name) after
dispatch.py has checked its arity, and appends its reply to data."""

import os

from pyredis.resp.commands.errors import (
    BGSAVE_IN_PROGRESS,
    NOT_AN_INTEGER,
    SYNTAX_ERROR,
    invalid_expire_time,
    unrecognized_replconf_option,
    wrong_arity,
)
from pyredis.resp.config import g_config
from pyredis.resp.db import db_get, db_keys, db_set
from pyredis.resp.rdb import (
    RDBError,
    rdb_add_changes,
    rdb_child_running,
    rdb_lastsave,
    rdb_path,
    rdb_save,
    rdb_save_background,
)
from pyredis.resp.replication import (
    get_g_master_replid,
    replication_fullresync_reply,
    replication_info,
    replication_sync_reply,
)
from pyredis.resp.stringmatch import compile_pattern
from pyredis.resp.protocol import (
    INT64_MAX,
    _encode_array,
    _encode_bulk,
    _encode_err,
    _encode_int,
    _encode_null,
    _encode_simple,
    _parse_int,
)


def _ping(cmd: list[bytes], data: bytearray) -> None:
    if len(cmd) == 1:
        _encode_simple(data, b"PONG")
    elif len(cmd) == 2:
        _encode_bulk(data, cmd[1])
    else:
        _encode_err(data, wrong_arity("ping"))


def _echo(cmd: list[bytes], data: bytearray) -> None:
    if len(cmd) == 2:
        _encode_bulk(data, cmd[1])
    else:
        _encode_err(data, wrong_arity("echo"))


def _get(cmd: list[bytes], data: bytearray) -> None:
    key = cmd[1]
    value = db_get(key)
    if value is None:
        _encode_null(data)
    else:
        _encode_bulk(data, value)


def _set(cmd: list[bytes], data: bytearray) -> None:
    # SET key value [PX milliseconds | EX seconds]
    key = cmd[1]
    value = cmd[2]

    unit = None  # b"PX" or b"EX", or None if no expiry option was given
    raw = None  # the word after it, still unparsed
    i = 3
    while i < len(cmd):
        word = cmd[i].upper()
        if word in (b"PX", b"EX"):
            if unit is not None and unit != word:
                # PX and EX together. The same one twice is allowed: the last one wins
                _encode_err(data, SYNTAX_ERROR)
                return
            if i + 1 == len(cmd):
                # PX or EX with no number after it
                _encode_err(data, SYNTAX_ERROR)
                return
            unit = word
            raw = cmd[i + 1]
            i += 2
        else:
            _encode_err(data, SYNTAX_ERROR)
            return

    ttl_ms = None
    if unit is not None:
        # 2. The number: a strict int64
        n = _parse_int(raw)
        if n is None:
            _encode_err(data, NOT_AN_INTEGER)
            return
        # 3. The time: positive, and EX seconds must still fit in int64 once in ms
        if n <= 0 or (unit == b"EX" and n > INT64_MAX // 1000):
            _encode_err(data, invalid_expire_time("set"))
            return
        ttl_ms = n * 1000 if unit == b"EX" else n

    db_set(key, value, ttl_ms)
    rdb_add_changes()
    _encode_simple(data, b"OK")


def _keys(cmd: list[bytes], data: bytearray) -> None:
    # KEYS pattern. The order is the hash table's, as in Redis: clients can't rely on it
    pattern = cmd[1]
    if pattern == b"*":
        keys = db_keys()
    else:
        match = compile_pattern(pattern)
        keys = [key for key in db_keys() if match(key)]
    _encode_array(data, len(keys))
    for key in keys:
        _encode_bulk(data, key)


def _config_get(cmd: list[bytes], data: bytearray) -> None:
    # lowercase name -> (name as sent, value)
    found: dict[bytes, tuple[bytes, bytes]] = {}
    for name in cmd[2:]:
        key = name.lower()
        if key in g_config and key not in found:
            found[key] = (name, g_config[key])

    _encode_array(data, 2 * len(found))
    for name, value in found.values():
        _encode_bulk(data, name)
        _encode_bulk(data, value)


def _save(cmd: list[bytes], data: bytearray) -> None:
    # SAVE: write the snapshot now, in this thread, so no other client is answered until it's
    # done. Like Redis, a failure is logged and the client only gets "-ERR"
    if rdb_child_running():
        _encode_err(data, BGSAVE_IN_PROGRESS)
        return
    try:
        rdb_save(rdb_path())
    except RDBError as e:
        print(f"Failed saving the DB: {e}")
        _encode_err(data, "ERR")
        return
    _encode_simple(data, b"OK")


def _lastsave(cmd: list[bytes], data: bytearray) -> None:
    _encode_int(data, rdb_lastsave())


def _bgsave(cmd: list[bytes], data: bytearray) -> None:
    # BGSAVE [SCHEDULE]: fork a child that writes the snapshot; the parent replies at once.
    # In Redis, SCHEDULE only matters while an AOF rewrite runs (the save waits for it).
    # Pyredis has no other kind of child, so SCHEDULE is accepted and changes nothing
    if not (len(cmd) == 1 or (len(cmd) == 2 and cmd[1].lower() == b"schedule")):
        _encode_err(
            data, SYNTAX_ERROR
        )  # checked first, as in Redis, even during a save
        return

    if rdb_child_running():
        _encode_err(data, BGSAVE_IN_PROGRESS)
        return

    try:
        rdb_save_background(rdb_path())
    except RDBError as e:
        print(e)  # "can't save in background: fork: ..."
        _encode_err(data, "ERR")
        return
    _encode_simple(data, b"Background saving started")


# INFO's sections, in the order Redis prints them. Each entry holds the function, not its
# text, so a section is built only when asked for and shows the state at that moment
INFO_SECTIONS = [
    (b"replication", replication_info),
]


def _info(cmd: list[bytes], data: bytearray) -> None:
    # INFO [section ...]: one bulk string of "key:value" lines under "# Section" headings.
    # No section named means every one; names are case-insensitive; unknown names are
    # skipped (none known gives an empty string). Sections come in Redis's order, not the
    # order asked, with a blank line between them
    wanted = {name.lower() for name in cmd[1:]}
    parts = [make() for name, make in INFO_SECTIONS if not wanted or name in wanted]
    _encode_bulk(data, b"\r\n".join(parts))


def _replconf(cmd, data) -> None:
    if len(cmd) % 2 == 0:
        _encode_err(data, SYNTAX_ERROR)
        return

    for i in range(1, len(cmd), 2):
        word, value = cmd[i], cmd[i + 1]
        name = word.lower()
        if name not in (b"capa", b"listening-port"):
            _encode_err(data, unrecognized_replconf_option(word))
            return
        if name == b"listening-port":
            value = _parse_int(value)
            if value is None:
                _encode_err(data, NOT_AN_INTEGER)
                return

        elif name == b"capa":
            pass
        else:
            _encode_err(data, unrecognized_replconf_option(word))
            return
    _encode_simple(data, b"OK")


def _psync(cmd: list[bytes], data: bytearray) -> None:

    print("Replica asks for synchronization")
    replid = cmd[1]
    repl_offset = _parse_int(cmd[2])
    if repl_offset is None:
        _encode_err(data, NOT_AN_INTEGER)
        return

    if replid.decode() == get_g_master_replid():
        _encode_simple(data, replication_sync_reply())
    else:
        _encode_simple(data, replication_fullresync_reply())
