"""Command handlers. Each gets one argument, the client that sent the request, like Redis's
xxxCommand(client *c): the request is c.argv (c.argv[0] is the command's name, its arity
already checked by dispatch.py), and the reply goes through c.add_reply_*. A handler refuses
a request by raising CommandError (errors.py), never by writing an error reply itself."""

import os

from pyredis.resp.client import REPL_ONLINE, REPL_WAIT_BGSAVE_START, Client
from pyredis.resp.commands.errors import (
    BGSAVE_IN_PROGRESS,
    CommandError,
    NOT_AN_INTEGER,
    SYNTAX_ERROR,
    TIMEOUT_NEGATIVE,
    TIMEOUT_NOT_AN_INTEGER,
    int_arg,
    invalid_expire_time,
    unrecognized_replconf_option,
    wrong_arity,
)
from pyredis.resp.config import config_get
from pyredis.resp.db import db_get, db_keys, db_set
from pyredis.resp.rdb import (
    RDBError,
    rdb_child_running,
    rdb_path,
    rdb_save,
    rdb_save_background,
)
from pyredis.resp.replication import (
    replication_continue_reply,
    replication_count_acks,
    replication_fullresync_reply,
    replication_info,
    replication_try_partial,
)
from pyredis.resp.state import server_state
from pyredis.resp.stringmatch import compile_pattern
from pyredis.resp.protocol import INT64_MAX, _parse_int
from pyredis.utils import now_ms


def _ping(c: Client) -> None:
    if len(c.argv) == 1:
        c.add_reply_simple(b"PONG")
    elif len(c.argv) == 2:
        c.add_reply_bulk(c.argv[1])
    else:
        raise CommandError(wrong_arity("ping"))


def _echo(c: Client) -> None:
    if len(c.argv) == 2:
        c.add_reply_bulk(c.argv[1])
    else:
        raise CommandError(wrong_arity("echo"))


def _get(c: Client) -> None:
    key = c.argv[1]
    value = db_get(key)
    if value is None:
        c.add_reply_null()
    else:
        c.add_reply_bulk(value)


def _set(c: Client) -> None:
    # SET key value [PX milliseconds | EX seconds]
    key = c.argv[1]
    value = c.argv[2]

    unit = None  # b"PX" or b"EX", or None if no expiry option was given
    raw = None  # the word after it, still unparsed
    i = 3
    while i < len(c.argv):
        word = c.argv[i].upper()
        if word in (b"PX", b"EX"):
            if unit is not None and unit != word:
                # PX and EX together. The same one twice is allowed: the last one wins
                raise CommandError(SYNTAX_ERROR)
            if i + 1 == len(c.argv):
                # PX or EX with no number after it
                raise CommandError(SYNTAX_ERROR)
            unit = word
            raw = c.argv[i + 1]
            i += 2
        else:
            raise CommandError(SYNTAX_ERROR)

    ttl_ms = None
    if unit is not None:
        # 2. The number: a strict int64
        n = int_arg(raw)
        # 3. The time: positive, and EX seconds must still fit in int64 once in ms
        if n <= 0 or (unit == b"EX" and n > INT64_MAX // 1000):
            raise CommandError(invalid_expire_time("set"))
        ttl_ms = n * 1000 if unit == b"EX" else n

    db_set(key, value, ttl_ms)
    server_state.dirty += 1
    c.add_reply_simple(b"OK")


def _keys(c: Client) -> None:
    # KEYS pattern. The order is the hash table's, as in Redis: clients can't rely on it
    pattern = c.argv[1]
    if pattern == b"*":
        keys = db_keys()
    else:
        match = compile_pattern(pattern)
        keys = [key for key in db_keys() if match(key)]
    c.add_reply_array_len(len(keys))
    for key in keys:
        c.add_reply_bulk(key)


def _config_get(c: Client) -> None:
    # lowercase name -> (name as sent, value)
    found: dict[bytes, tuple[bytes, bytes]] = {}
    for name in c.argv[2:]:
        key = name.lower()
        value = config_get(key)
        if value is not None and key not in found:
            found[key] = (name, value)

    c.add_reply_array_len(2 * len(found))
    for name, value in found.values():
        c.add_reply_bulk(name)
        c.add_reply_bulk(value)


def _save(c: Client) -> None:
    # SAVE: write the snapshot now, in this thread, so no other client is answered until it's
    # done. Like Redis, a failure is logged and the client only gets "-ERR"
    if rdb_child_running():
        raise CommandError(BGSAVE_IN_PROGRESS)
    try:
        rdb_save(rdb_path())
    except RDBError as e:
        print(f"Failed saving the DB: {e}")
        raise CommandError("ERR") from e
    c.add_reply_simple(b"OK")


def _lastsave(c: Client) -> None:
    c.add_reply_int(server_state.lastsave)


def _bgsave(c: Client) -> None:
    # BGSAVE [SCHEDULE]: fork a child that writes the snapshot; the parent replies at once.
    # In Redis, SCHEDULE only matters while an AOF rewrite runs (the save waits for it).
    # Pyredis has no other kind of child, so SCHEDULE is accepted and changes nothing
    if not (
        len(c.argv) == 1 or (len(c.argv) == 2 and c.argv[1].lower() == b"schedule")
    ):
        # Checked first, as in Redis, even during a save
        raise CommandError(SYNTAX_ERROR)

    if rdb_child_running():
        raise CommandError(BGSAVE_IN_PROGRESS)

    try:
        rdb_save_background(rdb_path())
    except RDBError as e:
        print(e)  # "can't save in background: fork: ..."
        raise CommandError("ERR") from e
    c.add_reply_simple(b"Background saving started")


# INFO's sections, in the order Redis prints them. Each entry holds the function, not its
# text, so a section is built only when asked for and shows the state at that moment
INFO_SECTIONS = [
    (b"replication", replication_info),
]


def _info(c: Client) -> None:
    # INFO [section ...]: one bulk string of "key:value" lines under "# Section" headings.
    # No section named means every one; names are case-insensitive; unknown names are
    # skipped (none known gives an empty string). Sections come in Redis's order, not the
    # order asked, with a blank line between them
    wanted = {name.lower() for name in c.argv[1:]}
    parts = [make() for name, make in INFO_SECTIONS if not wanted or name in wanted]
    c.add_reply_bulk(b"\r\n".join(parts))


def _replconf(c: Client) -> None:
    if len(c.argv) % 2 == 0:
        raise CommandError(SYNTAX_ERROR)

    for i in range(1, len(c.argv), 2):
        word, value = c.argv[i], c.argv[i + 1]
        name = word.lower()
        if name not in (b"capa", b"listening-port", b"ack", b"getack"):
            raise CommandError(unrecognized_replconf_option(word))
        if name == b"listening-port":
            value = int_arg(value)

        elif name == b"capa":
            pass
        elif name == b"ack":
            value = _parse_int(value)
            if value is None:
                return
            if value > c.ack_offset:
                c.ack_offset = value
            return
        elif name == b"getack":
            if not c.is_master:
                raise CommandError("ERR GETACK is only valid for master connections")
            c.add_reply_array_len(3)
            c.add_reply_bulk(b"REPLCONF")
            c.add_reply_bulk(b"ACK")
            c.add_reply_bulk(b"%d" % server_state.master_repl_offset)
            c.force_reply = True
            return
        else:
            raise CommandError(unrecognized_replconf_option(word))
    c.add_reply_simple(b"OK")


def _psync(c: Client) -> None:
    # PSYNC replid offset [...]: words after the offset are ignored, as in Redis. Like
    # syncCommand, try to continue the replica's history first, else a full resync
    print("Replica asks for synchronization")
    if c in server_state.replicas:
        print("client is already the replica")
        return

    replid = c.argv[1]
    repl_offset = _parse_int(c.argv[2])
    if repl_offset is None:
        print("Replica asks for synchronization but with a wrong offset")
        raise CommandError(NOT_AN_INTEGER)

    if replication_try_partial(replid, repl_offset):
        c.add_reply_simple(replication_continue_reply())
        # Later: the backlog's bytes from repl_offset on follow here
    else:
        c.add_reply_simple(replication_fullresync_reply())

        c.repl_state = REPL_WAIT_BGSAVE_START
        server_state.replicas.append(c)


def _wait(c: Client) -> None:

    if server_state.master_host is not None:
        raise CommandError("ERR WAIT is only valid for master server")

    # Redis's order: numreplicas first (any int64, negatives too), then the timeout in ms
    numslaves = int_arg(c.argv[1])
    timeout = _parse_int(c.argv[2])
    if timeout is None:
        raise CommandError(TIMEOUT_NOT_AN_INTEGER)
    if timeout < 0:
        raise CommandError(TIMEOUT_NEGATIVE)

    count = replication_count_acks(c.woff)
    if count >= numslaves:
        c.add_reply_int(count)
        return
    c.blocked = True
    c.wait_numreplicas = numslaves
    c.wait_deadline = now_ms() + timeout if timeout != 0 else None
    server_state.waiting_clients.append(c)
    server_state.get_ack_pending = True
