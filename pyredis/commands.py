from pyredis.db import db_del, db_get, db_keys, db_set
from pyredis.protocol import (
    ERR_ARG,
    ERR_UNKNOWN,
    _encode_arr,
    _encode_err,
    _encode_int,
    _encode_nill,
    _encode_str,
    parse_req,
)


def _get(cmd: list[bytes], data: bytearray) -> None:
    value = db_get(cmd[1])
    if value is None:
        _encode_nill(data)
    else:
        _encode_str(data, value)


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


def process_command(req_payload: bytes, data: bytearray) -> None:
    cmd = parse_req(req_payload)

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
    else:
        _encode_err(data, ERR_UNKNOWN, "unknown command")
