from typing import List

from pyredis.db import db_del, db_get, db_set
from pyredis.protocol import RES_ERR, RES_NX, RES_OK, parse_req


def _get(cmd: List[bytes]) -> tuple[int, bytes]:
    value = db_get(cmd[1])
    if value is None:
        return RES_NX, b""

    return RES_OK, value


def _set(cmd: List[bytes]) -> tuple[int, bytes]:
    key, value = cmd[1], cmd[2]
    db_set(key, value)
    return RES_OK, b""


def _del(cmd: List[bytes]) -> tuple[int, bytes]:
    db_del(cmd[1])
    return RES_OK, b""


def process_command(req_payload: bytes) -> tuple[int, bytes]:

    cmd = parse_req(req_payload)

    if cmd is None or len(cmd) == 0:
        return RES_ERR, b"bad req"

    cmd_name = cmd[0].lower()

    if len(cmd) == 2 and cmd_name == b"get":
        return _get(cmd)
    elif len(cmd) == 3 and cmd_name == b"set":
        return _set(cmd)
    elif len(cmd) == 2 and cmd_name == b"del":
        return _del(cmd)
    else:
        return RES_ERR, b"Unknown cmd"
