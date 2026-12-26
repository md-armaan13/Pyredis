from typing import Optional

from pyredis.resp.db import db_get, db_set
from pyredis.resp.protocol import (
    _encode_err,
    _encode_null,
    _encode_simple,
    _encode_bulk,
)


def _ping(cmd: list[bytes], data: bytearray) -> None:
    if len(cmd) == 1:
        _encode_simple(data, b"PONG")
    elif len(cmd) == 2:
        _encode_bulk(data, cmd[1])
    else:
        _encode_err(data, "ERR wrong number of arguments for 'ping' command")


def _echo(cmd: list[bytes], data: bytearray) -> None:
    if len(cmd) == 2:
        _encode_bulk(data, cmd[1])
    else:
        _encode_err(data, "ERR wrong number of arguments for 'echo' command")


def _get(cmd: list[bytes], data: bytearray) -> None:
    key = cmd[1]
    value = db_get(key)
    if value is None:
        _encode_null(data)
    else:
        _encode_bulk(data, value)


def _set(cmd: list[bytes], data: bytearray) -> None:
    if len(cmd) > 3:
        _encode_err(data, "ERR syntax error")
        return
    key = cmd[1]
    value = cmd[2]
    db_set(key, value)
    _encode_simple(data, b"OK")


COMMANDS = {
    b"ping": (_ping, -1),
    b"echo": (_echo, 2),
    b"get": (_get, 2),
    b"set": (_set, -3),
}


def get_error_string(cmd: list[bytes]) -> str:
    # Quotes the name and arguments as the client sent them, which may not be valid UTF-8
    args = cmd[1:]
    error_string = f"ERR unknown command '{cmd[0].decode(errors='replace')}'"
    if args:
        error_string += ", with args beginning with: "
        error_string += "".join(
            f"'{arg.decode(errors='replace')}' " for arg in args[:3]
        )
    return error_string


def process_command(cmd: Optional[list[bytes]], data: bytearray) -> None:
    # cmd is None when the protocol framed a request but couldn't parse its payload
    if cmd is None or len(cmd) == 0:
        return
    cmd_name = cmd[0].lower()
    if cmd_name in COMMANDS:
        fun, arity = COMMANDS[cmd_name]
        argc = len(cmd)
        if (arity > 0 and argc != arity) or (arity < 0 and argc < -arity):
            _encode_err(
                data, f"ERR wrong number of arguments for '{cmd_name.decode()}' command"
            )
            return
        fun(cmd, data)
    else:
        _encode_err(data, get_error_string(cmd))
