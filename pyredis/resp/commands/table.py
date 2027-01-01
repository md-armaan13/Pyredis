"""The command table: data only, like Redis's commands.def (generated from src/commands/*.json).

A container command such as CONFIG has no handler of its own: it holds its subcommands,
and process_command looks one level down, as Redis's lookupCommand does.
"""

from collections.abc import Callable
from typing import NamedTuple

from pyredis.resp.client import Client
from pyredis.resp.commands.handlers import (
    _bgsave,
    _config_get,
    _echo,
    _get,
    _info,
    _keys,
    _lastsave,
    _ping,
    _save,
    _set,
    _replconf,
    _psync,
    _wait,
)

# Takes the client that sent the request, like Redis's xxxCommand(client *c)
Handler = Callable[[Client], None]


class Command(NamedTuple):
    name: str
    handler: Handler | None
    arity: int  # n: exactly n words; -n: at least n. Counts the command's own name(s)
    subcommands: dict[bytes, "Command"] | None = None


COMMANDS: dict[bytes, Command] = {
    b"ping": Command("ping", _ping, -1),
    b"echo": Command("echo", _echo, 2),
    b"get": Command("get", _get, 2),
    b"set": Command("set", _set, -3),
    b"keys": Command("keys", _keys, 2),
    b"save": Command("save", _save, 1),
    b"lastsave": Command("lastsave", _lastsave, 1),
    b"bgsave": Command("bgsave", _bgsave, -1),
    b"info": Command("info", _info, -1),
    b"replconf": Command("replconf", _replconf, -1),
    b"wait": Command("wait", _wait, 3),
    b"psync": Command("psync", _psync, -3),
    b"config": Command(
        "config",
        None,
        -2,
        subcommands={
            b"get": Command("config|get", _config_get, -3),
        },
    ),
}
