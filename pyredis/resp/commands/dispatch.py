"""Routing a request to its handler, in the order of Redis's processCommand: look the command
up (lookupCommand), reject unknown names (commandCheckExistence), then check the number of
words (commandCheckArity)."""

from pyredis.resp.commands.errors import (
    unknown_command,
    unknown_subcommand,
    wrong_arity,
)
from pyredis.resp.commands.table import COMMANDS
from pyredis.resp.protocol import _encode_err


def process_command(cmd: list[bytes] | None, data: bytearray) -> None:
    # cmd is None when the protocol framed a request but couldn't parse its payload
    if cmd is None or len(cmd) == 0:
        return
    command = COMMANDS.get(cmd[0].lower())
    if command is None:
        _encode_err(data, unknown_command(cmd))
        return

    if command.subcommands is not None and len(cmd) >= 2:
        sub = command.subcommands.get(cmd[1].lower())
        if sub is None:
            _encode_err(data, unknown_subcommand(command.name, cmd[1]))
            return
        command = sub

    argc = len(cmd)
    arity = command.arity
    if (arity > 0 and argc != arity) or (arity < 0 and argc < -arity):
        _encode_err(data, wrong_arity(command.name))
        return
    command.handler(cmd, data)
