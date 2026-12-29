"""Routing a request to its handler, in the order of Redis's processCommand: look the command
up (lookupCommand), reject unknown names (commandCheckExistence), then check the number of
words (commandCheckArity)."""

from pyredis.resp.client import Client
from pyredis.resp.commands.errors import (
    unknown_command,
    unknown_subcommand,
    wrong_arity,
)
from pyredis.resp.commands.table import COMMANDS


def process_command(c: Client) -> None:
    # Runs the request in c.argv, writing the reply through c.add_reply_*. An empty argv (a
    # *0 request, or one the protocol framed but couldn't parse) gets no reply, as in Redis
    argv = c.argv
    if not argv:
        return
    command = COMMANDS.get(argv[0].lower())
    if command is None:
        c.add_reply_error(unknown_command(argv))
        return

    if command.subcommands is not None and len(argv) >= 2:
        sub = command.subcommands.get(argv[1].lower())
        if sub is None:
            c.add_reply_error(unknown_subcommand(command.name, argv[1]))
            return
        command = sub

    argc = len(argv)
    arity = command.arity
    if (arity > 0 and argc != arity) or (arity < 0 and argc < -arity):
        c.add_reply_error(wrong_arity(command.name))
        return
    command.handler(c)
