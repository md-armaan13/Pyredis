"""Routing a request to its handler, in the order of Redis's processCommand: look the command
up (lookupCommand), reject unknown names (commandCheckExistence), then check the number of
words (commandCheckArity)."""

from pyredis.resp.client import Client
from pyredis.resp.commands.errors import (
    CommandError,
    unknown_command,
    unknown_subcommand,
    wrong_arity,
)
from pyredis.resp.commands.table import COMMANDS
from pyredis.resp.state import server_state
from pyredis.resp.replication import replication_feed_replicas


def process_command(c: Client) -> None:
    # Runs the request in c.argv; the reply goes through c.add_reply_*. An empty argv (a *0
    # request, or one the protocol framed but couldn't parse) gets no reply, as in Redis.
    # A refusal, here or in the handler, is a CommandError: it replaces anything already
    # written, so a request always gets exactly one reply
    if not c.argv:
        return
    try:
        argv = c.argv
        command = COMMANDS.get(argv[0].lower())
        if command is None:
            raise CommandError(unknown_command(argv))

        if command.subcommands is not None and len(argv) >= 2:
            sub = command.subcommands.get(argv[1].lower())
            if sub is None:
                raise CommandError(unknown_subcommand(command.name, argv[1]))
            command = sub

        argc = len(argv)
        arity = command.arity
        if (arity > 0 and argc != arity) or (arity < 0 and argc < -arity):
            raise CommandError(wrong_arity(command.name))
        dirty_before = server_state.dirty
        command.handler(c)
        if server_state.dirty > dirty_before:
            replication_feed_replicas(argv)
            c.woff = server_state.master_repl_offset
    except CommandError as e:
        c.reply.clear()
        c.add_reply_error(str(e))
