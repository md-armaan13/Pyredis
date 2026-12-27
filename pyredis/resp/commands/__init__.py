"""RESP commands, split the way Redis splits them.

handlers.py  runs each command and writes its reply      (Redis: t_string.c, config.c, ...)
table.py     COMMANDS: name -> Command, data only        (Redis: commands.def)
dispatch.py  process_command: lookup, existence, arity   (Redis: processCommand in server.c)
errors.py    words the error replies the way Redis does

Imports run one way: dispatch -> table -> handlers -> errors.
"""

from pyredis.resp.commands.dispatch import process_command

__all__ = ["process_command"]
