"""Error replies, worded as Redis words them. Each is a str; the encoder adds the "-" and CRLF.

Redis keeps the fixed messages as shared objects (shared.syntaxerr in server.c) and builds
the others with helpers such as addReplyErrorArity and addReplyErrorExpireTime.

A command refuses a request by raising CommandError with one of these messages, from the
handler or from any helper it calls (int_arg); process_command catches it and sends it as
the request's only reply.
"""

from pyredis.resp.protocol import _parse_int


class CommandError(Exception):
    """A refused request. Its message becomes the client's one error reply, replacing anything
    the command had written. Raise it before changing any data: the client is told nothing
    happened, so nothing must have."""

    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


SYNTAX_ERROR = "ERR syntax error"
NOT_AN_INTEGER = "ERR value is not an integer or out of range"
BGSAVE_IN_PROGRESS = "ERR Background save already in progress"


def wrong_arity(name: str) -> str:
    # name is the command's name from the table, lowercase: "get", or "config|get" for a subcommand
    return f"ERR wrong number of arguments for '{name}' command"


def invalid_expire_time(name: str) -> str:
    return f"ERR invalid expire time in '{name}' command"


def unknown_subcommand(container: str, sub: bytes) -> str:
    # The word as sent, cut to 128 bytes like Redis's "%.128s"; the container's name uppercase
    word = sub[:128].decode(errors="replace")
    return f"ERR unknown subcommand '{word}'. Try {container.upper()} HELP."


def unknown_command(cmd: list[bytes]) -> str:
    # Quotes the name and arguments as the client sent them, which may not be valid UTF-8
    args = cmd[1:]
    error_string = f"ERR unknown command '{cmd[0].decode(errors='replace')}'"
    if args:
        error_string += ", with args beginning with: "
        error_string += "".join(
            f"'{arg.decode(errors='replace')}' " for arg in args[:3]
        )
    return error_string


def unrecognized_replconf_option(option: bytes) -> str:
    return f"ERR Unrecognized REPLCONF option: {option.decode(errors='replace')}"


def int_arg(word: bytes) -> int:
    """The argument as a strict int64 (protocol's _parse_int), or CommandError(NOT_AN_INTEGER).

    Redis's getLongLongFromObjectOrReply: the caller gets a number or never returns.
    """
    n = _parse_int(word)
    if n is None:
        raise CommandError(NOT_AN_INTEGER)
    return n
