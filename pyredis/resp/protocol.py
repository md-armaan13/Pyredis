from typing import Optional

PROTO_INLINE_MAX_SIZE = 64 * 1024  # longest header line we'll wait for (Redis: same)
PROTO_MAX_BULK_LEN = (
    512 * 1024 * 1024
)  # largest single argument (Redis: proto-max-bulk-len)
MAX_ARGS = 1024 * 1024  # your choice; Redis allows up to INT_MAX


def _encode_simple(data: bytearray, b: bytes) -> None:
    """Append a RESP simple string: +<b>\r\n."""
    data.extend(b"+" + b + b"\r\n")


def _encode_bulk(data: bytearray, b: bytes) -> None:
    """Append a RESP bulk string: $<len>\r\n<b>\r\n."""
    data.extend(b"$" + str(len(b)).encode() + b"\r\n" + b + b"\r\n")


def _encode_err(data: bytearray, msg: str) -> None:
    """Append a RESP error: -<msg>\r\n, with any \r or \n in msg turned into spaces."""
    data.extend(b"-" + msg.replace("\r", " ").replace("\n", " ").encode() + b"\r\n")


def _encode_null(data: bytearray) -> None:
    """Append a RESP null bulk string: $-1\r\n (a missing value, not an empty one)."""
    data.extend(b"$-1\r\n")


def _read_header(rbuf: bytearray, pos: int, prefix: bytes) -> Optional[tuple[int, int]]:
    """Read a '<prefix><integer>\r\n' line starting at rbuf[pos].

    Returns (integer, position just after the \r\n), or None if the line isn't complete yet.
    Raises ProtocolError if the byte at pos isn't prefix or the integer is malformed.
    """
    if len(rbuf) < pos + 1:
        return None
    if rbuf[pos : pos + 1] != prefix:
        raise ProtocolError(
            f"expected prefix {prefix.decode()}, got {rbuf[pos : pos + 1].decode()}"
        )
    end = rbuf.find(b"\r\n", pos)
    if end == -1:
        if len(rbuf) - pos > PROTO_INLINE_MAX_SIZE:
            raise ProtocolError("inline header too long")
        return None
    try:
        length = rbuf[pos + 1 : end]
        sign = length[0:1]
        if sign == b"-":
            length = length[1:]
        if not length.isdigit():
            raise ValueError

        length = int(rbuf[pos + 1 : end])
    except ValueError:
        raise ProtocolError("invalid integer in header")
    return length, end + 2


def _read_bulk(rbuf: bytearray, pos: int) -> Optional[tuple[bytes, int]]:
    """Read one '$<len>\r\n<data>\r\n' starting at rbuf[pos].

    Returns (data, position after its closing \r\n), or None if it hasn't fully arrived.
    """
    header = _read_header(rbuf, pos, b"$")
    if header is None:
        return None
    length, end = header
    if length < 0:
        raise ProtocolError("invalid bulk length")
    if length > PROTO_MAX_BULK_LEN:
        raise ProtocolError("bulk payload too long")

    data_end = end + length
    if len(rbuf) < data_end + 2:
        return None
    if rbuf[data_end : data_end + 2] != b"\r\n":
        raise ProtocolError("malformed bulk payload")

    return bytes(rbuf[end:data_end]), data_end + 2


class ProtocolError(Exception):
    """The byte stream can't be split into requests; the connection must be closed."""


def try_parse(rbuf: bytearray) -> Optional[tuple[Optional[list[bytes]], int]]:
    """Frame the first request in rbuf, without removing it.

    Returns None while rbuf holds less than one whole request. Otherwise returns
    (cmd, consumed): consumed is the request's size including its header, and cmd
    is its arguments, or None if the payload is malformed.
    Raises ProtocolError if the length header is over MAX_MSG_SIZE.
    """

    header = _read_header(rbuf, 0, b"*")
    if header is None:
        return None
    length, end = header
    if length < 0:
        return [], end
    if length > MAX_ARGS:
        raise ProtocolError("array too long")
    args = []
    for _ in range(length):
        data = _read_bulk(rbuf, end)
        if data is None:
            return None
        arg, end = data
        args.append(arg)
    return args, end
