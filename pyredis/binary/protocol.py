import struct
from typing import Optional

MAX_MSG_SIZE = 4096
MAX_ARGS = 1024

SER_NIL = 0
SER_ERR = 1
SER_STR = 2
SER_INT = 3
SER_ARR = 4
SER_DBL = 5

# ERROR CODES
ERR_UNKNOWN = 1
ERR_2BIG = 2
ERR_ARG = 3
ERR_TYPE = 4

def _encode_nill(data: bytearray) -> None:
    """Encodes a SER_NIL response."""
    data.append(SER_NIL)


def _encode_str(data: bytearray, s: bytes) -> None:
    """Encodes a SER_STR response (1-byte tag + 4-byte len + payload bytes)."""
    data.append(SER_STR)
    data.extend(struct.pack("<I", len(s)))
    data.extend(s)


def _encode_int(data: bytearray, i: int) -> None:
    """Encodes a SER_INT response (1-byte tag + 8-byte signed int64)."""
    data.append(SER_INT)

    # q = signed 64 bit -> 8 bytes
    data.extend(struct.pack("<q", i))


def _encode_arr(data: bytearray, n: int) -> None:
    """Encodes a SER_ARR header (1-byte tag + 4-byte element count)."""
    data.append(SER_ARR)
    data.extend(struct.pack("<I", n))


def _encode_err(data: bytearray, code: int, msg: str) -> None:
    """Encodes a SER_ERR response (1-byte tag + 4-byte code + 4-byte len + msg)."""
    msg_bytes = msg.encode("utf-8")
    data.append(SER_ERR)
    data.extend(struct.pack("<I", code))
    data.extend(struct.pack("<I", len(msg_bytes)))
    data.extend(msg_bytes)

def _encode_dbl(data: bytearray, d: float) -> None:
    """Encodes a SER_DBL response (1-byte tag + 8-byte double)."""
    data.append(SER_DBL)
    data.extend(struct.pack("<d", d))

def parse_req(data: bytes) -> Optional[list[bytes]]:

    if len(data) < 4:
        print("Not enough data to parse")
        return None

    # Read no of args
    (n_args,) = struct.unpack("<I", data[:4])

    if n_args > MAX_ARGS:
        print("Error: Max no of args supplied")
        return None

    cmd = []
    pos = 4

    for _ in range(n_args):
        if pos + 4 > len(data):
            print("Error: Incomplete data")
            return None
        sz = struct.unpack("<I", data[pos : pos + 4])[0]
        pos += 4

        if pos + sz > len(data):
            print("Error: Incomplete data")
            return None

        cmd.append(data[pos : pos + sz])
        pos += sz

    if pos != len(data):
        print("Error: parsing the request")
        return None

    return cmd


class ProtocolError(Exception):
    """The byte stream can't be split into requests; the connection must be closed."""


def try_parse(rbuf: bytearray) -> Optional[tuple[Optional[list[bytes]], int]]:
    """Frame the first request in rbuf, without removing it.

    Returns None while rbuf holds less than one whole request. Otherwise returns
    (cmd, consumed): consumed is the request's size including its header, and cmd
    is its arguments, or None if the payload is malformed.
    Raises ProtocolError if the length header is over MAX_MSG_SIZE.
    """
    if len(rbuf) < 4:
        return None  # not enough data to read the length header
    (length,) = struct.unpack("<I", rbuf[:4])
    if length > MAX_MSG_SIZE:
        raise ProtocolError("Message length exceeds maximum allowed size")
    if len(rbuf) < 4 + length:
        return None
    return parse_req(bytes(rbuf[4 : 4 + length])), 4 + length


def frame_reply(wbuf: bytearray, data: bytearray) -> None:
    """Append one serialized reply to wbuf behind its 4-byte length header."""
    if len(data) > MAX_MSG_SIZE:
        print("Error: Response length exceeds maximum allowed size")
        data.clear()
        _encode_err(data, ERR_2BIG, "response too large")
    wbuf.extend(struct.pack("<I", len(data)))
    wbuf.extend(data)
