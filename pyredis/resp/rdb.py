"""Loading an RDB file at startup, like Redis's rdbLoad (rdb.c).

The file is a header ("REDIS" and a 4-digit version), then records that each start with one
byte: an opcode (FA metadata, FE database, FB size hints, FC/FD expiry, FF end) or the type
of a key-value pair. Only string values are supported.
"""

import os
import struct
import time
from dataclasses import dataclass

from pyredis.resp.db import db_set

RDB_VERSION = 12  # the newest format this loader reads (Redis 7.4 to 8.x write 12)

# Opcodes, as in Redis's rdb.h
RDB_OPCODE_IDLE = 0xF8  # LRU idle time of the next key
RDB_OPCODE_FREQ = 0xF9  # LFU counter of the next key
RDB_OPCODE_AUX = 0xFA  # metadata: a name and a value
RDB_OPCODE_RESIZEDB = 0xFB  # size hints: number of keys, number with an expiry
RDB_OPCODE_EXPIRETIME_MS = 0xFC  # the next key expires at this Unix time, in ms
RDB_OPCODE_EXPIRETIME = 0xFD  # the same in seconds (older files)
RDB_OPCODE_SELECTDB = 0xFE  # the keys that follow are in this database
RDB_OPCODE_EOF = 0xFF  # the end; an 8-byte CRC64 checksum follows

RDB_TYPE_STRING = 0

# A length whose top two bits are 0b11 introduces a string stored in a special format
RDB_ENC_INT8 = 0
RDB_ENC_INT16 = 1
RDB_ENC_INT32 = 2
RDB_ENC_LZF = 3


class RDBError(Exception):
    pass


@dataclass(frozen=True)
class RdbEntry:
    db: int
    key: bytes
    value: bytes
    expire_ms: int | None  # Unix time in ms, or None for a key that never expires


def _byte(data: bytes, pos: int) -> int:
    if pos >= len(data):
        raise RDBError("unexpected end of file")
    return data[pos]


def _take(data: bytes, pos: int, n: int) -> tuple[bytes, int]:
    if pos + n > len(data):
        raise RDBError("unexpected end of file")
    return data[pos : pos + n], pos + n


def _read_length(data: bytes, pos: int) -> tuple[int, int]:
    """Size encoding (rdbLoadLen): the top two bits of the first byte say how to read it.

    00xxxxxx            the remaining 6 bits
    01xxxxxx xxxxxxxx   the remaining 14 bits, big-endian
    10000000 + 4 bytes  a 32-bit big-endian number (0x81 + 8 bytes: 64-bit)
    11xxxxxx            not a length: a special string format, read by _read_string
    """
    first = _byte(data, pos)
    kind = first >> 6
    if kind == 0b00:
        return first & 0x3F, pos + 1
    if kind == 0b01:
        return ((first & 0x3F) << 8) | _byte(data, pos + 1), pos + 2
    if first == 0x80:
        raw, pos = _take(data, pos + 1, 4)
        return struct.unpack(">I", raw)[0], pos
    if first == 0x81:
        raw, pos = _take(data, pos + 1, 8)
        return struct.unpack(">Q", raw)[0], pos
    raise RDBError(f"invalid length encoding 0x{first:02x}")


def _read_string(data: bytes, pos: int) -> tuple[bytes, int]:
    """String encoding (rdbGenericLoadStringObject): a length, then that many bytes; or, when
    the length's top bits are 0b11, an integer (stored as its decimal text) or LZF data."""
    first = _byte(data, pos)
    if first >> 6 != 0b11:
        n, pos = _read_length(data, pos)
        return _take(data, pos, n)
    enc = first & 0x3F
    pos += 1
    if enc == RDB_ENC_INT8:
        raw, pos = _take(data, pos, 1)
        return b"%d" % struct.unpack("<b", raw)[0], pos
    if enc == RDB_ENC_INT16:
        raw, pos = _take(data, pos, 2)
        return b"%d" % struct.unpack("<h", raw)[0], pos
    if enc == RDB_ENC_INT32:
        raw, pos = _take(data, pos, 4)
        return b"%d" % struct.unpack("<i", raw)[0], pos
    if enc == RDB_ENC_LZF:
        compressed_len, pos = _read_length(data, pos)
        length, pos = _read_length(data, pos)
        compressed, pos = _take(data, pos, compressed_len)
        return _lzf_decompress(compressed, length), pos
    raise RDBError(f"unknown string encoding {enc}")


def _lzf_decompress(src: bytes, out_len: int) -> bytes:
    """Undo LZF compression (Redis's lzf_d.c), which Redis uses for strings over 20 bytes.

    The input is a series of chunks, each starting with a control byte:
    - below 32: copy the next ctrl + 1 bytes as they are;
    - otherwise a back reference: copy (ctrl >> 5) + 2 bytes from earlier in the output
      (a length of 7 means one more length byte follows), starting
      ((ctrl & 0x1F) << 8) + next byte + 1 bytes back. The copy may overlap what it writes.
    """
    out = bytearray()
    i = 0
    while i < len(src):
        ctrl = src[i]
        i += 1
        if ctrl < 32:
            n = ctrl + 1
            if i + n > len(src):
                raise RDBError("invalid LZF compressed string")
            out += src[i : i + n]
            i += n
        else:
            n = ctrl >> 5
            if n == 7:
                if i >= len(src):
                    raise RDBError("invalid LZF compressed string")
                n += src[i]
                i += 1
            if i >= len(src):
                raise RDBError("invalid LZF compressed string")
            start = len(out) - ((ctrl & 0x1F) << 8) - src[i] - 1
            i += 1
            if start < 0:
                raise RDBError("invalid LZF compressed string")
            for k in range(n + 2):
                out.append(out[start + k])
        if len(out) > out_len:
            raise RDBError("invalid LZF compressed string")
    if len(out) != out_len:
        raise RDBError("invalid LZF compressed string")
    return bytes(out)


def rdb_parse(data: bytes) -> list[RdbEntry]:
    """Every key-value pair in an RDB file, in file order (rdbLoadRioWithLoadingCtx)."""
    if data[:5] != b"REDIS":
        raise RDBError("wrong signature: not an RDB file")
    digits = data[5:9]
    if len(digits) != 4 or not digits.isdigit():
        raise RDBError("wrong signature: no version number")
    version = int(digits)
    if not 1 <= version <= RDB_VERSION:
        raise RDBError(f"can't handle RDB format version {version}")

    pos = 9
    db = 0
    expire_ms = None  # set by FC/FD, used by the key that follows
    entries = []
    while True:
        kind = _byte(data, pos)
        pos += 1
        if kind == RDB_OPCODE_EOF:
            return entries  # the checksum after it isn't verified
        if kind == RDB_OPCODE_AUX:
            _, pos = _read_string(data, pos)  # name: redis-ver, ctime, ...
            _, pos = _read_string(data, pos)  # value
        elif kind == RDB_OPCODE_SELECTDB:
            db, pos = _read_length(data, pos)
        elif kind == RDB_OPCODE_RESIZEDB:
            _, pos = _read_length(data, pos)  # number of keys
            _, pos = _read_length(data, pos)  # number with an expiry
        elif kind == RDB_OPCODE_EXPIRETIME_MS:
            raw, pos = _take(data, pos, 8)
            expire_ms = struct.unpack("<q", raw)[0]
        elif kind == RDB_OPCODE_EXPIRETIME:
            raw, pos = _take(data, pos, 4)
            expire_ms = struct.unpack("<i", raw)[0] * 1000
        elif kind == RDB_OPCODE_IDLE:
            _, pos = _read_length(data, pos)
        elif kind == RDB_OPCODE_FREQ:
            _, pos = _take(data, pos, 1)
        elif kind == RDB_TYPE_STRING:
            key, pos = _read_string(data, pos)
            value, pos = _read_string(data, pos)
            entries.append(RdbEntry(db, key, value, expire_ms))
            expire_ms = None
        else:
            raise RDBError(f"unsupported value type or opcode 0x{kind:02x} (only strings are supported)")


def _unix_time_ms() -> int:
    return time.time_ns() // 1_000_000


def rdb_load(path: bytes) -> int:
    """Load the file's keys into the keyspace; return how many were loaded.

    A missing file is an empty database, as in Redis. Keys outside database 0 are skipped
    (Pyredis has one database), and so are keys that have already expired, as Redis does.
    Raises RDBError for a file that exists but can't be read or isn't a valid RDB file.
    """
    try:
        with open(path, "rb") as f:
            data = f.read()
    except FileNotFoundError:
        return 0
    except OSError as e:
        raise RDBError(f"can't open {os.fsdecode(path)}: {e.strerror}") from e

    now = _unix_time_ms()
    loaded = 0
    for entry in rdb_parse(data):
        if entry.db != 0:
            continue
        if entry.expire_ms is None:
            db_set(entry.key, entry.value)
        elif entry.expire_ms >= now:
            # The file holds a Unix time; the keyspace counts TTLs on the monotonic clock
            db_set(entry.key, entry.value, entry.expire_ms - now)
        else:
            continue
        loaded += 1
    return loaded
