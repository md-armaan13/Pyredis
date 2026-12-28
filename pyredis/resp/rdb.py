"""RDB files, as in Redis's rdb.c: loading one at startup (rdbLoad) and saving the keyspace
to one (rdbSave).

The file is a header ("REDIS" and a 4-digit version), then records that each start with one
byte: an opcode (FA metadata, FE database, FB size hints, FC/FD expiry, FF end) or the type
of a key-value pair, and an 8-byte CRC64 checksum at the end. Only string values are supported.
"""

import contextlib
import errno
import math
import os
import re
import struct
import time
import sys
from dataclasses import dataclass

from pyredis.resp.config import g_config
from pyredis.resp.db import db_items, db_set
from pyredis.resp.protocol import _parse_int

RDB_VERSION = (
    12  # the version saved, and the newest one loaded (Redis 7.4 to 8.x write 12)
)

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
            if (
                version >= 5
            ):  # since Redis 2.6, a CRC64 of every byte up to here follows
                raw, _ = _take(data, pos, 8)
                stored = struct.unpack("<Q", raw)[0]
                # 0 means the file was saved with rdbchecksum no: Redis skips the check
                if stored != 0:
                    computed = crc64(data[:pos])
                    if stored != computed:
                        raise RDBError(
                            f"wrong RDB checksum expected: ({computed:x}) got ({stored:x})"
                        )
            return entries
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
            raise RDBError(
                f"unsupported value type or opcode 0x{kind:02x} (only strings are supported)"
            )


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


# Reflected means bits are taken lowest first, so the table is built from the bit-reversed form
_CRC64_POLY_REVERSED = 0x95AC9329AC4BC9B5


def _crc64_table() -> list[int]:
    table = []
    for i in range(256):
        crc = i
        for _ in range(8):
            crc = (crc >> 1) ^ _CRC64_POLY_REVERSED if crc & 1 else crc >> 1
        table.append(crc)
    return table


_CRC64_TABLE = _crc64_table()


def crc64(data: bytes, crc: int = 0) -> int:
    """The checksum Redis stores after FF. crc64(b"123456789") == 0xE9C6D914C4B8D9CA."""
    table = _CRC64_TABLE
    for b in data:
        crc = table[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return crc


def _write_length(out: bytearray, n: int) -> None:
    """Size encoding in its smallest form (rdbSaveLen): the reverse of _read_length."""
    if n < 1 << 6:
        out.append(n)
    elif n < 1 << 14:
        out += bytes([0x40 | (n >> 8), n & 0xFF])
    elif n <= 0xFFFFFFFF:
        out.append(0x80)
        out += struct.pack(">I", n)
    else:
        out.append(0x81)
        out += struct.pack(">Q", n)


def _write_string(out: bytearray, s: bytes) -> None:
    """String encoding, chosen the way Redis's rdbSaveRawString chooses it: a canonical
    integer that fits in 32 bits is stored as one (C0, C1 or C2), anything else as a length
    and the bytes. Strings aren't LZF-compressed: Redis does the same with rdbcompression no."""
    if len(s) <= 11:  # the longest 32-bit integer, "-2147483648", has 11 characters
        n = _parse_int(s)  # Redis's string2ll rules: "007", "+1" and "-0" stay text
        if n is not None:
            if -(1 << 7) <= n < 1 << 7:
                out.append(0xC0 | RDB_ENC_INT8)
                out += struct.pack("<b", n)
                return
            if -(1 << 15) <= n < 1 << 15:
                out.append(0xC0 | RDB_ENC_INT16)
                out += struct.pack("<h", n)
                return
            if -(1 << 31) <= n < 1 << 31:
                out.append(0xC0 | RDB_ENC_INT32)
                out += struct.pack("<i", n)
                return
    _write_length(out, len(s))
    out += s


def rdb_dump() -> bytes:
    """The keyspace as an RDB file (rdbSaveRio): header, metadata, database 0, FF, checksum.

    A TTL is stored as the Unix time in ms when the key expires (FC), as Redis stores it, so
    it means the same thing to whoever loads the file later. Keys that have already expired
    are left out. An empty keyspace has no database section, as in Redis.
    """
    items = db_items()  # (key, value, ms left or None), read with one clock reading
    unix_now = _unix_time_ms()

    out = bytearray(b"REDIS%04d" % RDB_VERSION)
    for name, value in (
        (b"redis-bits", b"%d" % (struct.calcsize("P") * 8)),
        (b"ctime", b"%d" % (unix_now // 1000)),
        (b"aof-base", b"0"),
    ):
        out.append(RDB_OPCODE_AUX)
        _write_string(out, name)
        _write_string(out, value)

    if items:
        out.append(RDB_OPCODE_SELECTDB)
        _write_length(out, 0)
        out.append(RDB_OPCODE_RESIZEDB)
        _write_length(out, len(items))
        _write_length(out, sum(1 for _, _, ttl in items if ttl is not None))
        for key, value, ttl in items:
            if ttl is not None:
                out.append(RDB_OPCODE_EXPIRETIME_MS)
                out += struct.pack("<q", unix_now + ttl)
            out.append(RDB_TYPE_STRING)
            _write_string(out, key)
            _write_string(out, value)

    out.append(RDB_OPCODE_EOF)
    out += struct.pack("<Q", crc64(out))  # over every byte before it, FF included
    return bytes(out)


g_lastsave = int(
    time.time()
)  # Unix time of the last successful save; startup counts as one
g_child_pid = None
g_child_tmp = None
g_dirty = 0
g_dirty_before_bgsave = 0
g_lastbgsave_ok = True  # did the last background save succeed (Redis's lastbgsave_status)
g_lastbgsave_try = 0  # Unix time (s) of the last background save attempt

def rdb_lastsave() -> int:
    return g_lastsave


def rdb_add_changes(n: int = 1) -> None:
    global g_dirty
    g_dirty += n


def rdb_changes() -> int:
    return g_dirty


def _fsync_dir(directory: bytes) -> None:
    # Make the rename itself survive a crash (Redis's fsyncFileDir). Some filesystems
    # can't fsync a directory; Redis ignores those two errors
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    except OSError as e:
        if e.errno not in (errno.EBADF, errno.EINVAL):
            raise
    finally:
        os.close(fd)


def rdb_save(path: bytes) -> None:
    """Save the keyspace to path the way Redis's rdbSave does: into temp-<pid>.rdb in the
    same directory, flushed to the disk, then renamed over path. A rename is atomic, so a
    crash at any moment leaves the old file or the new one, never half of one.

    Raises RDBError, leaving no temporary file behind, if the file can't be written.
    """
    global g_lastsave, g_dirty, g_lastbgsave_ok
    directory = os.path.dirname(path) or b"."
    tmp = os.path.join(directory, b"temp-%d.rdb" % os.getpid())
    data = rdb_dump()
    try:
        with open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        _fsync_dir(directory)
    except OSError as e:
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise RDBError(f"can't save to {os.fsdecode(path)}: {e.strerror}") from e
    g_lastsave = int(time.time())
    g_dirty = 0
    g_lastbgsave_ok = True


def rdb_save_background(path: bytes) -> int:
    """Save the keyspace in the background the way Redis's rdbSaveBackground does: fork a
    child process, let it save to temp-<pid>.rdb, and return its PID. The child process
    will call rdb_save().

    Raises RDBError if the fork fails.
    """
    global g_child_pid, g_child_tmp, g_dirty_before_bgsave, g_lastbgsave_ok, g_lastbgsave_try
    if g_child_pid is not None:
        raise RDBError("Background save already in progress")
    sys.stdout.flush()
    g_lastbgsave_try = int(_unix_now())

    try:
        pid = os.fork()
    except OSError as e:
        g_lastbgsave_ok = False
        raise RDBError(f"can't save in background: fork: {e.strerror}") from e
    if pid == 0:
        code = 1
        try:
            rdb_save(path)
            code = 0
        except BaseException as e:
            print(f"Background save failed: {e}", flush=True)
        finally:
            os._exit(code)
    if pid > 0:
        g_child_pid = pid
        directory = os.path.dirname(path) or b"."
        g_child_tmp = os.path.join(directory, b"temp-%d.rdb" % g_child_pid)
        g_dirty_before_bgsave = g_dirty

        print(f"Background saving started by pid {pid}", flush=True)

    return pid


def rdb_check_child() -> bool:
    """The parent's side of BGSAVE, run on every pass of the event loop (Redis's
    checkChildrenDone and backgroundSaveDoneHandler): ask, without waiting, whether the
    child has ended; if it has, record how, and forget it.

    Returns True if a background save ended during this call. Problems are logged, never
    raised: this runs inside the event loop, where an exception would stop the server.
    """
    global g_child_pid, g_child_tmp, g_lastsave, g_dirty, g_lastbgsave_ok
    if g_child_pid is None:
        return False
    try:
        pid, status = os.waitpid(g_child_pid, os.WNOHANG)
    except OSError as e:
        print(f"Background saving error: waitpid: {e.strerror}", flush=True)
        g_lastbgsave_ok = False
        g_child_pid = g_child_tmp = None
        return True

    if pid == 0:
        return False  # still saving

    code = os.waitstatus_to_exitcode(status)
    if code == 0:
        print("Background saving terminated with success", flush=True)
        g_lastsave = int(time.time())
        g_dirty -= g_dirty_before_bgsave
        g_lastbgsave_ok = True
    else:
        g_lastbgsave_ok = False
        if code > 0:
            print("Background saving error", flush=True)
        else:
            print(f"Background saving terminated by signal {-code}", flush=True)

        try:
            os.unlink(g_child_tmp)
        except FileNotFoundError:
            pass
        except OSError as e:
            print(f"Can't remove {os.fsdecode(g_child_tmp)}: {e.strerror}", flush=True)

    g_child_pid = g_child_tmp = None
    return True


def rdb_child_running() -> bool:
    return g_child_pid is not None


def rdb_path() -> bytes:
    path = os.path.join(g_config[b"dir"], g_config[b"dbfilename"])
    return path


# Save points: (seconds, changes) pairs. The timer starts a BGSAVE once, for any pair, at
# least `changes` writes have happened and `seconds` have passed since the last save

_SAVE_NUMBER = re.compile(r"[+-]?[0-9]+")  # [0-9] is ASCII only (\d would take any digit)


def parse_save_params(text: str) -> list[tuple[int, int]]:
    """Read the save setting the way Redis's setConfigSaveOption does: "seconds changes"
    pairs, seconds at least 1 and changes at least 0; "" means no save points.

    Each word is an integer as C's strtoll reads it, using up the whole word: a sign and
    leading zeros are fine ("+60 01" is 60 1), "1.5", "6_0" or non-ASCII digits are not.
    Raises ValueError("Invalid save parameters").
    """
    words = text.split()  # like Redis: any run of whitespace separates words
    if len(words) % 2 or not all(_SAVE_NUMBER.fullmatch(w) for w in words):
        raise ValueError("Invalid save parameters")
    numbers = [int(w) for w in words]
    pairs = list(zip(numbers[0::2], numbers[1::2]))
    if any(seconds < 1 or changes < 0 for seconds, changes in pairs):
        raise ValueError("Invalid save parameters")
    return pairs


g_save_params: list[tuple[int, int]] = parse_save_params(os.fsdecode(g_config[b"save"]))


def rdb_save_params() -> list[tuple[int, int]]:
    return g_save_params


def rdb_set_save_params(text: str) -> None:
    """Set the save points ("" turns them off). CONFIG GET save shows them tidied, as Redis
    does ("+60 01" becomes "60 1"). An invalid text raises ValueError and changes nothing."""
    global g_save_params
    pairs = parse_save_params(text)
    g_save_params = pairs
    g_config[b"save"] = " ".join(f"{seconds} {changes}" for seconds, changes in pairs).encode()


# The timer: starting a background save when a save point is reached (part of Redis's serverCron)

BGSAVE_RETRY_DELAY_S = 5  # after a failed background save, wait this long (CONFIG_BGSAVE_RETRY_DELAY)


def _unix_now() -> float:
    return time.time()


def _save_point_due(seconds: int) -> int:
    # The first whole second at which Redis's test passes: "now - lastsave > seconds" and,
    # after a failed background save, "now - lastbgsave_try > BGSAVE_RETRY_DELAY_S" too
    due = g_lastsave + seconds + 1
    if not g_lastbgsave_ok:
        due = max(due, g_lastbgsave_try + BGSAVE_RETRY_DELAY_S + 1)
    return due


def rdb_cron() -> bool:
    """Start a background save if a save point is reached; run on every pass of the event
    loop. A point (seconds, changes) is reached when at least `changes` writes have happened
    and more than `seconds` whole seconds have passed since the last save. The first point
    reached wins. Returns True if it tried to start one. Problems are logged, never raised."""
    if g_child_pid is not None:
        return False  # one save at a time
    now = int(_unix_now())
    for seconds, changes in g_save_params:
        if g_dirty >= changes and now >= _save_point_due(seconds):
            print(f"{changes} changes in {seconds} seconds. Saving...", flush=True)
            try:
                rdb_save_background(rdb_path())
            except RDBError as e:
                print(e, flush=True)
            return True
    return False


def rdb_next_cron_ms() -> int | None:
    """How many ms until rdb_cron could start a save, so the loop wakes in time.

    None while a child runs (the loop checks on it every 100 ms anyway), or when no save
    point can be reached without more writes: a write is handled by the loop, which then
    asks again, so waiting for one needs no wake-up. Redis wakes 10 times a second whatever
    happens; this lets an idle Pyredis sleep instead.
    """
    if g_child_pid is not None:
        return None
    due = min((_save_point_due(s) for s, c in g_save_params if g_dirty >= c), default=None)
    if due is None:
        return None
    return max(0, math.ceil((due - _unix_now()) * 1000))
