"""Unit tests for pyredis/resp/rdb.py: reading RDB files (CodeCrafters RDB stages 2-6).

data/redis-8.4-*.rdb (next to this file) were written by a real redis-server 8.4 (SET ..., then SAVE):
  one-key   SET foo bar
  strings   one key for every way Redis stores a string (see STRINGS), "later" with
            PXAT 4102444800000, and "elsewhere" = "x" in database 1
"""

import os
import random
import struct
import tempfile
import unittest
from unittest import mock

from pyredis.resp import db
from pyredis.resp.rdb import (
    RDBError,
    RdbEntry,
    _lzf_decompress,
    _read_length,
    _read_string,
    rdb_load,
    rdb_parse,
)
from tests.helpers import ROOT

DATA = os.path.join(os.path.dirname(__file__), "data")

STRINGS = {
    b"foo": b"bar",
    b"int8": b"123",  # C0 7B
    b"neg": b"-1",  # C0 FF
    b"int16": b"12345",  # C1 39 30
    b"int32": b"1234567",  # C2 87 D6 12 00
    b"min32": b"-2147483648",  # C2 00 00 00 80
    b"big": b"2147483648",  # too big for 32 bits: stored as its 10 digits
    b"zeros": b"007",  # not a canonical integer: stored as text
    b"empty": b"",
    b"\x00\r\n\xff": b"\xff\x00",
    b"lzf": b"hello world " * 20,  # C3: LZF-compressed, 240 bytes in 20
    b"k" * 100: b"long key",  # the key itself is compressed
    b"raw700": random.Random(1).randbytes(700),  # 14-bit length 42 BC
    b"raw17000": random.Random(2).randbytes(17000),  # 32-bit length 80 00 00 42 68
}


def read_fixture(name: str) -> bytes:
    with open(os.path.join(DATA, name), "rb") as f:
        return f.read()


def string(s: bytes) -> bytes:
    # A short string, string encoded: a 6-bit length, then the bytes
    assert len(s) < 64
    return bytes([len(s)]) + s


def rdb(*records: bytes, version: bytes = b"0011") -> bytes:
    # A file in the CodeCrafters tester's shape: header, metadata, records, end, checksum
    return (
        b"REDIS" + version
        + b"\xfa" + string(b"redis-ver") + string(b"7.2.0")
        + b"\xfa" + string(b"redis-bits") + b"\xc0\x40"
        + b"".join(records)
        + b"\xff" + bytes(8)
    )


def db0(*pairs: bytes) -> bytes:
    return b"\xfe\x00\xfb" + bytes([len(pairs), 0]) + b"".join(pairs)


def pair(key: bytes, value: bytes) -> bytes:
    return b"\x00" + string(key) + string(value)


class TestReadLength(unittest.TestCase):
    """Size encoding: the top two bits of the first byte say how to read the rest."""

    def test_6_bit(self):
        self.assertEqual(_read_length(b"\x0a", 0), (10, 1))
        self.assertEqual(_read_length(b"\x3f", 0), (63, 1))

    def test_14_bit_big_endian(self):
        self.assertEqual(_read_length(b"\x42\xbc", 0), (700, 2))
        self.assertEqual(_read_length(b"\x7f\xff", 0), (16383, 2))

    def test_32_bit_big_endian(self):
        self.assertEqual(_read_length(b"\x80\x00\x00\x42\x68", 0), (17000, 5))

    def test_64_bit_big_endian(self):
        self.assertEqual(_read_length(b"\x81" + struct.pack(">Q", 2**40), 0), (2**40, 9))

    def test_reads_at_the_given_position(self):
        self.assertEqual(_read_length(b"\xff\xff\x42\xbc", 2), (700, 4))

    def test_special_string_format_is_not_a_length(self):
        # 0b11 only makes sense where a string is expected
        for first in (0xC0, 0xC3, 0xFF):
            with self.subTest(first=hex(first)):
                with self.assertRaises(RDBError):
                    _read_length(bytes([first, 0, 0, 0, 0]), 0)

    def test_other_0b10_forms_are_invalid(self):
        with self.assertRaises(RDBError):
            _read_length(b"\x82\x00\x00\x00\x00", 0)

    def test_truncated(self):
        for data in (b"", b"\x42", b"\x80\x00\x00\x42", b"\x81\x00"):
            with self.subTest(data=data):
                with self.assertRaises(RDBError):
                    _read_length(data, 0)


class TestReadString(unittest.TestCase):
    def test_length_then_bytes(self):
        self.assertEqual(_read_string(b"\x0dHello, World!", 0), (b"Hello, World!", 14))

    def test_empty(self):
        self.assertEqual(_read_string(b"\x00", 0), (b"", 1))

    def test_integers_come_back_as_their_decimal_text(self):
        self.assertEqual(_read_string(b"\xc0\x7b", 0), (b"123", 2))
        self.assertEqual(_read_string(b"\xc1\x39\x30", 0), (b"12345", 3))
        self.assertEqual(_read_string(b"\xc2\x87\xd6\x12\x00", 0), (b"1234567", 5))

    def test_integers_are_signed(self):
        self.assertEqual(_read_string(b"\xc0\xff", 0)[0], b"-1")
        self.assertEqual(_read_string(b"\xc1\x00\x80", 0)[0], b"-32768")
        self.assertEqual(_read_string(b"\xc2\x00\x00\x00\x80", 0)[0], b"-2147483648")

    def test_lzf(self):
        # C3, compressed length 4, original length 3, then one literal run "abc"
        self.assertEqual(_read_string(b"\xc3\x04\x03\x02abc", 0), (b"abc", 7))

    def test_unknown_special_format(self):
        with self.assertRaises(RDBError):
            _read_string(b"\xc4\x00", 0)

    def test_truncated(self):
        for data in (b"\x05abc", b"\xc0", b"\xc1\x39", b"\xc2\x87\xd6", b"\xc3\x04\x03\x02a"):
            with self.subTest(data=data):
                with self.assertRaises(RDBError):
                    _read_string(data, 0)


class TestLzfDecompress(unittest.TestCase):
    def test_literal_runs(self):
        self.assertEqual(_lzf_decompress(b"\x02abc\x00d", 4), b"abcd")

    def test_back_reference_may_overlap_what_it_writes(self):
        # "a", then copy 3 + 2 = 5 bytes starting 1 back: each copied byte is the one just written
        self.assertEqual(_lzf_decompress(b"\x00a\x60\x00", 6), b"aaaaaa")

    def test_long_back_reference_has_an_extra_length_byte(self):
        # ctrl >> 5 == 7: the next byte adds to the length: 7 + 11 + 2 = 20 bytes
        self.assertEqual(_lzf_decompress(b"\x00a\xe0\x0b\x00", 21), b"a" * 21)

    def test_back_reference_further_back(self):
        # "abc", then copy 1 + 2 = 3 bytes starting 2 + 1 = 3 back. A control byte below 32
        # is always a literal run, so the shortest back reference copies 3 bytes
        self.assertEqual(_lzf_decompress(b"\x02abc\x20\x02", 6), b"abcabc")

    def test_invalid_input(self):
        for src, n in [
            (b"\x00a\x20\x05", 4),  # refers back before the start of the output
            (b"\x02ab", 3),  # literal run cut short
            (b"\x00a\x60", 6),  # back reference without its offset byte
            (b"\x00a\xe0", 21),  # long back reference without its length byte
            (b"\x02abc", 4),  # shorter than promised
            (b"\x02abc", 2),  # longer than promised
        ]:
            with self.subTest(src=src, n=n):
                with self.assertRaises(RDBError):
                    _lzf_decompress(src, n)


class TestParse(unittest.TestCase):
    def test_redis_one_key_file(self):
        self.assertEqual(rdb_parse(read_fixture("redis-8.4-one-key.rdb")), [RdbEntry(0, b"foo", b"bar", None)])

    def test_redis_file_with_every_string_encoding(self):
        entries = rdb_parse(read_fixture("redis-8.4-strings.rdb"))
        got = {(e.db, e.key): (e.value, e.expire_ms) for e in entries}
        expected = {(0, k): (v, None) for k, v in STRINGS.items()}
        expected[(0, b"later")] = (b"v", 4102444800000)
        expected[(1, b"elsewhere")] = (b"x", None)
        self.assertEqual(got, expected)

    def test_codecrafters_shaped_file(self):
        self.assertEqual(rdb_parse(rdb(db0(pair(b"foo", b"bar")))), [RdbEntry(0, b"foo", b"bar", None)])

    def test_several_keys_in_file_order(self):
        entries = rdb_parse(rdb(db0(pair(b"a", b"1"), pair(b"b", b"2"), pair(b"c", b"3"))))
        self.assertEqual([(e.key, e.value) for e in entries], [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")])

    def test_no_keys(self):
        self.assertEqual(rdb_parse(rdb()), [])
        self.assertEqual(rdb_parse(rdb(db0())), [])

    def test_expiry_in_milliseconds(self):
        # The CodeCrafters example: FC, then an 8-byte little-endian Unix time in ms
        data = rdb(db0(b"\xfc\x15\x72\xe7\x07\x8f\x01\x00\x00" + pair(b"foo", b"bar")))
        self.assertEqual(rdb_parse(data), [RdbEntry(0, b"foo", b"bar", 1713824559637)])

    def test_expiry_in_seconds(self):
        # FD, then a 4-byte little-endian Unix time in seconds
        data = rdb(db0(b"\xfd\x52\xed\x2a\x66" + pair(b"baz", b"qux")))
        self.assertEqual(rdb_parse(data), [RdbEntry(0, b"baz", b"qux", 1714089298000)])

    def test_an_expiry_belongs_to_the_next_key_only(self):
        data = rdb(db0(b"\xfc" + struct.pack("<q", 5000) + pair(b"a", b"1"), pair(b"b", b"2")))
        self.assertEqual([e.expire_ms for e in rdb_parse(data)], [5000, None])

    def test_selectdb_switches_database(self):
        data = rdb(db0(pair(b"a", b"1")), b"\xfe\x01\xfb\x01\x00" + pair(b"b", b"2"))
        self.assertEqual([(e.db, e.key) for e in rdb_parse(data)], [(0, b"a"), (1, b"b")])

    def test_lru_and_lfu_hints_are_skipped(self):
        # F8 idle time (a length) and F9 frequency (1 byte) may come before a key
        data = rdb(db0(b"\xf8\x42\xbc" + pair(b"a", b"1"), b"\xf9\x05" + pair(b"b", b"2")))
        self.assertEqual([e.key for e in rdb_parse(data)], [b"a", b"b"])

    def test_any_supported_version_is_accepted(self):
        for version in (b"0001", b"0009", b"0011", b"0012"):
            with self.subTest(version=version):
                self.assertEqual(len(rdb_parse(rdb(db0(pair(b"a", b"1")), version=version))), 1)

    def test_checksum_is_not_verified(self):
        data = rdb(db0(pair(b"a", b"1")))
        self.assertEqual(len(rdb_parse(data[:-8] + b"\x12" * 8)), 1)
        self.assertEqual(len(rdb_parse(data[:-8])), 1)  # or missing

    def test_rejected_files(self):
        good = rdb(db0(pair(b"foo", b"bar")))
        for name, data in [
            ("empty file", b""),
            ("not an RDB file", b"HELLO0011" + good[9:]),
            ("no version", b"REDIS"),
            ("version not digits", b"REDIS00x1" + good[9:]),
            ("version 0", b"REDIS0000" + good[9:]),
            ("version too new", b"REDIS0013" + good[9:]),
            ("no end marker", good[:-9]),
            ("cut inside a key", good[: good.index(b"foo") + 2]),
            ("list value", rdb(db0(b"\x01" + string(b"k") + b"\x01" + string(b"v")))),
            ("unknown opcode", rdb(b"\xf5\x00")),
        ]:
            with self.subTest(name):
                with self.assertRaises(RDBError):
                    rdb_parse(data)

    def test_unsupported_type_is_named(self):
        with self.assertRaisesRegex(RDBError, "0x0e"):
            rdb_parse(rdb(db0(b"\x0e" + string(b"k"))))


class TestLoad(unittest.TestCase):
    """rdb_load puts the file's keys into the keyspace."""

    NOW_UNIX_MS = 1_800_000_000_000
    NOW_MONOTONIC_MS = 5_000_000

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        for target, value in (("pyredis.resp.rdb._unix_time_ms", self.NOW_UNIX_MS), ("pyredis.resp.db.now_ms", self.NOW_MONOTONIC_MS)):
            patcher = mock.patch(target, return_value=value)
            patcher.start()
            self.addCleanup(patcher.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name

    def write(self, data: bytes) -> bytes:
        path = os.path.join(self.dir, "dump.rdb")
        with open(path, "wb") as f:
            f.write(data)
        return os.fsencode(path)

    def test_missing_file_is_an_empty_database(self):
        self.assertEqual(rdb_load(os.fsencode(os.path.join(self.dir, "nothing.rdb"))), 0)
        self.assertEqual(db.g_map.size(), 0)

    def test_missing_directory_is_an_empty_database(self):
        self.assertEqual(rdb_load(os.fsencode(os.path.join(self.dir, "no-dir", "dump.rdb"))), 0)

    def test_loads_redis_file(self):
        self.assertEqual(rdb_load(os.fsencode(os.path.join(DATA, "redis-8.4-strings.rdb"))), len(STRINGS) + 1)
        for key, value in STRINGS.items():
            self.assertEqual(db.db_get(key), value)
        self.assertEqual(db.db_get(b"later"), b"v")

    def test_keys_without_expiry_have_no_timer(self):
        rdb_load(self.write(rdb(db0(pair(b"foo", b"bar")))))
        self.assertIsNone(db.g_map._get_hnode(b"foo").heap_idx)
        self.assertEqual(db.g_heap, [])

    def test_future_expiry_becomes_a_ttl(self):
        # The file has a Unix time; the keyspace counts down on the monotonic clock
        expire = self.NOW_UNIX_MS + 1500
        rdb_load(self.write(rdb(db0(b"\xfc" + struct.pack("<q", expire) + pair(b"k", b"v")))))
        node = db.g_map._get_hnode(b"k")
        self.assertEqual(db.g_heap[node.heap_idx].value, self.NOW_MONOTONIC_MS + 1500)

    def test_already_expired_keys_are_not_loaded(self):
        data = rdb(db0(
            b"\xfc" + struct.pack("<q", self.NOW_UNIX_MS - 1) + pair(b"gone", b"v"),
            b"\xfd" + struct.pack("<i", self.NOW_UNIX_MS // 1000 - 60) + pair(b"gone2", b"v"),
            pair(b"kept", b"v"),
        ))
        self.assertEqual(rdb_load(self.write(data)), 1)
        self.assertEqual(db.g_map.keys(), [b"kept"])
        self.assertEqual(db.g_heap, [])

    def test_a_key_expiring_right_now_is_still_loaded(self):
        # Redis skips a key only if it expired before now ("expiretime < now")
        rdb_load(self.write(rdb(db0(b"\xfc" + struct.pack("<q", self.NOW_UNIX_MS) + pair(b"k", b"v")))))
        node = db.g_map._get_hnode(b"k")
        self.assertEqual(db.g_heap[node.heap_idx].value, self.NOW_MONOTONIC_MS)

    def test_only_database_0_is_loaded(self):
        data = rdb(db0(pair(b"a", b"1")), b"\xfe\x01\xfb\x01\x00" + pair(b"b", b"2"))
        self.assertEqual(rdb_load(self.write(data)), 1)
        self.assertEqual(db.g_map.keys(), [b"a"])

    def test_a_path_that_cant_be_read_is_an_error(self):
        with self.assertRaises(RDBError):
            rdb_load(os.fsencode(self.dir))  # a directory

    def test_a_corrupt_file_is_an_error_and_loads_nothing(self):
        data = rdb(db0(pair(b"a", b"1"), b"\x01" + string(b"list")))
        with self.assertRaises(RDBError):
            rdb_load(self.write(data))
        self.assertEqual(db.g_map.size(), 0)


if __name__ == "__main__":
    unittest.main()
