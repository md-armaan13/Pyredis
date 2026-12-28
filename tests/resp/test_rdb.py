"""Unit tests for pyredis/resp/rdb.py: reading RDB files (CodeCrafters RDB stages 2-6) and
saving the keyspace to one (SAVE).

data/redis-8.4-*.rdb (next to this file) were written by a real redis-server 8.4 (SET ..., then SAVE):
  one-key   SET foo bar
  strings   one key for every way Redis stores a string (see STRINGS), "later" with
            PXAT 4102444800000, and "elsewhere" = "x" in database 1
"""

import json
import os
import random
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from pyredis.resp import config, db, rdb as rdb_module
from pyredis.resp.rdb import (
    RDBError,
    RdbEntry,
    _lzf_decompress,
    _read_length,
    _read_string,
    _write_length,
    _write_string,
    crc64,
    parse_save_params,
    rdb_dump,
    rdb_load,
    rdb_parse,
    rdb_save,
)
from tests.helpers import ROOT, free_port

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



class TestChecksum(unittest.TestCase):
    """At FF, a file of version 5 or later carries a CRC64 of every byte before the checksum,
    little-endian. Checked the way Redis's rdbLoadRioWithLoadingCtx checks it."""

    def with_checksum(self, data: bytes) -> bytes:
        # Replace the 8 bytes after FF with the real checksum, as Redis and the tester write it
        return data[:-8] + struct.pack("<Q", crc64(data[:-8]))

    def test_redis_files_pass(self):
        for name in ("redis-8.4-one-key.rdb", "redis-8.4-strings.rdb"):
            with self.subTest(name):
                self.assertTrue(rdb_parse(read_fixture(name)))

    def test_a_correct_checksum_passes(self):
        data = self.with_checksum(rdb(db0(pair(b"foo", b"bar"))))
        self.assertEqual(rdb_parse(data), [RdbEntry(0, b"foo", b"bar", None)])

    def test_a_wrong_checksum_is_rejected(self):
        data = self.with_checksum(rdb(db0(pair(b"foo", b"bar"))))
        bad = data[:-1] + bytes([data[-1] ^ 0x01])
        with self.assertRaisesRegex(RDBError, "wrong RDB checksum"):
            rdb_parse(bad)

    def test_a_changed_byte_that_still_parses_is_caught(self):
        # "bar" becomes "baz": every length and opcode still makes sense, only the checksum knows
        data = read_fixture("redis-8.4-one-key.rdb")
        damaged = data.replace(b"\x03bar", b"\x03baz")
        self.assertNotEqual(damaged, data)
        with self.assertRaisesRegex(RDBError, "wrong RDB checksum"):
            rdb_parse(damaged)

    def test_the_message_names_both_values_like_redis(self):
        data = self.with_checksum(rdb(db0(pair(b"foo", b"bar"))))
        computed = crc64(data[:-8])
        bad = data[:-8] + struct.pack("<Q", 0x1234)
        with self.assertRaisesRegex(RDBError, rf"expected: \({computed:x}\) got \(1234\)"):
            rdb_parse(bad)

    def test_the_checksum_is_little_endian(self):
        data = self.with_checksum(rdb(db0(pair(b"foo", b"bar"))))
        big_endian = data[:-8] + struct.pack(">Q", crc64(data[:-8]))
        with self.assertRaises(RDBError):
            rdb_parse(big_endian)

    def test_zero_means_saved_without_a_checksum(self):
        # Redis with rdbchecksum no writes 0, and loading skips the check
        self.assertEqual(len(rdb_parse(rdb(db0(pair(b"foo", b"bar"))))), 1)

    def test_a_missing_checksum_is_an_error(self):
        data = rdb(db0(pair(b"foo", b"bar")))
        for cut in (8, 1):
            with self.subTest(cut=cut):
                with self.assertRaises(RDBError):
                    rdb_parse(data[:-cut])

    def test_versions_before_5_have_no_checksum(self):
        data = rdb(db0(pair(b"foo", b"bar")), version=b"0004")[:-8]  # ends right after FF
        self.assertEqual(len(rdb_parse(data)), 1)

    def test_files_we_save_pass(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        for key, value in STRINGS.items():
            db.db_set(key, value)
        data = rdb_dump()
        self.assertNotEqual(data[-8:], bytes(8))
        self.assertEqual(len(rdb_parse(data)), len(STRINGS))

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

    def test_loading_doesnt_count_as_changes(self):
        # What was just loaded is what's on disk: nothing is unsaved (Redis shows 0 after loading)
        with mock.patch.object(rdb_module, "g_dirty", 0):
            self.assertEqual(rdb_load(self.write(rdb(db0(pair(b"a", b"1"), pair(b"b", b"2"))))), 2)
            self.assertEqual(rdb_module.rdb_changes(), 0)

    def test_a_corrupt_file_is_an_error_and_loads_nothing(self):
        data = rdb(db0(pair(b"a", b"1"), b"\x01" + string(b"list")))
        with self.assertRaises(RDBError):
            rdb_load(self.write(data))
        self.assertEqual(db.g_map.size(), 0)


# Saving


def write_length(n: int) -> bytes:
    out = bytearray()
    _write_length(out, n)
    return bytes(out)


def write_string(s: bytes) -> bytes:
    out = bytearray()
    _write_string(out, s)
    return bytes(out)


class TestCrc64(unittest.TestCase):
    def test_redis_test_value(self):
        # The check value in Redis's crc64.c
        self.assertEqual(crc64(b"123456789"), 0xE9C6D914C4B8D9CA)

    def test_empty(self):
        self.assertEqual(crc64(b""), 0)

    def test_matches_the_checksums_redis_wrote(self):
        # The last 8 bytes of a Redis file are the CRC64 of everything before them, little-endian
        for name in ("redis-8.4-one-key.rdb", "redis-8.4-strings.rdb"):
            with self.subTest(name):
                data = read_fixture(name)
                self.assertEqual(crc64(data[:-8]), struct.unpack("<Q", data[-8:])[0])

    def test_can_be_computed_in_pieces(self):
        data = read_fixture("redis-8.4-strings.rdb")
        self.assertEqual(crc64(data[1000:], crc64(data[:1000])), crc64(data))


class TestWriteLength(unittest.TestCase):
    """The smallest size encoding, as Redis's rdbSaveLen writes it."""

    def test_boundaries(self):
        for n, expected in [
            (0, "00"), (63, "3f"),
            (64, "40 40"), (700, "42 bc"), (16383, "7f ff"),
            (16384, "80 00 00 40 00"), (17000, "80 00 00 42 68"), (2**32 - 1, "80 ff ff ff ff"),
            (2**32, "81 00 00 00 01 00 00 00 00"),
        ]:
            with self.subTest(n=n):
                self.assertEqual(write_length(n).hex(" "), expected)

    def test_read_length_undoes_it(self):
        for n in [0, 1, 63, 64, 255, 256, 16383, 16384, 65535, 2**31, 2**32 - 1, 2**32, 2**64 - 1]:
            with self.subTest(n=n):
                data = write_length(n)
                self.assertEqual(_read_length(data, 0), (n, len(data)))

    def test_appends(self):
        out = bytearray(b"before")
        _write_length(out, 3)
        self.assertEqual(out, b"before\x03")


class TestWriteString(unittest.TestCase):
    """The encoding Redis's rdbSaveRawString picks: a 32-bit integer if the string is one."""

    def test_integers_in_the_smallest_form(self):
        for s, expected in [
            (b"0", "c0 00"), (b"123", "c0 7b"), (b"-1", "c0 ff"), (b"127", "c0 7f"), (b"-128", "c0 80"),
            (b"128", "c1 80 00"), (b"12345", "c1 39 30"), (b"-32768", "c1 00 80"),
            (b"32768", "c2 00 80 00 00"), (b"1234567", "c2 87 d6 12 00"),
            (b"2147483647", "c2 ff ff ff 7f"), (b"-2147483648", "c2 00 00 00 80"),
        ]:
            with self.subTest(s=s):
                self.assertEqual(write_string(s).hex(" "), expected)

    def test_non_canonical_numbers_stay_text(self):
        # Redis's string2ll rules: these don't read back to the same string as an integer
        for s in [b"007", b"+1", b"-0", b" 1", b"1 ", b"1_000", b"1.5", b"0x10", b"", b"-"]:
            with self.subTest(s=s):
                self.assertEqual(write_string(s), bytes([len(s)]) + s)

    def test_numbers_beyond_32_bits_stay_text(self):
        for s in [b"2147483648", b"-2147483649", b"99999999999"]:
            with self.subTest(s=s):
                self.assertEqual(write_string(s), bytes([len(s)]) + s)

    def test_read_string_undoes_it(self):
        for s in [b"", b"foo", b"123", b"-2147483648", b"007", b"\x00\r\n\xff", b"x" * 64, b"y" * 17000]:
            with self.subTest(s=s[:20]):
                data = write_string(s)
                self.assertEqual(_read_string(data, 0), (s, len(data)))

    def test_same_bytes_as_redis(self):
        # Every key Redis didn't compress appears in its file exactly as we'd write it
        data = read_fixture("redis-8.4-strings.rdb")
        for key, value in STRINGS.items():
            if key in (b"lzf", b"k" * 100):
                continue  # Redis compressed these; we don't compress
            with self.subTest(key=key[:12]):
                self.assertIn(b"\x00" + write_string(key) + write_string(value), data)


class SaveTestCase(unittest.TestCase):
    """A fake keyspace clock and a fake Unix clock, so TTLs in the file are predictable."""

    NOW_UNIX_MS = 1_800_000_000_123
    NOW_MONOTONIC_MS = 5_000_000

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        self.now = self.NOW_MONOTONIC_MS
        for target, fake in (
            ("pyredis.resp.rdb._unix_time_ms", lambda: self.NOW_UNIX_MS),
            ("pyredis.resp.db.now_ms", lambda: self.now),
        ):
            patcher = mock.patch(target, side_effect=fake)
            patcher.start()
            self.addCleanup(patcher.stop)


class TestDump(SaveTestCase):
    def test_empty_keyspace(self):
        # Header, the metadata, no database section, the end and the checksum
        body = (
            b"REDIS0012"
            + b"\xfa\x0aredis-bits\xc0\x40"
            + b"\xfa\x05ctime\xc2" + struct.pack("<i", self.NOW_UNIX_MS // 1000)
            + b"\xfa\x08aof-base\xc0\x00"
            + b"\xff"
        )
        self.assertEqual(rdb_dump(), body + struct.pack("<Q", crc64(body)))

    def test_one_key(self):
        db.db_set(b"foo", b"bar")
        data = rdb_dump()
        self.assertIn(b"\xfe\x00\xfb\x01\x00\x00\x03foo\x03bar\xff", data)

    def test_the_checksum_covers_everything_before_it(self):
        db.db_set(b"foo", b"bar")
        data = rdb_dump()
        self.assertEqual(struct.unpack("<Q", data[-8:])[0], crc64(data[:-8]))

    def test_the_loader_reads_back_every_key(self):
        for key, value in STRINGS.items():
            db.db_set(key, value)
        self.assertEqual({e.key: e.value for e in rdb_parse(rdb_dump())}, STRINGS)
        self.assertTrue(all(e.db == 0 and e.expire_ms is None for e in rdb_parse(rdb_dump())))

    def test_a_ttl_becomes_the_unix_time_the_key_expires(self):
        db.db_set(b"k", b"v", 1500)
        self.now += 400  # 1100 ms left when the file is written
        data = rdb_dump()
        self.assertIn(b"\xfc" + struct.pack("<q", self.NOW_UNIX_MS + 1100) + b"\x00\x01k\x01v", data)
        self.assertEqual(rdb_parse(data), [RdbEntry(0, b"k", b"v", self.NOW_UNIX_MS + 1100)])

    def test_size_hints_count_keys_and_keys_with_a_ttl(self):
        db.db_set(b"a", b"1")
        db.db_set(b"b", b"2", 1000)
        db.db_set(b"c", b"3", 2000)
        self.assertIn(b"\xfe\x00\xfb\x03\x02", rdb_dump())

    def test_expired_keys_are_left_out(self):
        db.db_set(b"gone", b"v", 100)
        db.db_set(b"kept", b"v", 1000)
        self.now += 100
        data = rdb_dump()
        self.assertEqual([e.key for e in rdb_parse(data)], [b"kept"])
        self.assertIn(b"\xfb\x01\x01", data)

    def test_only_expired_keys_is_an_empty_file(self):
        db.db_set(b"gone", b"v", 100)
        self.now += 100
        self.assertNotIn(b"\xfe", rdb_dump()[:-8])

    def test_saving_changes_nothing(self):
        db.db_set(b"a", b"1", 500)
        db.db_set(b"b", b"2")
        before = (sorted(db.g_map.keys()), [(i.value, i.ref.key) for i in db.g_heap])
        rdb_dump()
        self.assertEqual((sorted(db.g_map.keys()), [(i.value, i.ref.key) for i in db.g_heap]), before)

    def test_save_then_load_gives_the_same_keyspace(self):
        for key, value in STRINGS.items():
            db.db_set(key, value)
        db.db_set(b"ttl", b"v", 60_000)
        data = rdb_dump()
        db.g_map.clear()
        db.g_heap.clear()
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "dump.rdb")
            with open(path, "wb") as f:
                f.write(data)
            self.assertEqual(rdb_load(os.fsencode(path)), len(STRINGS) + 1)
        for key, value in STRINGS.items():
            self.assertEqual(db.db_get(key), value)
        node = db.g_map._get_hnode(b"ttl")
        self.assertEqual(db.g_heap[node.heap_idx].value, self.now + 60_000)


class TestSave(SaveTestCase):
    def setUp(self):
        super().setUp()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name
        self.path = os.fsencode(os.path.join(self.dir, "dump.rdb"))
        self.enterContext(mock.patch.object(rdb_module, "g_lastsave", 1000))

    def test_writes_the_dump(self):
        db.db_set(b"foo", b"bar")
        rdb_save(self.path)
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), rdb_dump())
        self.assertEqual(os.listdir(self.dir), ["dump.rdb"])

    def test_writes_a_temp_file_in_the_same_directory_then_renames_it(self):
        # A rename is atomic only within one filesystem, so the temp file sits next to the target
        with mock.patch("pyredis.resp.rdb.os.replace", wraps=os.replace) as replace:
            rdb_save(self.path)
        src, dst = replace.call_args.args
        self.assertEqual(dst, self.path)
        self.assertEqual(src, os.fsencode(os.path.join(self.dir, f"temp-{os.getpid()}.rdb")))

    def test_the_file_and_its_directory_are_flushed_to_disk(self):
        with mock.patch("pyredis.resp.rdb.os.fsync", wraps=os.fsync) as fsync:
            rdb_save(self.path)
        self.assertEqual(fsync.call_count, 2)

    def test_replaces_an_existing_file(self):
        with open(self.path, "wb") as f:
            f.write(b"old")
        db.db_set(b"new", b"v")
        rdb_save(self.path)
        with open(self.path, "rb") as f:
            self.assertEqual([e.key for e in rdb_parse(f.read())], [b"new"])

    def test_updates_lastsave(self):
        before = int(time.time())
        rdb_save(self.path)
        self.assertGreaterEqual(rdb_module.rdb_lastsave(), before)

    def test_a_failed_save_keeps_the_old_file_and_leaves_no_temp_file(self):
        with open(self.path, "wb") as f:
            f.write(b"old")
        db.db_set(b"new", b"v")
        with mock.patch("pyredis.resp.rdb.os.replace", side_effect=OSError(28, "No space left on device")):
            with self.assertRaises(RDBError):
                rdb_save(self.path)
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), b"old")
        self.assertEqual(os.listdir(self.dir), ["dump.rdb"])
        self.assertEqual(rdb_module.rdb_lastsave(), 1000)

    def test_a_missing_directory_is_an_error(self):
        with self.assertRaises(RDBError):
            rdb_save(os.fsencode(os.path.join(self.dir, "no-dir", "dump.rdb")))
        self.assertEqual(rdb_module.rdb_lastsave(), 1000)


class ForkTestCase(unittest.TestCase):
    """Each test forks inside a fresh interpreter: the test process may already run threads
    (the binary server's thread pool), and forking a process with threads can deadlock."""

    def run_script(self, body: str) -> tuple[dict, str]:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        script = (
            "import json, os, sys, time\n"
            "from unittest import mock\n"
            "from pyredis.resp import db, rdb\n"
            f"DIR = {tmp.name!r}\n"
            "PATH = os.fsencode(os.path.join(DIR, 'dump.rdb'))\n"
            "out = {}\n"
            + body
            + "\nprint('RESULT ' + json.dumps(out))\n"
        )
        r = subprocess.run([sys.executable, "-c", script], cwd=ROOT, capture_output=True, text=True, timeout=30,
                           env={**os.environ, "PYTHONPATH": ROOT})
        results = [line for line in r.stdout.splitlines() if line.startswith("RESULT ")]
        self.assertEqual(len(results), 1, f"stdout: {r.stdout!r}\nstderr: {r.stderr!r}")
        out = json.loads(results[0][len("RESULT "):])
        out["_dir"] = tmp.name
        return out, r.stdout


class TestSaveBackground(ForkTestCase):
    """rdb_save_background forks; the child saves and exits, the parent returns at once."""

    def test_the_child_saves_and_the_parent_keeps_track_of_it(self):
        out, _ = self.run_script(
            "for i in range(5): db.db_set(b'k%d' % i, b'v')\n"
            "before = rdb.rdb_lastsave()\n"
            "pid = rdb.rdb_save_background(PATH)\n"
            "out['pid_kept'] = rdb.g_child_pid == pid and pid != os.getpid()\n"
            "out['tmp'] = os.fsdecode(rdb.g_child_tmp)\n"
            "out['expected_tmp'] = os.path.join(DIR, f'temp-{pid}.rdb')\n"
            "_, status = os.waitpid(pid, 0)\n"
            "out['code'] = os.waitstatus_to_exitcode(status)\n"
            "out['keys'] = sorted(e.key.decode() for e in rdb.rdb_parse(open(PATH, 'rb').read()))\n"
            "out['files'] = sorted(os.listdir(DIR))\n"
            "out['lastsave_unchanged'] = rdb.rdb_lastsave() == before\n"
        )
        self.assertTrue(out["pid_kept"])
        self.assertEqual(out["tmp"], out["expected_tmp"])  # named after the child, not the parent
        self.assertEqual(out["code"], 0)
        self.assertEqual(out["keys"], ["k0", "k1", "k2", "k3", "k4"])
        self.assertEqual(out["files"], ["dump.rdb"])
        # The child's g_lastsave is in the child's memory; the parent learns of the save later
        self.assertTrue(out["lastsave_unchanged"])

    def test_the_parent_does_not_wait_for_the_child(self):
        out, _ = self.run_script(
            "slow = lambda path: time.sleep(1)\n"
            "with mock.patch.object(rdb, 'rdb_save', slow):\n"
            "    t = time.perf_counter(); pid = rdb.rdb_save_background(PATH); out['took'] = time.perf_counter() - t\n"
            "os.waitpid(pid, 0)\n"
        )
        self.assertLess(out["took"], 0.5)

    def test_a_second_save_is_refused_while_one_runs(self):
        out, _ = self.run_script(
            "slow = lambda path: time.sleep(0.5)\n"
            "with mock.patch.object(rdb, 'rdb_save', slow):\n"
            "    pid = rdb.rdb_save_background(PATH)\n"
            "    try:\n"
            "        rdb.rdb_save_background(PATH); out['second'] = 'started'\n"
            "    except rdb.RDBError as e:\n"
            "        out['second'] = str(e)\n"
            "out['still_first'] = rdb.g_child_pid == pid\n"
            "os.waitpid(pid, 0)\n"
        )
        self.assertIn("in progress", out["second"])
        self.assertTrue(out["still_first"])

    def test_a_failed_save_exits_1_and_says_why(self):
        out, stdout = self.run_script(
            "pid = rdb.rdb_save_background(os.fsencode(os.path.join(DIR, 'missing', 'dump.rdb')))\n"
            "_, status = os.waitpid(pid, 0)\n"
            "out['code'] = os.waitstatus_to_exitcode(status)\n"
        )
        self.assertEqual(out["code"], 1)
        self.assertIn("No such file or directory", stdout)

    def test_the_child_never_returns_into_the_callers_code(self):
        # Whatever the save raises, even KeyboardInterrupt or SystemExit, the child must end
        # with os._exit: back in the caller it would run the parent's code (the event loop)
        for error in ("KeyboardInterrupt()", "SystemExit(0)", "ValueError('boom')"):
            with self.subTest(error=error):
                out, stdout = self.run_script(
                    f"def fail(path): raise {error}\n"
                    "with mock.patch.object(rdb, 'rdb_save', fail):\n"
                    "    pid = rdb.rdb_save_background(PATH)\n"
                    "print('AFTER THE CALL', flush=True)\n"
                    "_, status = os.waitpid(pid, 0)\n"
                    "out['code'] = os.waitstatus_to_exitcode(status)\n"
                )
                self.assertEqual(stdout.count("AFTER THE CALL"), 1, "the child came back out of rdb_save_background")
                self.assertEqual(out["code"], 1)

    def test_the_child_skips_the_callers_cleanup(self):
        # sys.exit() or an exception would unwind through the caller's finally blocks and run
        # atexit handlers in the child too: cleanup meant for the server process. os._exit doesn't
        out, stdout = self.run_script(
            "import atexit\n"
            "atexit.register(lambda: print('ATEXIT RAN', flush=True))\n"
            "try:\n"
            "    pid = rdb.rdb_save_background(PATH)\n"
            "finally:\n"
            "    print('FINALLY RAN', flush=True)\n"
            "_, status = os.waitpid(pid, 0)\n"
            "out['code'] = os.waitstatus_to_exitcode(status)\n"
        )
        self.assertEqual(out["code"], 0)
        self.assertEqual(stdout.count("FINALLY RAN"), 1, stdout)
        self.assertEqual(stdout.count("ATEXIT RAN"), 1, stdout)

    def test_output_printed_before_the_fork_appears_once(self):
        # stdout is a pipe here, so print() only buffers: unflushed text would be copied
        # into the child and written again when the child prints
        out, stdout = self.run_script(
            "print('PRINTED BEFORE')\n"
            "pid = rdb.rdb_save_background(os.fsencode(os.path.join(DIR, 'missing', 'dump.rdb')))\n"
            "os.waitpid(pid, 0)\n"
        )
        self.assertEqual(stdout.count("PRINTED BEFORE"), 1, stdout)

    def test_a_failed_fork_is_an_error_and_starts_nothing(self):
        out, _ = self.run_script(
            "with mock.patch.object(rdb.os, 'fork', side_effect=OSError(35, 'Resource temporarily unavailable')):\n"
            "    try:\n"
            "        rdb.rdb_save_background(PATH); out['error'] = None\n"
            "    except rdb.RDBError as e:\n"
            "        out['error'] = str(e)\n"
            "out['child'] = rdb.g_child_pid\n"
        )
        self.assertIn("fork", out["error"])
        self.assertIsNone(out["child"])


class TestCheckChild(ForkTestCase):
    """rdb_check_child: the parent's side of BGSAVE. Asks without waiting whether the child has
    ended, then handles the three outcomes like Redis's backgroundSaveDoneHandler."""

    # A child that has its temp file open, half written, when it gets killed
    HALF_WRITTEN = (
        "def half_written(p):\n"
        "    with open(os.path.join(DIR, f'temp-{os.getpid()}.rdb'), 'wb') as f:\n"
        "        f.write(b'REDIS0012'); f.flush(); time.sleep(10)\n"
    )

    def test_no_child(self):
        out, stdout = self.run_script("out['result'] = rdb.rdb_check_child()\n")
        self.assertIs(out["result"], False)

    def test_a_running_child_is_left_alone(self):
        out, _ = self.run_script(
            "with mock.patch.object(rdb, 'rdb_save', lambda p: time.sleep(1)):\n"
            "    pid = rdb.rdb_save_background(PATH)\n"
            "t = time.perf_counter(); out['result'] = rdb.rdb_check_child(); out['took'] = time.perf_counter() - t\n"
            "out['still_tracked'] = rdb.g_child_pid == pid\n"
            "os.waitpid(pid, 0)\n"
        )
        self.assertIs(out["result"], False)
        self.assertLess(out["took"], 0.1)  # WNOHANG: asked, didn't wait
        self.assertTrue(out["still_tracked"])

    def test_success_updates_lastsave_and_reaps_the_child(self):
        out, stdout = self.run_script(
            "db.db_set(b'k', b'v')\n"
            "rdb.g_lastsave = 0\n"
            "start = int(time.time())\n"
            "pid = rdb.rdb_save_background(PATH)\n"
            "time.sleep(0.5)\n"
            "out['result'] = rdb.rdb_check_child()\n"
            "out['lastsave_updated'] = rdb.rdb_lastsave() >= start\n"
            "out['cleared'] = rdb.g_child_pid is None and rdb.g_child_tmp is None\n"
            "try:\n"
            "    os.waitpid(pid, os.WNOHANG); out['zombie'] = True\n"
            "except ChildProcessError:\n"
            "    out['zombie'] = False\n"
            "out['saved'] = [e.key.decode() for e in rdb.rdb_parse(open(PATH, 'rb').read())]\n"
        )
        self.assertIs(out["result"], True)
        self.assertTrue(out["lastsave_updated"])
        self.assertTrue(out["cleared"])
        self.assertFalse(out["zombie"], "the child was not reaped")
        self.assertEqual(out["saved"], ["k"])

    def test_a_failed_save_keeps_lastsave(self):
        out, stdout = self.run_script(
            "rdb.g_lastsave = 1000\n"
            "pid = rdb.rdb_save_background(os.fsencode(os.path.join(DIR, 'missing', 'dump.rdb')))\n"
            "time.sleep(0.5)\n"
            "out['result'] = rdb.rdb_check_child()\n"
            "out['lastsave'] = rdb.rdb_lastsave()\n"
            "out['cleared'] = rdb.g_child_pid is None\n"
        )
        self.assertIs(out["result"], True)
        self.assertEqual(out["lastsave"], 1000)
        self.assertTrue(out["cleared"])
        self.assertIn("error", stdout)

    def test_a_killed_child_counts_as_failed_and_its_temp_file_is_removed(self):
        # A killed child's exit code reads as 0 (WEXITSTATUS of a signal status), so a check
        # that skipped WIFEXITED would report success. Its own cleanup never ran either
        for sig in ("SIGKILL", "SIGTERM"):
            with self.subTest(sig=sig):
                out, stdout = self.run_script(
                    "import signal\n"
                    + self.HALF_WRITTEN
                    + "rdb.g_lastsave = 1000\n"
                    "with mock.patch.object(rdb, 'rdb_save', half_written):\n"
                    "    pid = rdb.rdb_save_background(PATH)\n"
                    "time.sleep(0.3)\n"
                    f"os.kill(pid, signal.{sig}); time.sleep(0.3)\n"
                    "out['temp_existed'] = os.path.exists(rdb.g_child_tmp)\n"
                    "out['result'] = rdb.rdb_check_child()\n"
                    "out['lastsave'] = rdb.rdb_lastsave()\n"
                    "out['files'] = os.listdir(DIR)\n"
                    "out['cleared'] = rdb.g_child_pid is None and rdb.g_child_tmp is None\n"
                )
                self.assertTrue(out["temp_existed"])
                self.assertIs(out["result"], True)
                self.assertEqual(out["lastsave"], 1000)
                self.assertEqual(out["files"], [])
                self.assertTrue(out["cleared"])

    def test_a_child_reaped_elsewhere_is_logged_not_raised(self):
        # Raising here would stop the event loop, and so the whole server
        out, stdout = self.run_script(
            "rdb.g_lastsave = 1000\n"
            "pid = rdb.rdb_save_background(PATH)\n"
            "os.waitpid(pid, 0)\n"
            "out['result'] = rdb.rdb_check_child()\n"
            "out['lastsave'] = rdb.rdb_lastsave()\n"
            "out['cleared'] = rdb.g_child_pid is None and rdb.g_child_tmp is None\n"
        )
        self.assertIs(out["result"], True)
        self.assertEqual(out["lastsave"], 1000)
        self.assertTrue(out["cleared"])
        self.assertIn("No child processes", stdout)

    def test_a_temp_file_that_cant_be_removed_is_logged_not_raised(self):
        out, stdout = self.run_script(
            "import signal\n"
            + self.HALF_WRITTEN
            + "with mock.patch.object(rdb, 'rdb_save', half_written):\n"
            "    pid = rdb.rdb_save_background(PATH)\n"
            "time.sleep(0.3); os.kill(pid, signal.SIGKILL); time.sleep(0.3)\n"
            "with mock.patch.object(rdb.os, 'unlink', side_effect=PermissionError(13, 'Permission denied')):\n"
            "    out['result'] = rdb.rdb_check_child()\n"
            "out['cleared'] = rdb.g_child_pid is None\n"
        )
        self.assertIs(out["result"], True)
        self.assertTrue(out["cleared"])
        self.assertIn("Permission denied", stdout)

    def test_a_new_save_can_start_once_the_old_one_is_handled(self):
        out, _ = self.run_script(
            "first = rdb.rdb_save_background(PATH)\n"
            "time.sleep(0.5); rdb.rdb_check_child()\n"
            "second = rdb.rdb_save_background(PATH)\n"
            "out['second_started'] = second != first and rdb.g_child_pid == second\n"
            "os.waitpid(second, 0)\n"
        )
        self.assertTrue(out["second_started"])

    def test_other_children_of_the_process_are_left_alone(self):
        # waitpid(-1) would collect any finished child, here subprocess's, and steal its status
        out, _ = self.run_script(
            "import subprocess\n"
            "other = subprocess.Popen([sys.executable, '-c', 'import sys; sys.exit(7)'])\n"
            "with mock.patch.object(rdb, 'rdb_save', lambda p: time.sleep(1)):\n"
            "    pid = rdb.rdb_save_background(PATH)\n"
            "time.sleep(0.5)  # the other child has exited; the save is still running\n"
            "out['result'] = rdb.rdb_check_child()\n"
            "out['other_code'] = other.wait()\n"
            "os.waitpid(pid, 0)\n"
        )
        self.assertIs(out["result"], False)
        self.assertEqual(out["other_code"], 7)


class TestBackgroundSaveChanges(ForkTestCase):
    """After a BGSAVE, only the changes made after the fork remain counted: they aren't in the
    snapshot. A failed save leaves the count alone. Measured on redis-server 8.4: 1 change,
    BGSAVE, 2 more during it, 2 after it finished."""

    SCENARIO = (
        "real_save = rdb.rdb_save\n"
        "db.db_set(b'd', b'1'); rdb.rdb_add_changes()\n"
        "with mock.patch.object(rdb, 'rdb_save', lambda p: (time.sleep(0.4), real_save(p))):\n"
        "    rdb.rdb_save_background(TARGET)\n"
        "out['at_fork'] = rdb.rdb_changes()\n"
        "db.db_set(b'e', b'1'); rdb.rdb_add_changes()\n"
        "db.db_set(b'f', b'1'); rdb.rdb_add_changes()\n"
        "out['during'] = rdb.rdb_changes()\n"
        "time.sleep(0.8)\n"
        "rdb.rdb_check_child()\n"
        "out['after'] = rdb.rdb_changes()\n"
    )

    def test_changes_made_during_the_save_stay_counted(self):
        out, _ = self.run_script("TARGET = PATH\n" + self.SCENARIO + "out['saved'] = sorted(e.key.decode() for e in rdb.rdb_parse(open(PATH, 'rb').read()))\n")
        self.assertEqual((out["at_fork"], out["during"], out["after"]), (1, 3, 2))
        self.assertEqual(out["saved"], ["d"])  # e and f came after the fork

    def test_a_failed_background_save_keeps_every_change(self):
        out, _ = self.run_script("TARGET = os.fsencode(os.path.join(DIR, 'missing', 'dump.rdb'))\n" + self.SCENARIO)
        self.assertEqual((out["at_fork"], out["during"], out["after"]), (1, 3, 3))

    def test_the_childs_own_reset_doesnt_reach_the_parent(self):
        # rdb_save sets the counter to 0, but in the child's memory
        out, _ = self.run_script(
            "rdb.rdb_add_changes(5)\n"
            "pid = rdb.rdb_save_background(PATH)\n"
            "os.waitpid(pid, 0)\n"
            "out['before_check'] = rdb.rdb_changes()\n"
        )
        self.assertEqual(out["before_check"], 5)


# Recorded from redis-server 8.4: --save <value>, then CONFIG GET save (None: it refused to
# start with "Invalid save parameters")
REDIS_SAVE_VALUES = {
    "3600 1 300 100 60 10000": "3600 1 300 100 60 10000", "60 1": "60 1", "": "", "+60 01": "60 1",
    "60 1 300 10": "60 1 300 10", "60 0": "60 0", "60  1": "60 1", "60 1 ": "60 1", " 60 1": "60 1",
    "60\t1": "60 1", "   ": "", "3600": None, "abc 1": None, "0 1": None, "60 -1": None, "-1 1": None,
    "1.5 1": None, "60 1x": None,
}


class TestSaveParams(unittest.TestCase):
    """The save setting: "seconds changes" pairs, read like Redis's setConfigSaveOption."""

    def setUp(self):
        self.enterContext(mock.patch.dict(config.g_config))
        self.enterContext(mock.patch.object(rdb_module, "g_save_params", list(rdb_module.g_save_params)))

    def test_pairs(self):
        self.assertEqual(parse_save_params("3600 1 300 100 60 10000"), [(3600, 1), (300, 100), (60, 10000)])
        self.assertEqual(parse_save_params("60 0"), [(60, 0)])  # save every minute, changes or not

    def test_empty_means_no_save_points(self):
        self.assertEqual(parse_save_params(""), [])
        self.assertEqual(parse_save_params("   "), [])

    def test_matches_redis_for_every_recorded_value(self):
        for value, expected in REDIS_SAVE_VALUES.items():
            with self.subTest(value=value):
                if expected is None:
                    with self.assertRaisesRegex(ValueError, "Invalid save parameters"):
                        rdb_module.rdb_set_save_params(value)
                else:
                    rdb_module.rdb_set_save_params(value)
                    self.assertEqual(config.g_config[b"save"], expected.encode())

    def test_integers_are_read_like_strtoll_not_like_int(self):
        # int() takes these; Redis's config doesn't
        for value in ["6_0 1", "\u0666\u0660 1", "60 \uff11", "0x10 1", "60 1e3", "60 1.0"]:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    parse_save_params(value)

    def test_signs_and_leading_zeros_are_fine(self):
        # string2ll, the rule for data (_parse_int), would refuse these; strtoll doesn't
        self.assertEqual(parse_save_params("+60 01 0300 +0"), [(60, 1), (300, 0)])

    def test_limits(self):
        self.assertEqual(parse_save_params("1 0"), [(1, 0)])
        for value in ["0 0", "-0 1", "1 -1"]:
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    parse_save_params(value)

    def test_the_setter_updates_the_pairs_and_config_get_together(self):
        rdb_module.rdb_set_save_params("+60 01 300 10")
        self.assertEqual(rdb_module.rdb_save_params(), [(60, 1), (300, 10)])
        self.assertEqual(config.g_config[b"save"], b"60 1 300 10")
        rdb_module.rdb_set_save_params("")
        self.assertEqual((rdb_module.rdb_save_params(), config.g_config[b"save"]), ([], b""))

    def test_an_invalid_value_changes_nothing(self):
        rdb_module.rdb_set_save_params("60 1")
        with self.assertRaises(ValueError):
            rdb_module.rdb_set_save_params("300 10 3600")
        self.assertEqual((rdb_module.rdb_save_params(), config.g_config[b"save"]), ([(60, 1)], b"60 1"))

    def test_the_default_is_redis_default(self):
        # A fresh interpreter: the values before anything has set them
        r = subprocess.run(
            [sys.executable, "-c", "from pyredis.resp import config, rdb; print(config.g_config[b'save'], rdb.rdb_save_params())"],
            cwd=ROOT, capture_output=True, text=True, check=True, env={**os.environ, "PYTHONPATH": ROOT},
        )
        self.assertEqual(r.stdout.strip(), "b'3600 1 300 100 60 10000' [(3600, 1), (300, 100), (60, 10000)]")


class TestCron(unittest.TestCase):
    """rdb_cron starts a BGSAVE when a save point is reached, by Redis's serverCron test:
    changes >= c and now - lastsave > s (whole seconds); after a failed save, also
    now - last attempt > 5. Measured on redis-server 8.4: "1 1" fires 2 s into the start
    second, and a failed save is retried about 6 s later."""

    LASTSAVE = 1_800_000_000

    def setUp(self):
        self.now = float(self.LASTSAVE)
        self.enterContext(mock.patch("pyredis.resp.rdb._unix_now", side_effect=lambda: self.now))
        for name, value in (("g_lastsave", self.LASTSAVE), ("g_dirty", 0), ("g_child_pid", None),
                            ("g_lastbgsave_ok", True), ("g_lastbgsave_try", 0), ("g_save_params", [(1, 1)])):
            self.enterContext(mock.patch.object(rdb_module, name, value))
        self.enterContext(mock.patch.dict(config.g_config, {b"dir": b"/data", b"dbfilename": b"dump.rdb"}))
        self.fork = self.enterContext(mock.patch.object(rdb_module, "rdb_save_background", return_value=4242))
        self.log = self.enterContext(mock.patch("builtins.print"))

    def cron_at(self, offset: float) -> bool:
        self.now = self.LASTSAVE + offset
        return rdb_module.rdb_cron()

    def test_fires_once_more_than_the_seconds_have_passed(self):
        rdb_module.g_dirty = 1
        self.assertFalse(self.cron_at(1.0))   # now - lastsave == 1: not more than 1
        self.assertFalse(self.cron_at(1.99))
        self.assertTrue(self.cron_at(2.0))    # Redis: 2.0x s
        self.fork.assert_called_once_with(b"/data/dump.rdb")
        self.assertEqual(self.log.call_args.args[0], "1 changes in 1 seconds. Saving...")

    def test_not_enough_changes(self):
        rdb_module.g_save_params = [(1, 3)]
        rdb_module.g_dirty = 2
        self.assertFalse(self.cron_at(100))
        rdb_module.g_dirty = 3
        self.assertTrue(self.cron_at(100))

    def test_zero_changes_saves_even_with_nothing_changed(self):
        rdb_module.g_save_params = [(60, 0)]
        self.assertFalse(self.cron_at(60))
        self.assertTrue(self.cron_at(61))

    def test_no_save_points(self):
        rdb_module.g_save_params = []
        rdb_module.g_dirty = 10**6
        self.assertFalse(self.cron_at(10**6))
        self.assertIsNone(rdb_module.rdb_next_cron_ms())

    def test_redis_defaults(self):
        rdb_module.g_save_params = [(3600, 1), (300, 100), (60, 10000)]
        rdb_module.g_dirty = 150
        self.assertFalse(self.cron_at(300))
        self.assertTrue(self.cron_at(301))
        self.assertEqual(self.log.call_args.args[0], "100 changes in 300 seconds. Saving...")

    def test_only_one_save_even_if_several_points_are_reached(self):
        rdb_module.g_save_params = [(1, 1), (2, 1)]
        rdb_module.g_dirty = 5
        self.assertTrue(self.cron_at(10))
        self.assertEqual(self.fork.call_count, 1)

    def test_nothing_while_a_save_runs(self):
        rdb_module.g_dirty = 1
        rdb_module.g_child_pid = 99
        self.assertFalse(self.cron_at(10))
        self.fork.assert_not_called()

    def test_after_a_failure_waits_more_than_5_seconds_before_trying_again(self):
        rdb_module.g_dirty = 1
        rdb_module.g_lastbgsave_ok = False
        rdb_module.g_lastbgsave_try = self.LASTSAVE + 2
        self.assertFalse(self.cron_at(7))     # 5 s after the failed try: not more than 5
        self.assertTrue(self.cron_at(8))      # Redis: about 6 s later
        rdb_module.g_lastbgsave_ok = True
        self.fork.reset_mock()
        rdb_module.g_lastbgsave_try = self.LASTSAVE + 2
        self.assertTrue(self.cron_at(3))      # a success doesn't wait

    def test_a_failed_fork_is_logged_not_raised(self):
        rdb_module.g_dirty = 1
        self.fork.side_effect = RDBError("can't save in background: fork: Resource temporarily unavailable")
        self.assertTrue(self.cron_at(2))
        self.assertIn("fork", str(self.log.call_args.args[0]))

    def test_next_cron_ms_says_when_it_will_fire(self):
        rdb_module.g_dirty = 1
        self.now = self.LASTSAVE + 0.4
        self.assertEqual(rdb_module.rdb_next_cron_ms(), 1600)   # due at second +2
        self.now = self.LASTSAVE + 5
        self.assertEqual(rdb_module.rdb_next_cron_ms(), 0)
        rdb_module.g_dirty = 0
        self.assertIsNone(rdb_module.rdb_next_cron_ms())        # a write must come first
        rdb_module.g_dirty = 1
        rdb_module.g_lastbgsave_ok = False
        rdb_module.g_lastbgsave_try = self.LASTSAVE + 5
        self.assertEqual(rdb_module.rdb_next_cron_ms(), 6000)   # the retry delay


class TestBackgroundSaveStatus(ForkTestCase):
    """Whether the last background save worked, which decides whether the timer must wait."""

    def test_success_and_failure_set_the_status(self):
        out, _ = self.run_script(
            "pid = rdb.rdb_save_background(os.fsencode(os.path.join(DIR, 'missing', 'x.rdb')))\n"
            "out['try_recorded'] = rdb.g_lastbgsave_try >= int(time.time()) - 1\n"
            "time.sleep(0.4); rdb.rdb_check_child()\n"
            "out['after_failure'] = rdb.g_lastbgsave_ok\n"
            "pid = rdb.rdb_save_background(PATH)\n"
            "time.sleep(0.4); rdb.rdb_check_child()\n"
            "out['after_success'] = rdb.g_lastbgsave_ok\n"
        )
        self.assertTrue(out["try_recorded"])
        self.assertIs(out["after_failure"], False)
        self.assertIs(out["after_success"], True)

    def test_a_failed_fork_is_a_failure(self):
        out, _ = self.run_script(
            "with mock.patch.object(rdb.os, 'fork', side_effect=OSError(35, 'Resource temporarily unavailable')):\n"
            "    try: rdb.rdb_save_background(PATH)\n"
            "    except rdb.RDBError: pass\n"
            "out['ok'] = rdb.g_lastbgsave_ok\n"
        )
        self.assertIs(out["ok"], False)

    def test_a_successful_save_clears_a_failure(self):
        out, _ = self.run_script(
            "rdb.g_lastbgsave_ok = False\n"
            "rdb.rdb_save(PATH)\n"
            "out['ok'] = rdb.g_lastbgsave_ok\n"
        )
        self.assertIs(out["ok"], True)


class Client:
    """Just enough RESP to talk to a real redis-server."""

    def __init__(self, port: int):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.file = self.sock.makefile("rb")

    def __call__(self, *args: bytes):
        self.sock.sendall(b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in args))
        return self.read()

    def read(self):
        line = self.file.readline()
        kind, rest = line[:1], line[1:-2]
        if kind == b"$":
            return None if rest == b"-1" else self.file.read(int(rest) + 2)[:-2]
        if kind == b"*":
            return [self.read() for _ in range(int(rest))]
        return line[:-2]


class TestRealRedisReadsOurFile(unittest.TestCase):
    """The file Pyredis saves must be one real Redis accepts. Skipped without Redis installed."""

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name
        for key, value in STRINGS.items():
            db.db_set(key, value)
        db.db_set(b"ttl", b"v", 600_000)
        self.enterContext(mock.patch.object(rdb_module, "g_lastsave", 0))
        rdb_save(os.fsencode(os.path.join(self.dir, "dump.rdb")))

    @unittest.skipUnless(shutil.which("redis-check-rdb"), "redis-check-rdb is not installed")
    def test_redis_check_rdb_accepts_it(self):
        r = subprocess.run(["redis-check-rdb", os.path.join(self.dir, "dump.rdb")], capture_output=True, text=True, timeout=30)
        self.assertIn("Checksum OK", r.stdout + r.stderr)
        self.assertIn("RDB looks OK", r.stdout + r.stderr)

    @unittest.skipUnless(shutil.which("redis-server"), "redis-server is not installed")
    def test_redis_server_loads_it(self):
        port = free_port()
        server = subprocess.Popen(
            ["redis-server", "--port", str(port), "--dir", self.dir, "--save", "", "--appendonly", "no"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        self.addCleanup(lambda: (server.poll() is None and server.kill(), server.wait()))
        deadline = time.time() + 5
        while True:
            try:
                client = Client(port)
                break
            except OSError:
                if time.time() > deadline:
                    raise
                time.sleep(0.05)
        self.addCleanup(client.sock.close)
        for key, value in STRINGS.items():
            self.assertEqual(client(b"GET", key), value)
        pttl = int(client(b"PTTL", b"ttl")[1:])
        self.assertTrue(590_000 < pttl <= 600_000, pttl)


if __name__ == "__main__":
    unittest.main()
