"""Unit tests for pyredis/binary/commands.py: GET/SET/DEL against the keyspace."""

import unittest
from unittest import mock

from pyredis.binary import commands, db
from pyredis.binary import protocol
from pyredis.binary.protocol import ERR_ARG, ERR_TYPE
from pyredis.datastructures.zset import ZSet
from tests.binary.helpers import BAD_REQ, NIL, OK, UNKNOWN, decode, quiet, req_payload

EXPECT_FLOAT = ("err", ERR_ARG, b"expect float")
EXPECT_ZSET = ("err", ERR_TYPE, b"expect zset")
EXPECT_STRING = ("err", ERR_TYPE, b"expect string")
EXPECT_INT = ("err", ERR_ARG, b"expect int")


class TestProcessCommand(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()

    def run_payload(self, payload: bytes) -> tuple:
        out = bytearray()
        quiet(commands.process_command, quiet(protocol.parse_req, payload), out)
        return decode(out)

    def run_cmd(self, *args):
        return self.run_payload(req_payload(*args))

    def test_set_then_get(self):
        self.assertEqual(self.run_cmd(b"set", b"k", b"v"), OK)
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b"v"))

    def test_set_overwrites(self):
        self.run_cmd(b"set", b"k", b"v1")
        self.run_cmd(b"set", b"k", b"v2")
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b"v2"))

    def test_get_missing_key(self):
        self.assertEqual(self.run_cmd(b"get", b"nope"), NIL)

    def test_empty_value_is_not_missing(self):
        self.run_cmd(b"set", b"k", b"")
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b""))

    def test_del_existing_key(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"del", b"k"), ("int", 1))
        self.assertEqual(self.run_cmd(b"get", b"k"), NIL)

    def test_del_missing_key_returns_zero(self):
        self.assertEqual(self.run_cmd(b"del", b"nope"), ("int", 0))

    def test_del_twice_returns_one_then_zero(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"del", b"k"), ("int", 1))
        self.assertEqual(self.run_cmd(b"del", b"k"), ("int", 0))

    def test_command_name_case_insensitive(self):
        self.run_cmd(b"SET", b"k", b"v")
        self.assertEqual(self.run_cmd(b"GeT", b"k"), ("str", b"v"))

    def test_keys_are_case_sensitive(self):
        self.run_cmd(b"set", b"K", b"v")
        self.assertEqual(self.run_cmd(b"get", b"k"), NIL)

    def test_unknown_command(self):
        self.assertEqual(self.run_cmd(b"foo"), UNKNOWN)

    def test_wrong_arg_count(self):
        for args in [
            (b"get",),
            (b"get", b"a", b"b"),
            (b"set", b"k"),
            (b"set", b"k", b"v", b"x"),
            (b"del",),
            (b"del", b"a", b"b"),
            (b"keys", b"x"),
        ]:
            with self.subTest(args=args):
                self.assertEqual(self.run_cmd(*args), UNKNOWN)

    def test_zero_args_is_bad_request(self):
        self.assertEqual(self.run_cmd(), BAD_REQ)

    def test_malformed_payload_is_bad_request(self):
        self.assertEqual(self.run_payload(b"Hello, server!"), BAD_REQ)


class TestKeys(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()

    def run_cmd(self, *args):
        out = bytearray()
        quiet(commands.process_command, list(args), out)
        return decode(out)

    def keys(self) -> list[bytes]:
        # KEYS has no order, so return the keys sorted
        reply = self.run_cmd(b"keys")
        self.assertEqual(reply[0], "arr")
        return sorted(item[1] for item in reply[1])

    def test_empty_db(self):
        self.assertEqual(self.run_cmd(b"keys"), ("arr", []))

    def test_every_element_is_a_string(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"keys"), ("arr", [("str", b"k")]))

    def test_lists_every_key(self):
        for k in (b"a", b"b", b"c"):
            self.run_cmd(b"set", k, b"v")
        self.assertEqual(self.keys(), [b"a", b"b", b"c"])

    def test_update_does_not_duplicate(self):
        self.run_cmd(b"set", b"k", b"v1")
        self.run_cmd(b"set", b"k", b"v2")
        self.assertEqual(self.keys(), [b"k"])

    def test_deleted_key_is_gone(self):
        self.run_cmd(b"set", b"a", b"v")
        self.run_cmd(b"set", b"b", b"v")
        self.run_cmd(b"del", b"a")
        self.assertEqual(self.keys(), [b"b"])

    def test_binary_keys(self):
        key = b"\x00\xff key"
        self.run_cmd(b"set", key, b"v")
        self.assertEqual(self.keys(), [key])

    def test_mid_resize_lists_both_tables(self):
        # Keep inserting until a resize is in progress, so keys sit in both tables
        expected = []
        while db.g_map.ht2 is None:
            key = b"k%d" % len(expected)
            self.run_cmd(b"set", key, b"v")
            expected.append(key)
        self.assertGreater(db.g_map.ht2.size, 0)
        self.assertEqual(self.keys(), sorted(expected))
        self.assertEqual(len(self.keys()), db.g_map.size())


class TestSortedSetCommands(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()

    def run_cmd(self, *args):
        out = bytearray()
        quiet(commands.process_command, list(args), out)
        return decode(out)

    def zset(self, key: bytes) -> ZSet:
        value = db.db_get(key)
        self.assertIsInstance(value, ZSet)
        return value

    # ZADD

    def test_zadd_creates_the_key(self):
        self.assertEqual(self.run_cmd(b"zadd", b"exam", b"50", b"alice"), ("int", 1))
        self.assertEqual(self.zset(b"exam").lookup(b"alice").score, 50.0)

    def test_zadd_new_member_vs_update(self):
        self.run_cmd(b"zadd", b"exam", b"50", b"alice")
        self.assertEqual(self.run_cmd(b"zadd", b"exam", b"30", b"bob"), ("int", 1))
        self.assertEqual(self.run_cmd(b"zadd", b"exam", b"90", b"alice"), ("int", 0))
        self.assertEqual(self.run_cmd(b"zadd", b"exam", b"90", b"alice"), ("int", 0))
        self.assertEqual(self.run_cmd(b"zscore", b"exam", b"alice"), ("dbl", 90.0))
        self.assertEqual(self.zset(b"exam").size(), 2)

    def test_zadd_score_formats(self):
        for text, value in [
            (b"3.75", 3.75),
            (b"-12", -12.0),
            (b"1e3", 1000.0),
            (b"inf", float("inf")),
            (b"-inf", float("-inf")),
        ]:
            with self.subTest(score=text):
                self.run_cmd(b"zadd", b"exam", text, b"m")
                self.assertEqual(self.run_cmd(b"zscore", b"exam", b"m"), ("dbl", value))

    def test_zadd_bad_score(self):
        for text in (b"abc", b"", b"nan", b"NaN"):
            with self.subTest(score=text):
                self.assertEqual(self.run_cmd(b"zadd", b"exam", text, b"m"), EXPECT_FLOAT)
        self.assertIsNone(db.db_get(b"exam"))  # no empty set left behind

    def test_zadd_on_string_key(self):
        self.run_cmd(b"set", b"city", b"delhi")
        self.assertEqual(self.run_cmd(b"zadd", b"city", b"1", b"x"), EXPECT_ZSET)
        self.assertEqual(self.run_cmd(b"get", b"city"), ("str", b"delhi"))

    def test_zadd_on_empty_string_key(self):
        self.run_cmd(b"set", b"k", b"")
        self.assertEqual(self.run_cmd(b"zadd", b"k", b"1", b"x"), EXPECT_ZSET)
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b""))

    # ZSCORE

    def test_zscore(self):
        self.run_cmd(b"zadd", b"exam", b"50", b"alice")
        self.assertEqual(self.run_cmd(b"zscore", b"exam", b"alice"), ("dbl", 50.0))
        self.assertEqual(self.run_cmd(b"zscore", b"exam", b"nobody"), NIL)
        self.assertEqual(self.run_cmd(b"zscore", b"missing", b"alice"), NIL)

    def test_zscore_on_string_key(self):
        self.run_cmd(b"set", b"city", b"delhi")
        self.assertEqual(self.run_cmd(b"zscore", b"city", b"x"), EXPECT_ZSET)

    # ZREM

    def test_zrem(self):
        self.run_cmd(b"zadd", b"exam", b"50", b"alice")
        self.run_cmd(b"zadd", b"exam", b"30", b"bob")
        self.assertEqual(self.run_cmd(b"zrem", b"exam", b"bob"), ("int", 1))
        self.assertEqual(self.run_cmd(b"zrem", b"exam", b"bob"), ("int", 0))
        self.assertEqual(self.run_cmd(b"zrem", b"exam", b"nobody"), ("int", 0))
        self.assertEqual(self.run_cmd(b"zrem", b"missing", b"x"), ("int", 0))
        self.assertEqual(self.run_cmd(b"zscore", b"exam", b"bob"), NIL)

    def test_zrem_last_member_deletes_the_key(self):
        self.run_cmd(b"zadd", b"exam", b"50", b"alice")
        self.run_cmd(b"zrem", b"exam", b"alice")
        self.assertIsNone(db.db_get(b"exam"))
        self.assertEqual(self.run_cmd(b"keys"), ("arr", []))
        self.assertEqual(self.run_cmd(b"zadd", b"exam", b"1", b"new"), ("int", 1))

    def test_zrem_on_string_key(self):
        self.run_cmd(b"set", b"city", b"delhi")
        self.assertEqual(self.run_cmd(b"zrem", b"city", b"x"), EXPECT_ZSET)
        self.assertEqual(self.run_cmd(b"get", b"city"), ("str", b"delhi"))

    # Sorted-set keys and the string commands

    def test_get_on_sorted_set_key(self):
        self.run_cmd(b"zadd", b"exam", b"50", b"alice")
        self.assertEqual(self.run_cmd(b"get", b"exam"), EXPECT_STRING)

    def test_set_replaces_sorted_set(self):
        self.run_cmd(b"zadd", b"exam", b"50", b"alice")
        self.assertEqual(self.run_cmd(b"set", b"exam", b"v"), OK)
        self.assertEqual(self.run_cmd(b"get", b"exam"), ("str", b"v"))
        self.assertEqual(self.run_cmd(b"zscore", b"exam", b"alice"), EXPECT_ZSET)

    def test_del_and_keys_include_sorted_sets(self):
        self.run_cmd(b"zadd", b"exam", b"50", b"alice")
        self.assertEqual(self.run_cmd(b"keys"), ("arr", [("str", b"exam")]))
        self.assertEqual(self.run_cmd(b"del", b"exam"), ("int", 1))
        self.assertEqual(self.run_cmd(b"zscore", b"exam", b"alice"), NIL)

    # ZQUERY

    def fill_board(self):
        for name, score in [(b"amy", b"10"), (b"ben", b"20"), (b"cat", b"30"), (b"dan", b"40"),
                            (b"eve", b"50"), (b"fay", b"60"), (b"gus", b"70")]:
            self.run_cmd(b"zadd", b"board", score, name)

    def test_zquery_reply_is_name_score_pairs(self):
        self.fill_board()
        self.assertEqual(
            self.run_cmd(b"zquery", b"board", b"40", b"", b"1", b"2"),
            ("arr", [("str", b"eve"), ("dbl", 50.0), ("str", b"fay"), ("dbl", 60.0)]),
        )

    def test_zquery_examples(self):
        self.fill_board()
        for args, expected in [
            ((b"40", b"", b"0", b"3"), [b"dan", b"eve", b"fay"]),
            ((b"40", b"", b"-2", b"3"), [b"ben", b"cat", b"dan"]),
            ((b"45", b"", b"0", b"10"), [b"eve", b"fay", b"gus"]),
            ((b"-inf", b"", b"3", b"3"), [b"dan", b"eve", b"fay"]),
            ((b"40", b"dan", b"1", b"10"), [b"eve", b"fay", b"gus"]),
            ((b"100", b"", b"0", b"5"), []),
            ((b"40", b"", b"0", b"0"), []),
        ]:
            with self.subTest(args=args):
                kind, items = self.run_cmd(b"zquery", b"board", *args)
                self.assertEqual(kind, "arr")
                self.assertEqual([item[1] for item in items[::2]], expected)

    def test_zquery_missing_key(self):
        self.assertEqual(self.run_cmd(b"zquery", b"missing", b"0", b"", b"0", b"5"), ("arr", []))

    def test_zquery_on_string_key(self):
        self.run_cmd(b"set", b"city", b"delhi")
        self.assertEqual(self.run_cmd(b"zquery", b"city", b"0", b"", b"0", b"5"), EXPECT_ZSET)

    def test_zquery_bad_arguments(self):
        self.fill_board()
        for args, expected in [
            ((b"abc", b"", b"0", b"3"), EXPECT_FLOAT),
            ((b"nan", b"", b"0", b"3"), EXPECT_FLOAT),
            ((b"40", b"", b"x", b"3"), EXPECT_INT),
            ((b"40", b"", b"1.5", b"3"), EXPECT_INT),
            ((b"40", b"", b"0", b"many"), EXPECT_INT),
        ]:
            with self.subTest(args=args):
                self.assertEqual(self.run_cmd(b"zquery", b"board", *args), expected)

    def test_wrong_arg_count(self):
        for args in [
            (b"zquery", b"board", b"0", b"", b"0"),
            (b"zquery", b"board", b"0", b"", b"0", b"5", b"extra"),
            (b"zadd", b"exam", b"1"),
            (b"zadd", b"exam", b"1", b"a", b"extra"),
            (b"zscore", b"exam"),
            (b"zscore", b"exam", b"a", b"extra"),
            (b"zrem", b"exam"),
            (b"zrem", b"exam", b"a", b"extra"),
        ]:
            with self.subTest(args=args):
                self.assertEqual(self.run_cmd(*args), UNKNOWN)


if __name__ == "__main__":
    unittest.main()


class TestExpireCommands(unittest.TestCase):
    """PEXPIRE key ms (lesson 13.9)."""

    NOW = 1_000_000

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        patcher = mock.patch("pyredis.binary.db.now_ms", return_value=self.NOW)
        patcher.start()
        self.addCleanup(patcher.stop)

    def run_cmd(self, *args):
        out = bytearray()
        quiet(commands.process_command, list(args), out)
        return decode(out)

    def deadline(self, key: bytes):
        node = db.db_lookup_node(key)
        return None if node.heap_idx is None else db.g_heap[node.heap_idx].value

    def test_missing_key_replies_0(self):
        self.assertEqual(self.run_cmd(b"pexpire", b"nope", b"100"), ("int", 0))
        self.assertEqual(db.g_heap, [])
        self.assertIsNone(db.db_lookup_node(b"nope"))  # PEXPIRE never creates a key

    def test_sets_a_ttl(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"pexpire", b"k", b"1500"), ("int", 1))
        self.assertEqual(self.deadline(b"k"), self.NOW + 1500)

    def test_changes_an_existing_ttl(self):
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"1500")
        self.assertEqual(self.run_cmd(b"pexpire", b"k", b"90"), ("int", 1))
        self.assertEqual(self.deadline(b"k"), self.NOW + 90)
        self.assertEqual(len(db.g_heap), 1)

    def test_negative_removes_the_ttl(self):
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"1500")
        self.assertEqual(self.run_cmd(b"pexpire", b"k", b"-1"), ("int", 1))
        self.assertIsNone(self.deadline(b"k"))
        self.assertEqual(db.g_heap, [])
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b"v"))  # the key itself stays

    def test_zero_is_due_now(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"pexpire", b"k", b"0"), ("int", 1))
        self.assertEqual(self.deadline(b"k"), self.NOW)

    def test_works_on_a_sorted_set_key(self):
        self.run_cmd(b"zadd", b"z", b"1", b"m")
        self.assertEqual(self.run_cmd(b"pexpire", b"z", b"700"), ("int", 1))
        self.assertEqual(self.deadline(b"z"), self.NOW + 700)

    def test_not_an_integer(self):
        self.run_cmd(b"set", b"k", b"v")
        for text in (b"abc", b"1.5", b"", b"0x10"):
            with self.subTest(ttl=text):
                reply = self.run_cmd(b"pexpire", b"k", text)
                self.assertEqual(reply[:2], ("err", ERR_ARG))
        self.assertIsNone(self.deadline(b"k"))

    def test_int64_range(self):
        # Python ints never overflow, but replies are packed as int64 ("<q") and
        # the book's str2int only accepts int64, so values outside it are errors
        self.run_cmd(b"set", b"k", b"v")
        for text in (b"9223372036854775808", b"-9223372036854775809", b"99999999999999999999"):
            with self.subTest(ttl=text):
                reply = self.run_cmd(b"pexpire", b"k", text)
                self.assertEqual(reply[:2], ("err", ERR_ARG))
        self.assertIsNone(self.deadline(b"k"))
        self.assertEqual(self.run_cmd(b"pexpire", b"k", b"9223372036854775807"), ("int", 1))

    def test_wrong_number_of_arguments(self):
        self.assertEqual(self.run_cmd(b"pexpire", b"k"), UNKNOWN)
        self.assertEqual(self.run_cmd(b"pexpire", b"k", b"1", b"2"), UNKNOWN)


class TestPttlCommand(unittest.TestCase):
    """PTTL key (lesson 13.9): -2 no key, -1 no TTL, else ms left, never below 0."""

    NOW = 1_000_000

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        # Freeze the clock wherever the code reads it (db.py today; commands.py
        # too if PTTL ever reads the time there and passes it down)
        self.clocks = []
        for target in ("pyredis.binary.db.now_ms", "pyredis.binary.commands.now_ms"):
            patcher = mock.patch(target, return_value=self.NOW, create=True)
            self.clocks.append(patcher.start())
            self.addCleanup(patcher.stop)

    def set_now(self, now: int):
        for clock in self.clocks:
            clock.return_value = now

    def run_cmd(self, *args):
        out = bytearray()
        quiet(commands.process_command, list(args), out)
        return decode(out)

    def test_missing_key_is_minus_2(self):
        self.assertEqual(self.run_cmd(b"pttl", b"nope"), ("int", -2))

    def test_key_without_a_ttl_is_minus_1(self):
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"pttl", b"k"), ("int", -1))

    def test_reports_the_ttl_just_set(self):
        # A single key's timer sits at heap index 0: `if not heap_idx` would call it -1
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"5000")
        self.assertEqual(self.run_cmd(b"pttl", b"k"), ("int", 5000))

    def test_counts_down(self):
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"5000")
        self.set_now(self.NOW + 2500)
        self.assertEqual(self.run_cmd(b"pttl", b"k"), ("int", 2500))

    def test_deadline_reached_is_0(self):
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"5000")
        self.set_now(self.NOW + 5000)
        self.assertEqual(self.run_cmd(b"pttl", b"k"), ("int", 0))

    def test_overdue_but_not_yet_removed_is_clamped_to_0(self):
        # Unclamped this would be -1 or -2, which mean "no TTL" and "no key"
        self.run_cmd(b"set", b"a", b"v")
        self.run_cmd(b"set", b"b", b"v")
        self.run_cmd(b"pexpire", b"a", b"5000")
        self.run_cmd(b"pexpire", b"b", b"5000")
        for late in (1, 2, 10_000):
            with self.subTest(ms_past_deadline=late):
                self.set_now(self.NOW + 5000 + late)
                self.assertEqual(self.run_cmd(b"pttl", b"a"), ("int", 0))
                self.assertEqual(self.run_cmd(b"pttl", b"b"), ("int", 0))

    def test_is_read_only(self):
        # PTTL on an overdue key reports it; removing it is process_timers' job
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"5000")
        self.set_now(self.NOW + 9000)
        self.run_cmd(b"pttl", b"k")
        self.assertEqual(len(db.g_heap), 1)
        self.assertEqual(db.g_heap[0].value, self.NOW + 5000)
        self.assertEqual(self.run_cmd(b"get", b"k"), ("str", b"v"))

    def test_after_the_ttl_is_removed(self):
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"5000")
        self.run_cmd(b"pexpire", b"k", b"-1")
        self.assertEqual(self.run_cmd(b"pttl", b"k"), ("int", -1))

    def test_after_del_and_after_del_then_set(self):
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"5000")
        self.run_cmd(b"del", b"k")
        self.assertEqual(self.run_cmd(b"pttl", b"k"), ("int", -2))
        self.run_cmd(b"set", b"k", b"v")
        self.assertEqual(self.run_cmd(b"pttl", b"k"), ("int", -1))

    def test_each_key_reports_its_own_ttl(self):
        for key, ttl in ((b"a", b"900"), (b"b", b"100"), (b"c", b"500")):
            self.run_cmd(b"set", key, b"v")
            self.run_cmd(b"pexpire", key, ttl)
        self.assertEqual(self.run_cmd(b"pttl", b"a"), ("int", 900))
        self.assertEqual(self.run_cmd(b"pttl", b"b"), ("int", 100))
        self.assertEqual(self.run_cmd(b"pttl", b"c"), ("int", 500))

    def test_sorted_set_key(self):
        self.run_cmd(b"zadd", b"z", b"1", b"m")
        self.assertEqual(self.run_cmd(b"pttl", b"z"), ("int", -1))
        self.run_cmd(b"pexpire", b"z", b"700")
        self.assertEqual(self.run_cmd(b"pttl", b"z"), ("int", 700))

    def test_corrupted_heap_idx_fails_loudly(self):
        # A heap_idx past the end of the heap can only come from a bug elsewhere.
        # PTTL must not cover it with a plausible -1 ("no TTL"); raising is fine,
        # since process_read_buffer logs it and replies "internal error"
        self.run_cmd(b"set", b"k", b"v")
        self.run_cmd(b"pexpire", b"k", b"5000")
        db.db_lookup_node(b"k").heap_idx = 99
        out = bytearray()
        try:
            commands.process_command([b"pttl", b"k"], out)
        except Exception:
            return
        self.assertEqual(decode(out)[0], "err", "a broken heap_idx was answered as if nothing was wrong")

    def test_wrong_number_of_arguments(self):
        self.assertEqual(self.run_cmd(b"pttl"), UNKNOWN)
        self.assertEqual(self.run_cmd(b"pttl", b"a", b"b"), UNKNOWN)
