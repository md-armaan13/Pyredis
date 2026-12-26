"""Unit tests for pyredis/resp/commands.py: dispatch, arity, and Redis-style error replies."""

import unittest
from unittest import mock

from pyredis.resp import db
from pyredis.resp.commands import process_command


def run(*args: bytes) -> bytes:
    out = bytearray()
    process_command(list(args), out)
    return bytes(out)


class TestPing(unittest.TestCase):
    def test_ping(self):
        self.assertEqual(run(b"PING"), b"+PONG\r\n")

    def test_ping_with_a_message_echoes_it_as_a_bulk_string(self):
        self.assertEqual(run(b"PING", b"hi"), b"$2\r\nhi\r\n")

    def test_ping_with_two_arguments_is_an_arity_error(self):
        self.assertEqual(run(b"PING", b"a", b"b"), b"-ERR wrong number of arguments for 'ping' command\r\n")


class TestEcho(unittest.TestCase):
    def test_echo(self):
        self.assertEqual(run(b"ECHO", b"hey"), b"$3\r\nhey\r\n")

    def test_echo_replies_with_a_bulk_string_whatever_the_value(self):
        # A bulk string carries its length, so no value can break out of the reply
        for value in (b"", b"hello world", b"a\r\n+OK", bytes(range(256)), "é".encode()):
            with self.subTest(value=value):
                self.assertEqual(run(b"ECHO", value), b"$%d\r\n%s\r\n" % (len(value), value))

    def test_echo_without_an_argument(self):
        self.assertEqual(run(b"ECHO"), b"-ERR wrong number of arguments for 'echo' command\r\n")

    def test_echo_with_two_arguments(self):
        self.assertEqual(run(b"ECHO", b"a", b"b"), b"-ERR wrong number of arguments for 'echo' command\r\n")


class TestDispatch(unittest.TestCase):
    def test_command_names_are_case_insensitive(self):
        for name in (b"echo", b"ECHO", b"EcHo"):
            with self.subTest(name=name):
                self.assertEqual(run(name, b"x"), b"$1\r\nx\r\n")
        for name in (b"ping", b"PING", b"pInG"):
            with self.subTest(name=name):
                self.assertEqual(run(name), b"+PONG\r\n")

    def test_arity_error_names_the_command_in_lowercase(self):
        # The table's name, not the client's spelling
        self.assertEqual(run(b"EcHo"), b"-ERR wrong number of arguments for 'echo' command\r\n")

    def test_empty_command_gets_no_reply(self):
        # *0\r\n: Redis sends nothing back
        self.assertEqual(run(), b"")

    def test_each_command_writes_exactly_one_reply(self):
        for args in ([b"PING"], [b"ECHO", b"x"], [b"ECHO"], [b"FOO"]):
            with self.subTest(args=args):
                reply = run(*args)
                self.assertTrue(reply.endswith(b"\r\n"))
                if not reply.startswith(b"$"):
                    self.assertEqual(reply.count(b"\r\n"), 1, reply)


class TestUnknownCommand(unittest.TestCase):
    def test_unknown_command_with_arguments(self):
        self.assertEqual(
            run(b"FOO", b"a", b"b"),
            b"-ERR unknown command 'FOO', with args beginning with: 'a' 'b' \r\n",
        )

    def test_unknown_command_without_arguments(self):
        # Redis 8.4 adds ", with args beginning with: " even with no arguments; the newest
        # source only adds it when there are some. Either is Redis-compatible
        self.assertIn(
            run(b"FOO"),
            (b"-ERR unknown command 'FOO'\r\n", b"-ERR unknown command 'FOO', with args beginning with: \r\n"),
        )

    def test_name_is_quoted_as_the_client_sent_it(self):
        self.assertTrue(run(b"FoO").startswith(b"-ERR unknown command 'FoO'"))

    def test_bytes_that_are_not_utf8_do_not_crash(self):
        reply = run(b"\xff\xfe", b"\xff")
        self.assertTrue(reply.startswith(b"-ERR unknown command '"), reply)

    def test_a_crlf_in_the_name_cannot_forge_a_second_reply(self):
        # The error quotes client bytes; a \r\n there would end the reply early
        reply = run(b"FO\r\n+OK")
        self.assertTrue(reply.startswith(b"-ERR unknown command"))
        self.assertEqual(reply.count(b"\r\n"), 1, reply)


class TestGetSet(unittest.TestCase):
    def setUp(self):
        db.g_map.clear()

    def test_get_missing_key_is_null(self):
        self.assertEqual(run(b"GET", b"foo"), b"$-1\r\n")

    def test_set_replies_ok_as_a_simple_string(self):
        self.assertEqual(run(b"SET", b"foo", b"bar"), b"+OK\r\n")

    def test_set_then_get(self):
        run(b"SET", b"foo", b"bar")
        self.assertEqual(run(b"GET", b"foo"), b"$3\r\nbar\r\n")

    def test_set_replaces(self):
        run(b"SET", b"foo", b"bar")
        self.assertEqual(run(b"SET", b"foo", b"baz"), b"+OK\r\n")
        self.assertEqual(run(b"GET", b"foo"), b"$3\r\nbaz\r\n")

    def test_empty_value_is_an_empty_string_not_null(self):
        run(b"SET", b"k", b"")
        self.assertEqual(run(b"GET", b"k"), b"$0\r\n\r\n")

    def test_command_names_any_case_keys_exact_case(self):
        run(b"sEt", b"foo", b"bar")
        self.assertEqual(run(b"gEt", b"foo"), b"$3\r\nbar\r\n")
        self.assertEqual(run(b"GET", b"FOO"), b"$-1\r\n")

    def test_values_are_stored_byte_for_byte(self):
        for value in (b"hello world", b"a\r\n+OK", bytes(range(256)), "é".encode()):
            with self.subTest(value=value):
                run(b"SET", b"k", value)
                self.assertEqual(run(b"GET", b"k"), b"$%d\r\n%s\r\n" % (len(value), value))

    def test_set_with_an_unknown_option_is_a_syntax_error_and_stores_nothing(self):
        # Redis checks options before storing: a rejected SET changes no data
        self.assertEqual(run(b"SET", b"new", b"v", b"FOO"), b"-ERR syntax error\r\n")
        self.assertEqual(run(b"GET", b"new"), b"$-1\r\n")
        run(b"SET", b"old", b"v1")
        self.assertEqual(run(b"SET", b"old", b"v2", b"FOO", b"10"), b"-ERR syntax error\r\n")
        self.assertEqual(run(b"GET", b"old"), b"$2\r\nv1\r\n")

    def test_arity_errors(self):
        self.assertEqual(run(b"GET"), b"-ERR wrong number of arguments for 'get' command\r\n")
        self.assertEqual(run(b"GET", b"a", b"b"), b"-ERR wrong number of arguments for 'get' command\r\n")
        self.assertEqual(run(b"SET", b"k"), b"-ERR wrong number of arguments for 'set' command\r\n")
        self.assertEqual(run(b"SET"), b"-ERR wrong number of arguments for 'set' command\r\n")


class TestSetOptions(unittest.TestCase):
    """SET key value [PX ms | EX s]. A fake clock replaces now_ms in resp/db.py, so TTLs are exact."""

    NOW = 5_000_000
    SYNTAX = b"-ERR syntax error\r\n"
    NOT_INT = b"-ERR value is not an integer or out of range\r\n"
    BAD_TIME = b"-ERR invalid expire time in 'set' command\r\n"

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.now = self.NOW
        patcher = mock.patch("pyredis.resp.db.now_ms", side_effect=lambda: self.now)
        patcher.start()
        self.addCleanup(patcher.stop)

    def ttl(self, key):
        node = db.g_map._get_hnode(key)
        return None if node is None or node.heap_idx is None else db.g_heap[node.heap_idx].value - self.now

    def test_px_is_milliseconds(self):
        self.assertEqual(run(b"SET", b"k", b"v", b"PX", b"100"), b"+OK\r\n")
        self.now += 99
        self.assertEqual(run(b"GET", b"k"), b"$1\r\nv\r\n")
        self.now += 1
        self.assertEqual(run(b"GET", b"k"), b"$-1\r\n")

    def test_ex_is_seconds(self):
        run(b"SET", b"k", b"v", b"EX", b"2")
        self.assertEqual(self.ttl(b"k"), 2000)
        self.now += 1999
        self.assertEqual(run(b"GET", b"k"), b"$1\r\nv\r\n")
        self.now += 1
        self.assertEqual(run(b"GET", b"k"), b"$-1\r\n")

    def test_options_are_case_insensitive(self):
        for opt, ttl in ((b"px", 100), (b"pX", 100), (b"Px", 100), (b"ex", 1000), (b"eX", 1000)):
            with self.subTest(opt=opt):
                self.assertEqual(run(b"SET", b"k", b"v", opt, b"100" if ttl == 100 else b"1"), b"+OK\r\n")
                self.assertEqual(self.ttl(b"k"), ttl)

    def test_repeated_option_last_one_wins(self):
        # Redis 8.4: SET k v PX 100 PX 200 is +OK with TTL 200
        run(b"SET", b"k", b"v", b"PX", b"5000", b"PX", b"100")
        self.assertEqual(self.ttl(b"k"), 100)
        run(b"SET", b"k", b"v", b"EX", b"1", b"ex", b"3")
        self.assertEqual(self.ttl(b"k"), 3000)

    def test_plain_set_after_px_makes_the_key_permanent(self):
        run(b"SET", b"k", b"v1", b"PX", b"100")
        run(b"SET", b"k", b"v2")
        self.now += 10_000
        self.assertEqual(run(b"GET", b"k"), b"$2\r\nv2\r\n")

    def test_tester_scenario(self):
        # CodeCrafters: SET PX 100, GET at once, sleep 101 ms, GET
        self.assertEqual(run(b"set", b"apple", b"mango", b"px", b"100"), b"+OK\r\n")
        self.assertEqual(run(b"get", b"apple"), b"$5\r\nmango\r\n")
        self.now += 101
        self.assertEqual(run(b"get", b"apple"), b"$-1\r\n")

    # Errors: each one is Redis 8.4's reply to the same command, and none of them stores anything

    def assert_rejected(self, options, reply):
        run(b"SET", b"k", b"old")                          # an existing key without a TTL
        self.assertEqual(run(b"SET", b"k", b"new", *options), reply)
        self.assertEqual(run(b"GET", b"k"), b"$3\r\nold\r\n", "a rejected SET changed the value")
        self.assertIsNone(self.ttl(b"k"), "a rejected SET gave the key a TTL")
        self.assertEqual(run(b"SET", b"fresh", b"v", *options), reply)
        self.assertEqual(run(b"GET", b"fresh"), b"$-1\r\n", "a rejected SET stored a new key")

    def test_syntax_errors(self):
        for options in ([b"PX"], [b"EX"], [b"FOO"], [b"PX", b"100", b"FOO"], [b"PX", b"100", b"EX", b"1"],
                        [b"EX", b"1", b"PX", b"100"], [b"NX"], [b"KEEPTTL"]):
            with self.subTest(options=options):
                self.assert_rejected(options, self.SYNTAX)

    def test_syntax_is_checked_before_the_number(self):
        self.assert_rejected([b"PX", b"abc", b"FOO"], self.SYNTAX)

    def test_not_an_integer(self):
        for raw in (b"abc", b"1.5", b"+100", b" 100", b"100 ", b"1_0", b"007", b"99999999999999999999"):
            with self.subTest(raw=raw):
                self.assert_rejected([b"PX", raw], self.NOT_INT)

    def test_px_followed_by_another_option_word_takes_it_as_the_number(self):
        self.assert_rejected([b"PX", b"EX"], self.NOT_INT)

    def test_invalid_expire_time(self):
        for options in ([b"PX", b"0"], [b"PX", b"-5"], [b"EX", b"0"], [b"EX", b"-1"],
                        [b"EX", b"9223372036854775807"], [b"EX", b"%d" % ((2**63 - 1) // 1000 + 1)]):
            with self.subTest(options=options):
                self.assert_rejected(options, self.BAD_TIME)

    def test_largest_ex_that_still_fits(self):
        self.assertEqual(run(b"SET", b"k", b"v", b"EX", b"%d" % ((2**63 - 1) // 1000)), b"+OK\r\n")


if __name__ == "__main__":
    unittest.main()
