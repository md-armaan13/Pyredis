"""Unit tests for pyredis/resp/commands.py: dispatch, arity, and Redis-style error replies."""

import unittest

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
        self.assertEqual(run(b"SET", b"old", b"v2", b"EX", b"10"), b"-ERR syntax error\r\n")
        self.assertEqual(run(b"GET", b"old"), b"$2\r\nv1\r\n")

    def test_arity_errors(self):
        self.assertEqual(run(b"GET"), b"-ERR wrong number of arguments for 'get' command\r\n")
        self.assertEqual(run(b"GET", b"a", b"b"), b"-ERR wrong number of arguments for 'get' command\r\n")
        self.assertEqual(run(b"SET", b"k"), b"-ERR wrong number of arguments for 'set' command\r\n")
        self.assertEqual(run(b"SET"), b"-ERR wrong number of arguments for 'set' command\r\n")


if __name__ == "__main__":
    unittest.main()
