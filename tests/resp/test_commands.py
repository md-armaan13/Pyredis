"""Unit tests for pyredis/resp/commands/: dispatch, arity, Redis-style error replies, and the handlers."""

import copy
import inspect
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

from pyredis.resp import db, rdb
from pyredis.resp.client import (
    REPL_ONLINE,
    REPL_SEND_BULK,
    REPL_WAIT_BGSAVE_END,
    REPL_WAIT_BGSAVE_START,
    Client,
)
from pyredis.resp.commands import handlers, process_command
from pyredis.resp.commands.errors import NOT_AN_INTEGER, CommandError, int_arg
from pyredis.resp.commands.handlers import _config_get
from pyredis.resp.commands.table import COMMANDS
from pyredis.resp.protocol import try_parse
from pyredis.resp.state import server_state
from tests.helpers import ROOT
from tests.resp.helpers import fresh_server_state


def new_client(test: unittest.TestCase, *args: bytes) -> Client:
    # A real Client, so a handler that sets a wrong attribute name fails here as it would in the
    # server. Its socket is never connected; the handlers don't touch it
    sock = socket.socket()
    test.addCleanup(sock.close)
    c = Client(sock)
    c.argv = list(args)
    return c


def run(*args: bytes) -> bytes:
    # One request from a fresh client, as from one that sends one command and leaves
    with socket.socket() as sock:
        c = Client(sock)
        c.argv = list(args)
        process_command(c)
    return bytes(c.reply)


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

    def test_the_handler_gets_the_client_that_sent_the_request(self):
        # Redis's handlers take client *c: REPLCONF and PSYNC record what they learn on it
        seen = []
        command = COMMANDS[b"ping"]._replace(handler=lambda c: seen.append((c, list(c.argv))))
        c = new_client(self, b"PING")
        with mock.patch.dict(COMMANDS, {b"ping": command}):
            process_command(c)
        self.assertEqual(len(seen), 1)
        self.assertIs(seen[0][0], c)
        self.assertEqual(seen[0][1], [b"PING"])

    def test_the_reply_goes_to_the_clients_own_buffer(self):
        c = new_client(self, b"ECHO", b"hi")
        process_command(c)
        self.assertEqual(bytes(c.reply), b"$2\r\nhi\r\n")
        self.assertEqual(c.wbuf, b"")  # the read loop moves it to wbuf, not the command

    def test_each_command_writes_exactly_one_reply(self):
        for args in ([b"PING"], [b"ECHO", b"x"], [b"ECHO"], [b"FOO"]):
            with self.subTest(args=args):
                reply = run(*args)
                self.assertTrue(reply.endswith(b"\r\n"))
                if not reply.startswith(b"$"):
                    self.assertEqual(reply.count(b"\r\n"), 1, reply)


class TestCommandError(unittest.TestCase):
    """A refusal is raised, not written: process_command turns a CommandError into the request's
    only reply, so no handler can answer twice or leave half a reply behind."""

    def run_handler(self, handler) -> bytes:
        command = COMMANDS[b"ping"]._replace(handler=handler)
        c = new_client(self, b"PING")
        with mock.patch.dict(COMMANDS, {b"ping": command}):
            process_command(c)
        return bytes(c.reply)

    def test_the_error_is_the_only_reply(self):
        def refuse(c):
            raise CommandError("ERR nope")

        self.assertEqual(self.run_handler(refuse), b"-ERR nope\r\n")

    def test_it_replaces_whatever_the_command_had_written(self):
        def half_then_refuse(c):
            c.add_reply_array_len(2)
            c.add_reply_bulk(b"first")
            raise CommandError("ERR changed my mind")

        self.assertEqual(self.run_handler(half_then_refuse), b"-ERR changed my mind\r\n")

    def test_the_message_cannot_forge_a_second_reply(self):
        def refuse(c):
            raise CommandError("ERR a\r\n+OK")

        self.assertEqual(self.run_handler(refuse), b"-ERR a  +OK\r\n")

    def test_other_exceptions_are_not_swallowed(self):
        # The read loop answers those with "-ERR internal error" (test_networking)
        def crash(c):
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            self.run_handler(crash)

    def test_no_handler_writes_an_error_reply_itself(self):
        # The rule that makes "exactly one reply" hold: handlers raise, dispatch writes
        self.assertNotIn("add_reply_error", inspect.getsource(handlers))


class TestIntArg(unittest.TestCase):
    """int_arg: Redis's getLongLongFromObjectOrReply. A strict int64 or CommandError."""

    def test_accepts_strict_int64(self):
        for word, n in [(b"0", 0), (b"-1", -1), (b"42", 42), (b"9223372036854775807", 2**63 - 1),
                        (b"-9223372036854775808", -(2**63))]:
            with self.subTest(word=word):
                self.assertEqual(int_arg(word), n)

    def test_refuses_anything_else_with_redis_message(self):
        for word in (b"", b"abc", b"+1", b"007", b"-0", b" 1", b"1 ", b"1_000", b"1.5", b"9223372036854775808"):
            with self.subTest(word=word):
                with self.assertRaises(CommandError) as cm:
                    int_arg(word)
                self.assertEqual(str(cm.exception), NOT_AN_INTEGER)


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


class TestConfigGet(unittest.TestCase):
    """CONFIG GET <name> [<name> ...]: a flat array of name, value pairs. Expected replies
    were recorded from redis-server 8.4."""

    def setUp(self):
        fresh_server_state(self, dir=b"/tmp/redis-files", dbfilename=b"dump.rdb")

    def get(self, *names: bytes) -> bytes:
        c = new_client(self, b"CONFIG", b"GET", *names)
        _config_get(c)
        return bytes(c.reply)

    def test_dir(self):
        self.assertEqual(self.get(b"dir"), b"*2\r\n$3\r\ndir\r\n$16\r\n/tmp/redis-files\r\n")

    def test_dbfilename(self):
        self.assertEqual(self.get(b"dbfilename"), b"*2\r\n$10\r\ndbfilename\r\n$8\r\ndump.rdb\r\n")

    def test_unknown_name_is_an_empty_array_not_an_error(self):
        self.assertEqual(self.get(b"nothing"), b"*0\r\n")

    def test_names_are_case_insensitive_and_echoed_as_sent(self):
        self.assertEqual(self.get(b"DbFileName"), b"*2\r\n$10\r\nDbFileName\r\n$8\r\ndump.rdb\r\n")

    def test_a_name_asked_twice_is_counted_once_and_the_first_spelling_wins(self):
        self.assertEqual(self.get(b"dir", b"dir"), self.get(b"dir"))
        self.assertEqual(self.get(b"DIR", b"dir"), b"*2\r\n$3\r\nDIR\r\n$16\r\n/tmp/redis-files\r\n")

    def test_several_names_in_the_order_asked_unknown_ones_skipped(self):
        # Redis's order follows its hash table; clients can't rely on it, so request order is fine
        self.assertEqual(
            self.get(b"dbfilename", b"nothing", b"dir"),
            b"*4\r\n$10\r\ndbfilename\r\n$8\r\ndump.rdb\r\n$3\r\ndir\r\n$16\r\n/tmp/redis-files\r\n",
        )

    def test_the_header_counts_every_element(self):
        # The reply is an array of bulk strings, the same shape as a request, so try_parse can
        # check it: a header that doesn't match the elements leaves bytes over (or waits for more)
        for names in [(b"dir",), (b"dir", b"dbfilename"), (b"DIR", b"x", b"dir", b"DbFileName"), ()]:
            with self.subTest(names=names):
                reply = self.get(*names)
                parsed = try_parse(bytearray(reply))
                self.assertIsNotNone(parsed, "the header promises more elements than were written")
                self.assertEqual(parsed[1], len(reply), "bytes left over after the array")

    def test_values_are_bulk_strings_whatever_their_bytes(self):
        # A path may hold spaces, CR/LF or bytes that aren't UTF-8; a simple string would break
        path = b"/tmp/a b\r\n+OK\xe9"
        server_state.dir = path
        self.assertEqual(self.get(b"dir"), b"*2\r\n$3\r\ndir\r\n$%d\r\n%s\r\n" % (len(path), path))

    def test_reading_does_not_change_the_config(self):
        before = copy.deepcopy(vars(server_state))
        self.get(b"DIR", b"nothing", b"DbFileName")
        self.assertEqual(vars(server_state), before)

    def test_save_is_shown_from_the_save_points_tidied(self):
        # One source: CONFIG GET save is made from server_state.save_params when asked
        for pairs, text in [([(3600, 1), (300, 100), (60, 10000)], b"3600 1 300 100 60 10000"),
                            ([(60, 1), (300, 10)], b"60 1 300 10"), ([], b"")]:
            with self.subTest(pairs=pairs):
                server_state.save_params = pairs
                self.assertEqual(self.get(b"save"), b"*2\r\n$4\r\nsave\r\n$%d\r\n%s\r\n" % (len(text), text))

    def test_a_value_is_read_when_asked_not_when_imported(self):
        server_state.dbfilename = b"later.rdb"
        self.assertEqual(self.get(b"dbfilename"), b"*2\r\n$10\r\ndbfilename\r\n$9\r\nlater.rdb\r\n")


class TestConfigDispatch(unittest.TestCase):
    """CONFIG is a container: process_command goes one level down to its subcommand, as Redis's
    lookupCommand does. Expected replies were recorded from redis-server 8.4."""

    def setUp(self):
        fresh_server_state(self, dir=b"/tmp/redis-files", dbfilename=b"dump.rdb")

    def test_config_get_reaches_its_handler(self):
        self.assertEqual(run(b"CONFIG", b"GET", b"dir"), b"*2\r\n$3\r\ndir\r\n$16\r\n/tmp/redis-files\r\n")

    def test_command_and_subcommand_are_case_insensitive(self):
        for words in [(b"config", b"get"), (b"Config", b"Get"), (b"CONFIG", b"gEt")]:
            with self.subTest(words=words):
                self.assertEqual(run(*words, b"dbfilename"), b"*2\r\n$10\r\ndbfilename\r\n$8\r\ndump.rdb\r\n")

    def test_container_alone_is_its_own_arity_error(self):
        self.assertEqual(run(b"config"), b"-ERR wrong number of arguments for 'config' command\r\n")

    def test_subcommand_arity_error_uses_the_full_name_from_the_table(self):
        # Lowercase "config|get" however the client typed it
        for words in [(b"CONFIG", b"GET"), (b"CONFIG", b"Get"), (b"config", b"get")]:
            with self.subTest(words=words):
                self.assertEqual(run(*words), b"-ERR wrong number of arguments for 'config|get' command\r\n")

    def test_unknown_subcommand_quotes_the_word_as_sent(self):
        self.assertEqual(run(b"config", b"foo"), b"-ERR unknown subcommand 'foo'. Try CONFIG HELP.\r\n")
        self.assertEqual(run(b"Config", b"FOO", b"bar"), b"-ERR unknown subcommand 'FOO'. Try CONFIG HELP.\r\n")

    def test_unknown_subcommand_is_cut_to_128_bytes(self):
        self.assertEqual(run(b"CONFIG", b"x" * 200), b"-ERR unknown subcommand '" + b"x" * 128 + b"'. Try CONFIG HELP.\r\n")

    def test_unknown_subcommand_newlines_become_spaces(self):
        self.assertEqual(run(b"CONFIG", b"a\r\nb"), b"-ERR unknown subcommand 'a  b'. Try CONFIG HELP.\r\n")

    def test_words_after_an_ordinary_command_are_not_subcommands(self):
        # Only a container looks one level down: GET's argument is a key, even one named "get"
        db.g_map.clear()
        db.g_heap.clear()
        self.assertEqual(run(b"GET", b"get"), b"$-1\r\n")


class TestTable(unittest.TestCase):
    """The table is data, so a typo in it is a bug no handler test would point at."""

    def entries(self):
        for key, command in COMMANDS.items():
            yield key.decode(), command
            for sub_key, sub in (command.subcommands or {}).items():
                yield f"{key.decode()}|{sub_key.decode()}", sub

    def test_names_are_lowercase_and_match_their_keys(self):
        # The name goes into arity errors; the key is what a lowercased request is looked up by
        for full_name, command in self.entries():
            with self.subTest(command=full_name):
                self.assertEqual(command.name, full_name)
                self.assertEqual(command.name, command.name.lower())

    def test_every_entry_has_a_handler_or_subcommands(self):
        for full_name, command in self.entries():
            with self.subTest(command=full_name):
                if command.subcommands is None:
                    self.assertTrue(callable(command.handler))
                else:
                    # A container: its own handler is never called, and its arity demands a subcommand
                    self.assertIsNone(command.handler)
                    self.assertEqual(command.arity, -2)
                self.assertNotEqual(command.arity, 0, "arity 0 matches no request")

    def test_arities_match_redis(self):
        # From COMMAND INFO on redis-server 8.4
        expected = {
            "ping": -1, "echo": 2, "get": 2, "set": -3, "keys": 2, "save": 1, "lastsave": 1, "bgsave": -1, "info": -1, "replconf": -1,
            "psync": -3, "wait": 3, "config": -2, "config|get": -3,
        }
        self.assertEqual({name: c.arity for name, c in self.entries()}, expected)


class TestKeys(unittest.TestCase):
    """KEYS pattern: an array of the matching keys, in no particular order."""

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        self.now = 9_000_000
        patcher = mock.patch("pyredis.resp.db.now_ms", side_effect=lambda: self.now)
        patcher.start()
        self.addCleanup(patcher.stop)

    def keys(self, pattern: bytes) -> list[bytes]:
        reply = run(b"KEYS", pattern)
        parsed = try_parse(bytearray(reply))  # an array of bulk strings, like a request
        self.assertIsNotNone(parsed, reply)
        self.assertEqual(parsed[1], len(reply), "bytes left over after the array")
        return sorted(parsed[0])

    def test_the_testers_reply(self):
        db.db_set(b"foo", b"bar")
        self.assertEqual(run(b"KEYS", b"*"), b"*1\r\n$3\r\nfoo\r\n")

    def test_empty_database(self):
        self.assertEqual(run(b"KEYS", b"*"), b"*0\r\n")

    def test_every_key(self):
        for i in range(100):
            db.db_set(b"key:%d" % i, b"v")
        self.assertEqual(self.keys(b"*"), sorted(b"key:%d" % i for i in range(100)))

    def test_matches_redis_for_every_recorded_pattern(self):
        # Recorded from redis-server 8.4: these keys, then KEYS <pattern> for each pattern
        with open(os.path.join(os.path.dirname(__file__), "data", "redis-8.4-keys-patterns.json")) as f:
            recorded = json.load(f)
        for key in recorded["keys"]:
            db.db_set(key.encode("latin-1"), b"1")
        for pattern, expected in recorded["table"].items():
            with self.subTest(pattern=pattern):
                self.assertEqual(self.keys(pattern.encode("latin-1")), sorted(k.encode("latin-1") for k in expected))

    def test_lone_star_lists_the_empty_key_but_double_star_does_not(self):
        # Redis skips matching for exactly "*"; its matcher never matches "*" against ""
        db.db_set(b"", b"v")
        db.db_set(b"a", b"v")
        self.assertEqual(self.keys(b"*"), [b"", b"a"])
        self.assertEqual(self.keys(b"**"), [b"a"])

    def test_keys_are_returned_byte_for_byte(self):
        db.db_set(b"\x00\r\n\xff", b"v")
        self.assertEqual(self.keys(b"*"), [b"\x00\r\n\xff"])

    def test_expired_keys_are_left_out_but_not_deleted(self):
        # Like Redis's KEYS: active expiry deletes them, not the listing
        db.db_set(b"gone", b"v", 100)
        db.db_set(b"later", b"v", 1000)
        db.db_set(b"kept", b"v")
        self.now += 100
        self.assertEqual(self.keys(b"*"), [b"kept", b"later"])
        self.assertIsNotNone(db.g_map.lookup(b"gone"))

    def test_arity(self):
        self.assertEqual(run(b"KEYS"), b"-ERR wrong number of arguments for 'keys' command\r\n")
        self.assertEqual(run(b"KEYS", b"a", b"b"), b"-ERR wrong number of arguments for 'keys' command\r\n")

    def test_listing_changes_nothing(self):
        db.db_set(b"a", b"1", 500)
        before = (sorted(db.g_map.keys()), [(i.value, i.ref.key) for i in db.g_heap])
        self.keys(b"*")
        self.keys(b"a*")
        self.assertEqual((sorted(db.g_map.keys()), [(i.value, i.ref.key) for i in db.g_heap]), before)


class TestSave(unittest.TestCase):
    """SAVE writes the snapshot to dir/dbfilename; LASTSAVE says when the last one succeeded."""

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = tmp.name
        fresh_server_state(self, dir=os.fsencode(self.dir), dbfilename=b"snap.rdb")
        self.enterContext(mock.patch.object(server_state, "lastsave", 1000))

    def test_save_writes_the_file(self):
        db.db_set(b"foo", b"bar")
        self.assertEqual(run(b"SAVE"), b"+OK\r\n")
        with open(os.path.join(self.dir, "snap.rdb"), "rb") as f:
            self.assertEqual([(e.key, e.value) for e in rdb.rdb_parse(f.read())], [(b"foo", b"bar")])

    def test_a_failed_save_replies_err_like_redis(self):
        # Redis logs the reason and sends the client only "-ERR"
        server_state.dir = os.fsencode(os.path.join(self.dir, "missing"))
        with mock.patch("builtins.print") as log:
            self.assertEqual(run(b"SAVE"), b"-ERR\r\n")
        self.assertIn("Failed saving the DB", log.call_args.args[0])

    def test_lastsave_before_any_save(self):
        self.assertEqual(run(b"LASTSAVE"), b":1000\r\n")

    def test_lastsave_after_a_save(self):
        before = int(time.time())
        run(b"SAVE")
        reply = run(b"LASTSAVE")
        self.assertRegex(reply, rb"^:\d+\r\n$")
        self.assertGreaterEqual(int(reply[1:-2]), before)

    def test_lastsave_is_unchanged_by_a_failed_save(self):
        server_state.dir = os.fsencode(os.path.join(self.dir, "missing"))
        with mock.patch("builtins.print"):
            run(b"SAVE")
        self.assertEqual(run(b"LASTSAVE"), b":1000\r\n")

    def test_arity(self):
        self.assertEqual(run(b"SAVE", b"x"), b"-ERR wrong number of arguments for 'save' command\r\n")
        self.assertEqual(run(b"LASTSAVE", b"x"), b"-ERR wrong number of arguments for 'lastsave' command\r\n")


class TestBgsave(unittest.TestCase):
    """BGSAVE [SCHEDULE] and its replies, recorded from redis-server 8.4. The fork is replaced
    by a mock here (forking this test process could deadlock); a real one is in test_server."""

    STARTED = b"+Background saving started\r\n"
    IN_PROGRESS = b"-ERR Background save already in progress\r\n"
    SYNTAX = b"-ERR syntax error\r\n"

    def setUp(self):
        # A trailing "/" on dir: the path must be joined like the one startup loads, not glued
        fresh_server_state(self, dir=b"/data/", dbfilename=b"snap.rdb")
        self.enterContext(mock.patch.object(server_state, "child_pid", None))
        self.fork = self.enterContext(mock.patch("pyredis.resp.commands.handlers.rdb_save_background", return_value=4242))

    def test_starts_a_background_save_of_dir_and_dbfilename(self):
        self.assertEqual(run(b"BGSAVE"), self.STARTED)
        self.fork.assert_called_once_with(b"/data/snap.rdb")

    def test_schedule_is_accepted_in_any_case(self):
        for word in (b"SCHEDULE", b"schedule", b"Schedule"):
            with self.subTest(word=word):
                self.assertEqual(run(b"BGSAVE", word), self.STARTED)

    def test_any_other_argument_is_a_syntax_error(self):
        for args in [(b"NOW",), (b"",), (b"SCHEDULE", b"extra"), (b"NOW", b"extra"), (b"schedule", b"schedule")]:
            with self.subTest(args=args):
                self.assertEqual(run(b"BGSAVE", *args), self.SYNTAX)
        self.fork.assert_not_called()

    def test_refused_while_a_save_runs(self):
        server_state.child_pid = 4242
        self.assertEqual(run(b"BGSAVE"), self.IN_PROGRESS)
        self.assertEqual(run(b"BGSAVE", b"SCHEDULE"), self.IN_PROGRESS)
        self.fork.assert_not_called()

    def test_the_syntax_is_checked_before_the_running_save(self):
        # Redis replied "syntax error" to BGSAVE NOW while a save was running
        server_state.child_pid = 4242
        self.assertEqual(run(b"BGSAVE", b"NOW"), self.SYNTAX)

    def test_save_is_refused_while_a_background_save_runs(self):
        server_state.child_pid = 4242
        with mock.patch("pyredis.resp.commands.handlers.rdb_save") as save:
            self.assertEqual(run(b"SAVE"), self.IN_PROGRESS)
        save.assert_not_called()

    def test_a_failed_fork_replies_err_like_redis(self):
        self.fork.side_effect = rdb.RDBError("can't save in background: fork: Resource temporarily unavailable")
        with mock.patch("builtins.print") as log:
            self.assertEqual(run(b"BGSAVE"), b"-ERR\r\n")
        self.assertIn("fork", str(log.call_args.args[0]))


class TestChangeCounter(unittest.TestCase):
    """Redis's server.dirty (INFO: rdb_changes_since_last_save), which the save points will read.
    Every successful SET counts 1, even with the same value; reads, failed commands and
    expiry don't; SAVE resets it. Measured on redis-server 8.4."""

    def setUp(self):
        db.g_map.clear()
        db.g_heap.clear()
        self.addCleanup(db.g_map.clear)
        self.addCleanup(db.g_heap.clear)
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        fresh_server_state(self, dir=os.fsencode(tmp), dbfilename=b"dump.rdb", lastsave=1000)

    def test_every_successful_set_counts_one(self):
        run(b"SET", b"a", b"1")
        run(b"SET", b"a", b"1")  # the same value again still counts
        run(b"SET", b"b", b"2", b"PX", b"1000")
        run(b"SET", b"c", b"3", b"EX", b"10")
        self.assertEqual(server_state.dirty, 4)

    def test_reads_and_other_commands_dont_count(self):
        run(b"SET", b"a", b"1")
        for cmd in [(b"GET", b"a"), (b"GET", b"missing"), (b"KEYS", b"*"), (b"PING",), (b"ECHO", b"x"),
                    (b"LASTSAVE",), (b"CONFIG", b"GET", b"dir")]:
            with self.subTest(cmd=cmd):
                run(*cmd)
                self.assertEqual(server_state.dirty, 1)

    def test_a_rejected_set_doesnt_count(self):
        # Validate first, then change data: a rejected SET changed nothing
        for cmd in [(b"SET", b"a", b"1", b"FOO"), (b"SET", b"a", b"1", b"PX", b"abc"),
                    (b"SET", b"a", b"1", b"PX", b"0"), (b"SET", b"a", b"1", b"PX", b"1", b"EX", b"1"), (b"SET", b"a")]:
            with self.subTest(cmd=cmd):
                self.assertTrue(run(*cmd).startswith(b"-"))
                self.assertEqual(server_state.dirty, 0)

    def test_expiry_doesnt_count(self):
        with mock.patch("pyredis.resp.db.now_ms", return_value=1_000_000):
            run(b"SET", b"k", b"v", b"PX", b"100")
        with mock.patch("pyredis.resp.db.now_ms", return_value=1_000_500):
            run(b"GET", b"k")  # lazy expiry deletes it
            db.process_key_deletion(1_000_500)
        self.assertIsNone(db.g_map.lookup(b"k"))
        self.assertEqual(server_state.dirty, 1)

    def test_save_resets_it(self):
        run(b"SET", b"a", b"1")
        run(b"SET", b"b", b"2")
        self.assertEqual(run(b"SAVE"), b"+OK\r\n")
        self.assertEqual(server_state.dirty, 0)
        run(b"SET", b"c", b"3")
        self.assertEqual(server_state.dirty, 1)

    def test_a_failed_save_keeps_it(self):
        run(b"SET", b"a", b"1")
        server_state.dir = b"/nonexistent/dir"
        with mock.patch("builtins.print"):
            self.assertEqual(run(b"SAVE"), b"-ERR\r\n")
        self.assertEqual(server_state.dirty, 1)


class TestInfo(unittest.TestCase):
    """INFO [section ...]: one bulk string. Replies recorded from redis-server 8.4, as far as
    Pyredis has sections (only replication, with only role, for stage YE5)."""

    REPLID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
    _BODY = b"# Replication\r\nrole:master\r\nmaster_replid:" + REPLID.encode() + b"\r\nmaster_repl_offset:0\r\n"
    REPLICATION = b"$%d\r\n%s\r\n" % (len(_BODY), _BODY)

    def setUp(self):
        # The ID is random on every start; a fixed one makes the replies comparable byte for byte
        self.enterContext(mock.patch.object(server_state, "master_replid", self.REPLID))

    def test_replication(self):
        self.assertEqual(run(b"INFO", b"replication"), self.REPLICATION)

    def test_section_names_are_case_insensitive(self):
        for name in (b"REPLICATION", b"Replication", b"rEpLiCaTiOn"):
            with self.subTest(name=name):
                self.assertEqual(run(b"INFO", name), self.REPLICATION)

    def test_no_section_named_means_every_section(self):
        self.assertEqual(run(b"INFO"), self.REPLICATION)

    def test_an_unknown_section_is_an_empty_string_not_an_error(self):
        self.assertEqual(run(b"INFO", b"nosuchsection"), b"$0\r\n\r\n")

    def test_unknown_names_are_skipped_and_repeats_count_once(self):
        self.assertEqual(run(b"INFO", b"nosuchsection", b"replication", b"REPLICATION"), self.REPLICATION)

    def test_sections_come_in_table_order_with_a_blank_line_between(self):
        # Redis answers INFO replication persistence with Persistence first: its own order
        sections = [(b"first", lambda: b"# First\r\na:1\r\n"), (b"second", lambda: b"# Second\r\nb:2\r\n")]
        with mock.patch("pyredis.resp.commands.handlers.INFO_SECTIONS", sections):
            body = b"# First\r\na:1\r\n\r\n# Second\r\nb:2\r\n"
            self.assertEqual(run(b"INFO", b"second", b"first"), b"$%d\r\n%s\r\n" % (len(body), body))
            self.assertEqual(run(b"INFO"), b"$%d\r\n%s\r\n" % (len(body), body))

    def test_a_section_is_built_when_asked_for(self):
        # The table holds functions, so the reply shows the state now, not at import time
        with mock.patch.object(server_state, "master_host", "localhost"), \
             mock.patch.object(server_state, "master_port", 6379):
            self.assertIn(b"role:slave\r\n", run(b"INFO", b"replication"))


# Recorded from redis-server 8.4 (a throwaway master): REPLCONF <...> -> reply
REDIS_REPLCONF = {
    (b"listening-port", b"6380"): b"+OK\r\n",
    (b"capa", b"psync2"): b"+OK\r\n",
    (b"capa", b"eof", b"capa", b"psync2"): b"+OK\r\n",
    (b"capa", b"unknown-thing"): b"+OK\r\n",
    (b"LISTENING-PORT", b"6380"): b"+OK\r\n",
    (): b"+OK\r\n",
    (b"listening-port",): b"-ERR syntax error\r\n",
    (b"listening-port", b"abc"): b"-ERR value is not an integer or out of range\r\n",
    (b"listening-port", b"+06380"): b"-ERR value is not an integer or out of range\r\n",
    (b"foo", b"bar"): b"-ERR Unrecognized REPLCONF option: foo\r\n",
    (b"FOO", b"bar"): b"-ERR Unrecognized REPLCONF option: FOO\r\n",
    (b"listening-port", b"6380", b"capa", b"psync2"): b"+OK\r\n",
    (b"capa", b"psync2", b"listening-port", b"x"): b"-ERR value is not an integer or out of range\r\n",
}


class TestReplconf(unittest.TestCase):
    """Stage FJ0: the master's side of REPLCONF (Redis's replconfCommand). Option-value pairs;
    listening-port must be an integer (string2l, stricter than the config rule), capa takes
    anything, other options are refused. Exactly one reply, whatever the number of pairs."""

    def test_matches_redis_for_every_recorded_command(self):
        for args, expected in REDIS_REPLCONF.items():
            with self.subTest(args=args):
                self.assertEqual(run(b"REPLCONF", *args), expected)

    def test_one_reply_however_many_pairs(self):
        # A real Redis replica sends "REPLCONF capa eof capa psync2": two pairs, one +OK
        self.assertEqual(run(b"REPLCONF", b"capa", b"eof", b"capa", b"psync2", b"capa", b"x", b"listening-port", b"1"), b"+OK\r\n")

    def test_the_first_bad_pair_answers_alone(self):
        self.assertEqual(run(b"REPLCONF", b"capa", b"psync2", b"foo", b"bar", b"listening-port", b"x"),
                         b"-ERR Unrecognized REPLCONF option: foo\r\n")

    def test_the_command_name_ignores_case(self):
        self.assertEqual(run(b"replconf", b"capa", b"psync2"), b"+OK\r\n")


# Recorded from redis-server 8.4 (a throwaway master): PSYNC <...> -> reply, where FULLRESYNC
# carries the master's ID and offset. Not ported: a 4th word "failover", which Redis answers
# with "-ERR PSYNC FAILOVER can't be sent to a master." (Pyredis ignores it like any extra word)
FULLRESYNC = object()
REDIS_PSYNC = {
    (): b"-ERR wrong number of arguments for 'psync' command\r\n",
    (b"?",): b"-ERR wrong number of arguments for 'psync' command\r\n",
    (b"?", b"-1"): FULLRESYNC,
    (b"?", b"0"): FULLRESYNC,
    (b"?", b"99999"): FULLRESYNC,
    (b"?", b"-1", b"extra"): FULLRESYNC,
    (b"?", b"-1", b"a", b"b"): FULLRESYNC,
    (b"0123456789012345678901234567890123456789", b"100"): FULLRESYNC,
    (b"?", b"abc"): b"-ERR value is not an integer or out of range\r\n",
    (b"?", b"+1"): b"-ERR value is not an integer or out of range\r\n",
    (b"?", b""): b"-ERR value is not an integer or out of range\r\n",
    (b"?", b"9223372036854775808"): b"-ERR value is not an integer or out of range\r\n",
}


class TestPsync(unittest.TestCase):
    """Stage VM3: the master's side of PSYNC (Redis's syncCommand). The offset must be a strict
    integer. Pyredis keeps no backlog, so it can't continue any replica's history: every PSYNC
    gets +FULLRESYNC <its ID> <its offset>, a simple string. The RDB file is not part of this
    reply: it follows from the loop once a BGSAVE has written it (disk mode, stage CF8)."""

    REPLID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"

    def setUp(self):
        # A fresh server_state: a PSYNC makes its client a replica in server_state.replicas,
        # and one left there would make a later test's timer fork a real save
        fresh_server_state(self, master_replid=self.REPLID, master_repl_offset=0)
        self.log = self.enterContext(mock.patch("builtins.print"))

    def logged(self) -> list[str]:
        return [c.args[0] for c in self.log.call_args_list]

    def fullresync(self, offset: int = 0, replid: bytes | None = None) -> bytes:
        return b"+FULLRESYNC %s %d\r\n" % (replid or self.REPLID.encode(), offset)

    def test_matches_redis_for_every_recorded_command(self):
        for args, expected in REDIS_PSYNC.items():
            with self.subTest(args=args):
                self.assertEqual(run(b"PSYNC", *args), self.fullresync() if expected is FULLRESYNC else expected)

    def test_like_the_tester(self):
        self.assertEqual(run(b"PSYNC", b"?", b"-1"), b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n")

    def test_the_reply_shows_the_id_and_offset_at_that_moment(self):
        # Read when PSYNC runs: a replica adopts its master's ID after startup
        with mock.patch.object(server_state, "master_replid", "f" * 40), \
             mock.patch.object(server_state, "master_repl_offset", 87):
            self.assertEqual(run(b"PSYNC", b"?", b"-1"), self.fullresync(87, b"f" * 40))

    def test_its_own_id_still_gets_a_full_resync(self):
        # +CONTINUE would promise the missing bytes, and there's no backlog to send them from
        for offset in (b"0", b"1", b"5000", b"-7"):
            with self.subTest(offset=offset):
                self.assertEqual(run(b"PSYNC", self.REPLID.encode(), offset), self.fullresync())

    def test_an_id_that_is_not_utf8_is_compared_as_bytes(self):
        self.assertEqual(run(b"PSYNC", b"\xff\xfe", b"-1"), self.fullresync())

    def test_the_command_name_ignores_case(self):
        self.assertEqual(run(b"psync", b"?", b"-1"), self.fullresync())

    def psync(self, *args: bytes) -> tuple[Client, bytes]:
        c = new_client(self, b"PSYNC", *args)
        process_command(c)
        return c, bytes(c.reply)

    def test_a_full_resync_makes_the_client_a_replica_waiting_for_a_file(self):
        # Disk mode, lesson 1: no fork here; the loop's timer starts one for every waiting replica
        c, reply = self.psync(b"?", b"-1")
        self.assertEqual(reply, self.fullresync())
        self.assertEqual(c.repl_state, REPL_WAIT_BGSAVE_START)
        self.assertEqual(server_state.replicas, [c])

    def test_an_ordinary_client_is_not_a_replica(self):
        self.assertIsNone(new_client(self).repl_state)

    def test_a_refused_psync_leaves_an_ordinary_client(self):
        c, reply = self.psync(b"?", b"abc")
        self.assertEqual(reply, b"-ERR value is not an integer or out of range\r\n")
        self.assertIsNone(c.repl_state)
        self.assertEqual(server_state.replicas, [])

    def test_psync_from_a_replica_is_ignored(self):
        # syncCommand's first rule: no second reply and no second entry in the list
        c, _ = self.psync(b"?", b"-1")
        c.reply.clear()
        process_command(c)
        self.assertEqual((bytes(c.reply), server_state.replicas), (b"", [c]))

    def test_each_replica_is_listed_once(self):
        a, _ = self.psync(b"?", b"-1")
        b, _ = self.psync(b"?", b"-1")
        self.assertEqual(server_state.replicas, [a, b])

    def test_logs_like_redis(self):
        run(b"PSYNC", b"?", b"-1")
        self.assertEqual(self.logged(), ["Replica asks for synchronization"])
        self.log.reset_mock()
        run(b"PSYNC", b"?", b"abc")
        self.assertEqual(self.logged(), ["Replica asks for synchronization",
                                         "Replica asks for synchronization but with a wrong offset"])


class TestPropagation(unittest.TestCase):
    """Stage ZN8: after a command that changed data (server_state.dirty went up, as in Redis's
    call()), its words go to the replicas. Reads, refused writes and SAVE go nowhere."""

    def setUp(self):
        self.dir = self.enterContext(tempfile.TemporaryDirectory())
        fresh_server_state(self, dir=os.fsencode(self.dir))
        db.g_map.clear()
        self.addCleanup(db.g_map.clear)
        sock = socket.socket()
        self.addCleanup(sock.close)
        self.replica = Client(sock)
        self.replica.repl_state = REPL_ONLINE
        server_state.replicas.append(self.replica)
        self.enterContext(mock.patch("builtins.print"))

    def sent(self) -> bytes:
        return bytes(self.replica.wbuf)

    def test_a_set_is_sent(self):
        run(b"SET", b"foo", b"1")
        self.assertEqual(self.sent(), b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\n1\r\n")

    def test_with_its_options_and_spelling(self):
        run(b"set", b"k", b"v", b"px", b"60000")
        self.assertEqual(self.sent(), b"*5\r\n$3\r\nset\r\n$1\r\nk\r\n$1\r\nv\r\n$2\r\npx\r\n$5\r\n60000\r\n")

    def test_commands_that_change_nothing_are_not_sent(self):
        run(b"SET", b"k", b"v")
        self.replica.wbuf.clear()
        for args in [(b"GET", b"k"), (b"PING",), (b"ECHO", b"hi"), (b"KEYS", b"*"), (b"INFO",),
                     (b"CONFIG", b"GET", b"dir"), (b"LASTSAVE",), (b"NOSUCHCOMMAND",)]:
            with self.subTest(args=args):
                run(*args)
                self.assertEqual(self.sent(), b"", "dirty is still above 0, but this command changed nothing")

    def test_a_refused_write_is_not_sent(self):
        for args in [(b"SET", b"k", b"v", b"BADOPTION"), (b"SET", b"k", b"v", b"PX", b"0"), (b"SET", b"k")]:
            with self.subTest(args=args):
                run(*args)
                self.assertEqual(self.sent(), b"")

    def test_a_write_moves_the_clients_woff_to_the_end_of_the_stream(self):
        # WAIT step 3, Redis's c->woff: the offset right after this client's last propagated write
        c = new_client(self, b"SET", b"foo", b"1")
        process_command(c)
        self.assertEqual(c.woff, len(b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$1\r\n1\r\n"))
        self.assertEqual(c.woff, server_state.master_repl_offset)

    def test_reads_and_refused_writes_leave_woff_alone(self):
        c = new_client(self, b"SET", b"foo", b"1")
        process_command(c)
        woff = c.woff
        for args in [(b"GET", b"foo"), (b"PING",), (b"SET", b"k", b"v", b"PX", b"0"), (b"SET", b"k")]:
            with self.subTest(args=args):
                c.argv = list(args)
                c.reply.clear()
                process_command(c)
                self.assertEqual(c.woff, woff)

    def test_each_client_has_its_own_woff(self):
        a = new_client(self, b"SET", b"a", b"1")
        process_command(a)
        b = new_client(self, b"GET", b"a")
        process_command(b)
        self.assertEqual(b.woff, 0, "b has written nothing")
        b.argv = [b"SET", b"b", b"2"]
        process_command(b)
        self.assertGreater(b.woff, a.woff)

    def test_save_is_not_sent(self):
        # It resets dirty to 0: lower, not higher
        run(b"SET", b"k", b"v")
        self.replica.wbuf.clear()
        self.assertEqual(run(b"SAVE"), b"+OK\r\n")
        self.assertEqual(self.sent(), b"")


class TestReplconfAck(unittest.TestCase):
    """REPLCONF ACK <offset> [FACK <offset>]: a replica's once-a-second report. Never answered
    (Redis: "this command does not reply anything"): the replica reads anything sent back on
    that connection as part of the stream, and drops the link on a reply."""

    def test_no_reply_at_all(self):
        for args in [(b"ACK", b"0"), (b"ack", b"54"), (b"ACK", b"68", b"FACK", b"68"), (b"ACK", b"not-a-number")]:
            with self.subTest(args=args):
                self.assertEqual(run(b"REPLCONF", *args), b"")

    def test_other_options_still_answer(self):
        self.assertEqual(run(b"REPLCONF", b"capa", b"psync2"), b"+OK\r\n")
        self.assertEqual(run(b"REPLCONF", b"foo", b"bar"), b"-ERR Unrecognized REPLCONF option: foo\r\n")


# Recorded from redis-server 8.4, a master with no replicas: WAIT <numreplicas> <timeout> ->
# reply. numreplicas is read like getLongFromObjectOrReply (string2ll: no sign, spaces or leading
# zeros; negatives allowed), the timeout like getTimeoutFromObjectOrReply, with its own messages.
# Not ported: "ERR timeout is out of range", which Redis gives when now + timeout overflows int64
VALUE_ERROR = b"-ERR value is not an integer or out of range\r\n"
TIMEOUT_ERROR = b"-ERR timeout is not an integer or out of range\r\n"
REDIS_WAIT = {
    (b"0", b"60000"): b":0\r\n",
    (b"-1", b"0"): b":0\r\n",
    (b"-9223372036854775808", b"1"): b":0\r\n",
    (b"0", b"9223370000000000000"): b":0\r\n",
    (b"abc", b"0"): VALUE_ERROR,
    (b"+1", b"1"): VALUE_ERROR,
    (b"01", b"1"): VALUE_ERROR,
    (b" 1", b"1"): VALUE_ERROR,
    (b"1.0", b"1"): VALUE_ERROR,
    (b"", b"1"): VALUE_ERROR,
    (b"9223372036854775808", b"1"): VALUE_ERROR,
    (b"abc", b"-1"): VALUE_ERROR,
    (b"0", b"abc"): TIMEOUT_ERROR,
    (b"0", b"1.5"): TIMEOUT_ERROR,
    (b"0", b"+5"): TIMEOUT_ERROR,
    (b"0", b"00"): TIMEOUT_ERROR,
    (b"0", b" 5"): TIMEOUT_ERROR,
    (b"0", b""): TIMEOUT_ERROR,
    (b"0", b"9223372036854775808"): TIMEOUT_ERROR,
    (b"0", b"-1"): b"-ERR timeout is negative\r\n",
}


class TestWait(unittest.TestCase):
    """WAIT numreplicas timeout (Redis's waitCommand): how many replicas have this client's
    writes. Stage MY8: a master with no replicas replies :0 at once. Replies recorded from
    redis-server 8.4 on a throwaway master."""

    def setUp(self):
        fresh_server_state(self)

    def test_no_replicas_replies_zero(self):
        self.assertEqual(run(b"WAIT", b"0", b"60000"), b":0\r\n")

    def test_matches_redis_for_every_recorded_command(self):
        for args, expected in REDIS_WAIT.items():
            with self.subTest(args=args):
                self.assertEqual(run(b"WAIT", *args), expected)

    def test_numreplicas_is_read_before_the_timeout(self):
        # Both bad: the first number's message wins, as in waitCommand
        self.assertEqual(run(b"WAIT", b"x", b"y"), VALUE_ERROR)
        self.assertEqual(run(b"WAIT", b"x", b"-5"), VALUE_ERROR)

    def test_the_command_name_ignores_case(self):
        self.assertEqual(run(b"wait", b"0", b"0"), b":0\r\n")
        self.assertEqual(run(b"Wait", b"0", b"0"), b":0\r\n")

    def test_exactly_two_arguments(self):
        # Arity 3, checked by the dispatcher before the handler runs
        for args in [(), (b"1",), (b"0", b"0", b"x")]:
            with self.subTest(args=args):
                self.assertEqual(run(b"WAIT", *args), b"-ERR wrong number of arguments for 'wait' command\r\n")

    def add_replicas(self, *states: int) -> None:
        for state in states:
            r = new_client(self)
            r.repl_state = state
            server_state.replicas.append(r)

    def test_counts_only_online_replicas(self):
        # Stage TU8. A replica waiting for its file, or still receiving it, has none of the
        # writes yet (Redis's replicationCountAcksByOffset skips it)
        self.add_replicas(REPL_ONLINE, REPL_WAIT_BGSAVE_START, REPL_ONLINE, REPL_WAIT_BGSAVE_END,
                          REPL_SEND_BULK, REPL_ONLINE)
        self.assertEqual(run(b"WAIT", b"0", b"0"), b":3\r\n")

    def test_replies_with_every_replica_not_the_number_asked_for(self):
        self.add_replicas(REPL_ONLINE, REPL_ONLINE, REPL_ONLINE)
        for asked in (b"0", b"1", b"3"):  # asking for more waits until the timeout (step 4)
            with self.subTest(numreplicas=asked):
                self.assertEqual(run(b"WAIT", asked, b"500"), b":3\r\n")

    def test_a_replica_counts_once_it_has_acked_this_clients_last_write(self):
        # WAIT step 3: each ONLINE replica's ack_offset against the asking client's woff.
        # numreplicas 0 is always satisfied, so the reply is the count, at once
        self.add_replicas(REPL_ONLINE)
        replica = server_state.replicas[0]
        writer = new_client(self, b"WAIT", b"0", b"0")
        writer.woff = 31  # as after SET foo 123
        process_command(writer)
        self.assertEqual(bytes(writer.reply), b":0\r\n", "acked 0 of the 31 bytes")
        self.assertEqual(run(b"WAIT", b"0", b"0"), b":1\r\n", "a client with no writes: woff 0")
        replica.ack_offset = 31
        writer.reply.clear()
        process_command(writer)
        self.assertEqual(bytes(writer.reply), b":1\r\n")

    def test_a_replica_refuses_before_reading_the_arguments(self):
        # Pyredis's own wording (Redis: "ERR WAIT cannot be used with replica instances. ...");
        # the check comes first, so bad numbers get the same refusal
        fresh_server_state(self, master_host="127.0.0.1", master_port=6380)
        refusal = run(b"WAIT", b"0", b"0")
        self.assertTrue(refusal.startswith(b"-ERR WAIT "), refusal)
        self.assertEqual(run(b"WAIT", b"abc", b"abc"), refusal)
        self.assertEqual(run(b"WAIT", b"1", b"-1"), refusal)


class TestPackageLayout(unittest.TestCase):
    """Imports run one way: dispatch -> table -> handlers -> errors. A module importing one
    before it would be a circular import, and which module loads first decides whether a
    cycle breaks, so each one is imported first in a fresh interpreter."""

    def test_every_module_imports_on_its_own(self):
        for module in ("errors", "handlers", "table", "dispatch", ""):
            name = "pyredis.resp.commands" + (f".{module}" if module else "")
            with self.subTest(module=name):
                r = subprocess.run([sys.executable, "-c", f"import {name}"], cwd=ROOT, capture_output=True, text=True)
                self.assertEqual(r.returncode, 0, r.stderr)

    def test_the_package_exports_process_command(self):
        import pyredis.resp.commands as package
        from pyredis.resp.commands import dispatch
        self.assertIs(package.process_command, dispatch.process_command)


if __name__ == "__main__":
    unittest.main()
