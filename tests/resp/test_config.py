"""Tests for the RESP server's configuration: --dir/--dbfilename flags into resp/config.py's g_config."""

import ast
import os
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from pyredis import __main__ as launcher
from pyredis.resp import config
from pyredis.resp.config import config_int
from pyredis.resp.server import run_server
from tests.helpers import ROOT, free_port, launch, wait_for_port


class TestLauncherFlags(unittest.TestCase):
    """The tester starts the program with --dir <tmp> --dbfilename <word>.rdb."""

    def run_main(self, *argv):
        with mock.patch.object(sys, "argv", ["pyredis", *argv]), \
             mock.patch("pyredis.resp.server.run_server") as fake, \
             mock.patch("builtins.print"):
            launcher.main()
        return fake.call_args.kwargs

    def test_flags_reach_the_resp_server(self):
        kwargs = self.run_main("--port", "6380", "--dir", "/tmp/redis-files", "--dbfilename", "dump.rdb")
        self.assertEqual((kwargs["port"], kwargs["dir"], kwargs["dbfilename"]), (6380, "/tmp/redis-files", "dump.rdb"))

    def test_defaults_are_redis_defaults(self):
        # Redis starts with dir ./ (reported as the full path) and dbfilename dump.rdb
        kwargs = self.run_main()
        self.assertEqual((kwargs["dir"], kwargs["dbfilename"]), (os.getcwd(), "dump.rdb"))

    def test_save_reaches_the_resp_server(self):
        self.assertEqual(self.run_main("--save", "60 1")["save"], "60 1")
        self.assertEqual(self.run_main("--save", "")["save"], "")

    def test_several_save_flags_add_up(self):
        # Redis: --save "60 1" --save "300 10" gives CONFIG GET save "60 1 300 10"
        self.assertEqual(self.run_main("--save", "60 1", "--save", "300 10")["save"], "60 1 300 10")

    def test_save_not_given_keeps_the_default(self):
        self.assertIsNone(self.run_main()["save"])

    def test_replicaof_as_one_word_like_the_tester(self):
        self.assertEqual(self.run_main("--replicaof", "localhost 6379")["replicaof"], "localhost 6379")

    def test_replicaof_as_two_words_like_redis(self):
        # Redis accepts both; nargs="+" collects the words, joined back into one value
        self.assertEqual(self.run_main("--replicaof", "localhost", "6379")["replicaof"], "localhost 6379")

    def test_replicaof_not_given(self):
        self.assertIsNone(self.run_main()["replicaof"])

    def test_the_binary_server_gets_no_replicaof(self):
        with mock.patch.object(sys, "argv", ["pyredis", "--protocol", "binary", "--port", "6380", "--replicaof", "localhost 6379"]), \
             mock.patch("pyredis.binary.server.run_server") as fake, \
             mock.patch("builtins.print"):
            launcher.main()
        self.assertEqual(fake.call_args.kwargs, {"port": 6380})

    def test_the_binary_server_gets_only_the_port(self):
        # It keeps nothing on disk: dir, dbfilename and save would be a TypeError there
        with mock.patch.object(sys, "argv", ["pyredis", "--protocol", "binary", "--port", "6380", "--save", "60 1"]), \
             mock.patch("pyredis.binary.server.run_server") as fake, \
             mock.patch("builtins.print"):
            launcher.main()
        self.assertEqual(fake.call_args.kwargs, {"port": 6380})

    def test_resp_server_starts_with_the_testers_flags(self):
        port = free_port()
        proc = launch("--port", str(port), "--dir", "/tmp/redis-files", "--dbfilename", "dump.rdb")
        self.addCleanup(lambda: (proc.poll() is None and proc.kill(), proc.communicate(timeout=5)))
        wait_for_port(proc, port)  # an unknown flag would make argparse exit before listening

    def test_binary_server_still_starts_through_the_launcher(self):
        port = free_port()
        proc = launch("--protocol", "binary", "--port", str(port))
        self.addCleanup(lambda: (proc.poll() is None and proc.kill(), proc.communicate(timeout=5)))
        wait_for_port(proc, port)


class TestRunServerStoresConfig(unittest.TestCase):
    """run_server stores the settings before its event loop starts. The loop is replaced by a
    stub, so no server is left running to share resp.db with later tests."""

    def config_when_the_loop_starts(self, **kwargs) -> dict:
        self.enterContext(mock.patch.dict(config.g_config))  # put back after the test
        seen = {}
        self.enterContext(mock.patch("pyredis.resp.server.rdb_load", return_value=0))
        with mock.patch("pyredis.resp.server.run_event_loop") as loop, mock.patch("builtins.print"):
            loop.side_effect = lambda server_socket: seen.update(config.g_config)
            run_server(port=free_port(), **kwargs)
        loop.call_args.args[0].close()
        return seen

    def test_values_are_stored_as_bytes_under_bytes_keys(self):
        # CONFIG GET looks names up as bytes straight from the parser
        seen = self.config_when_the_loop_starts(dir="/tmp/redis-files", dbfilename="dump.rdb")
        self.assertEqual((seen[b"dir"], seen[b"dbfilename"]), (b"/tmp/redis-files", b"dump.rdb"))
        self.assertTrue(all(type(k) is bytes and type(v) is bytes for k, v in seen.items()))

    def test_dir_is_stored_exactly_as_given(self):
        # On macOS /var is a link to /private/var; the tester compares with the path it passed
        seen = self.config_when_the_loop_starts(dir="/var/tmp", dbfilename="x.rdb")
        self.assertEqual(seen[b"dir"], b"/var/tmp")

    def test_paths_that_are_not_utf8_keep_their_exact_bytes(self):
        # Python decodes such a byte from argv as a lone surrogate; encoding with
        # errors="replace" would turn it into "?" and name a different file
        seen = self.config_when_the_loop_starts(
            dir=os.fsdecode(b"/tmp/caf\xe9"), dbfilename=os.fsdecode(b"d\xffmp.rdb"))
        self.assertEqual((seen[b"dir"], seen[b"dbfilename"]), (b"/tmp/caf\xe9", b"d\xffmp.rdb"))

    def test_save_is_stored_tidied(self):
        seen = self.config_when_the_loop_starts(save="+60 01")
        self.assertEqual(seen[b"save"], b"60 1")

    def test_settings_not_given_keep_their_defaults(self):
        config.g_config.update({b"dir": b"/the/default", b"dbfilename": b"default.rdb"})
        seen = self.config_when_the_loop_starts()
        self.assertEqual((seen[b"dir"], seen[b"dbfilename"]), (b"/the/default", b"default.rdb"))


class TestSaveOverTheWire(unittest.TestCase):
    """--save as the server receives it, and CONFIG GET save as clients read it."""

    def config_get_save(self, *flags: str) -> bytes:
        port = free_port()
        proc = launch("--port", str(port), "--dir", tempfile.mkdtemp(), *flags)
        self.addCleanup(lambda: (proc.poll() is None and proc.kill(), proc.communicate(timeout=5)))
        wait_for_port(proc, port)
        s = socket.create_connection(("127.0.0.1", port), timeout=3)
        self.addCleanup(s.close)
        s.sendall(b"*3\r\n$6\r\nCONFIG\r\n$3\r\nGET\r\n$4\r\nsave\r\n")
        reply = b""
        while not (reply.count(b"\r\n") >= 5):
            reply += s.recv(1024)
        return reply

    def test_default(self):
        self.assertEqual(self.config_get_save(), b"*2\r\n$4\r\nsave\r\n$23\r\n3600 1 300 100 60 10000\r\n")

    def test_given_values_are_shown_tidied(self):
        self.assertEqual(self.config_get_save("--save", "+60 01", "--save", "300 10"), b"*2\r\n$4\r\nsave\r\n$11\r\n60 1 300 10\r\n")

    def test_turned_off(self):
        self.assertEqual(self.config_get_save("--save", ""), b"*2\r\n$4\r\nsave\r\n$0\r\n\r\n")

    def test_an_invalid_value_stops_the_server_like_redis(self):
        for value in ["3600", "0 1", "60 -1", "abc 1"]:
            with self.subTest(value=value):
                proc = launch("--port", str(free_port()), "--dir", tempfile.mkdtemp(), "--save", value)
                # If the server wrongly keeps running, communicate times out: kill it anyway
                self.addCleanup(lambda p=proc: (p.poll() is None and p.kill(), p.communicate(timeout=5)))
                out, err = proc.communicate(timeout=10)
                self.assertEqual(proc.returncode, 1)
                self.assertIn("Invalid save parameters", err)


class TestConfigInt(unittest.TestCase):
    """config_int: a number in a setting, as Redis's config reads one (strtoll/strtol). Used by
    --save and --replicaof. int() is looser: it takes forms Redis refuses."""

    def test_numbers_redis_accepts(self):
        for word, n in [("6379", 6379), ("0", 0), ("+06379", 6379), ("-1", -1), ("-0", 0), ("007", 7),
                        ("99999999999999999999", 99999999999999999999)]:
            with self.subTest(word=word):
                self.assertEqual(config_int(word), n)

    def test_forms_int_takes_but_redis_refuses(self):
        for word in ["6_379", "\u0666\u0663\u0667\u0669", "\uff16\uff13\uff17\uff19", "6379\n", " 6379", "6379 "]:
            with self.subTest(word=word):
                int(word)  # Python is happy with it...
                self.assertIsNone(config_int(word))  # ...Redis isn't

    def test_not_numbers(self):
        for word in ["", "+", "-", "abc", "1.0", "0x10", "1e3", "60x", "+-1", "--1"]:
            with self.subTest(word=word):
                self.assertIsNone(config_int(word))


class TestDefaults(unittest.TestCase):
    def test_config_has_real_defaults_before_the_server_starts(self):
        # A handler test calls process_command without run_server: every value must already be bytes.
        # A fresh interpreter, so no other test has touched g_config; started in a temp directory
        with tempfile.TemporaryDirectory() as tmp:
            out = subprocess.run(
                [sys.executable, "-c", "from pyredis.resp.config import g_config; print(repr(g_config))"],
                cwd=tmp, env={**os.environ, "PYTHONPATH": ROOT}, capture_output=True, text=True, check=True,
            ).stdout
            expected = {
                b"dir": os.fsencode(os.path.realpath(tmp)),
                b"dbfilename": b"dump.rdb",
                b"save": b"3600 1 300 100 60 10000",  # Redis's default save points
            }
        self.assertEqual(ast.literal_eval(out), expected)


if __name__ == "__main__":
    unittest.main()
