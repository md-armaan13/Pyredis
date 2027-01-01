"""Tests for the RESP server's configuration: the flags, stored on server_state (state.py)
through resp/config.py's table, and read back by CONFIG GET."""

import ast
import os
import socket
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

from pyredis import __main__ as launcher
from pyredis.resp.config import config_get, config_int, format_save_params, parse_save_params
from pyredis.resp.server import run_server
from pyredis.resp.state import server_state
from tests.helpers import ROOT, free_port, launch, wait_for_port
from tests.resp.helpers import fresh_server_state


NAMES = (b"dir", b"dbfilename", b"save")


def shown_settings() -> dict[bytes, bytes]:
    return {name: config_get(name) for name in NAMES}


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

    def setUp(self):
        fresh_server_state(self)  # what run_server sets is put back after the test

    def config_when_the_loop_starts(self, **kwargs) -> dict:
        # What CONFIG GET would show for every setting at the moment the loop starts
        seen = {}
        self.enterContext(mock.patch("pyredis.resp.server.load_rdb_file", return_value=0))
        with mock.patch("pyredis.resp.server.run_event_loop") as loop, mock.patch("builtins.print"):
            loop.side_effect = lambda server_socket, master_sock=None: seen.update(shown_settings())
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
        server_state.dir, server_state.dbfilename = b"/the/default", b"default.rdb"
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


# Recorded from redis-server 8.4: --save <value>, then CONFIG GET save (None: it refused to
# start with "Invalid save parameters")
REDIS_SAVE_VALUES = {
    "3600 1 300 100 60 10000": "3600 1 300 100 60 10000", "60 1": "60 1", "": "", "+60 01": "60 1",
    "60 1 300 10": "60 1 300 10", "60 0": "60 0", "60  1": "60 1", "60 1 ": "60 1", " 60 1": "60 1",
    "60\t1": "60 1", "   ": "", "3600": None, "abc 1": None, "0 1": None, "60 -1": None, "-1 1": None,
    "1.5 1": None, "60 1x": None,
}


class TestSaveParams(unittest.TestCase):
    """The save setting: "seconds changes" pairs, read like Redis's setConfigSaveOption, kept as
    server_state.save_params, and shown tidied by CONFIG GET (made from the pairs when asked)."""

    def setUp(self):
        fresh_server_state(self)

    def test_pairs(self):
        self.assertEqual(parse_save_params("3600 1 300 100 60 10000"), [(3600, 1), (300, 100), (60, 10000)])
        self.assertEqual(parse_save_params("60 0"), [(60, 0)])  # save every minute, changes or not

    def test_empty_means_no_save_points(self):
        self.assertEqual(parse_save_params(""), [])
        self.assertEqual(parse_save_params("   "), [])

    def test_matches_redis_for_every_recorded_value(self):
        # Read, then shown as CONFIG GET save shows it
        for value, expected in REDIS_SAVE_VALUES.items():
            with self.subTest(value=value):
                if expected is None:
                    with self.assertRaisesRegex(ValueError, "Invalid save parameters"):
                        parse_save_params(value)
                else:
                    self.assertEqual(format_save_params(parse_save_params(value)), expected.encode())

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

    def test_config_get_shows_the_current_pairs(self):
        server_state.save_params = [(60, 1), (300, 10)]
        self.assertEqual(config_get(b"save"), b"60 1 300 10")
        server_state.save_params = []
        self.assertEqual(config_get(b"save"), b"")

    def test_the_default_is_redis_default(self):
        # A fresh interpreter: the values before anything has set them
        script = ("from pyredis.resp.config import config_get; from pyredis.resp.state import server_state; "
                  "print(config_get(b'save'), server_state.save_params)")
        r = subprocess.run(
            [sys.executable, "-c", script],
            cwd=ROOT, capture_output=True, text=True, check=True, env={**os.environ, "PYTHONPATH": ROOT},
        )
        self.assertEqual(r.stdout.strip(), "b'3600 1 300 100 60 10000' [(3600, 1), (300, 100), (60, 10000)]")


class TestConfigGetValues(unittest.TestCase):
    """config_get: each setting Pyredis has, read from the server object when asked."""

    def setUp(self):
        fresh_server_state(self, dir=b"/data", dbfilename=b"snap.rdb", save_params=[(60, 1)])

    def test_each_setting(self):
        self.assertEqual(shown_settings(), {b"dir": b"/data", b"dbfilename": b"snap.rdb", b"save": b"60 1"})

    def test_unknown_names_are_none(self):
        # Including names of the object's own attributes: a client's word is only ever compared
        for name in (b"nosuchsetting", b"save_params", b"__class__", b"", b"DIR"):
            with self.subTest(name=name):
                self.assertIsNone(config_get(name))


class TestDefaults(unittest.TestCase):
    def test_config_has_real_defaults_before_the_server_starts(self):
        # A handler test calls process_command without run_server: every value must already be bytes.
        # A fresh interpreter, so no other test has touched the server object; started in a
        # temp directory, since dir defaults to the working directory
        script = ("from pyredis.resp.config import config_get; "
                  "print(repr({n: config_get(n) for n in (b'dir', b'dbfilename', b'save')}))")
        with tempfile.TemporaryDirectory() as tmp:
            out = subprocess.run(
                [sys.executable, "-c", script],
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
