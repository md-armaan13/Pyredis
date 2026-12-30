"""Unit tests for pyredis/resp/protocol.py: the RESP request parser and reply encoders."""

import unittest

from pyredis.resp.protocol import (
    MAX_ARGS,
    PROTO_INLINE_MAX_SIZE,
    PROTO_MAX_BULK_LEN,
    ProtocolError,
    _encode_array,
    _encode_bulk,
    _encode_err,
    _encode_int,
    _encode_null,
    _encode_rdb,
    _encode_simple,
    _parse_int,
    _read_bulk,
    _read_header,
    try_parse,
)


def resp_cmd(*args: bytes) -> bytes:
    # A command as clients send it: a RESP array of bulk strings
    out = b"*%d\r\n" % len(args)
    for a in args:
        out += b"$%d\r\n%s\r\n" % (len(a), a)
    return out


class TestReadHeader(unittest.TestCase):
    """_read_header reads one '<prefix><integer>\\r\\n' line: (number, next_pos), None, or ProtocolError."""

    def read(self, raw: bytes, pos: int = 0, prefix: bytes = b"*"):
        return _read_header(bytearray(raw), pos, prefix)

    # Complete lines

    def test_array_header(self):
        self.assertEqual(self.read(b"*2\r\n"), (2, 4))

    def test_next_pos_is_just_past_the_crlf(self):
        # The caller continues from next_pos, so it must land on the following '$'
        raw = b"*2\r\n$4\r\nECHO\r\n"
        n, pos = self.read(raw)
        self.assertEqual(raw[pos:pos + 1], b"$")
        self.assertEqual(self.read(raw, pos, b"$"), (4, 8))

    def test_header_at_an_offset(self):
        raw = b"*1\r\n$3\r\nhey\r\n"
        self.assertEqual(self.read(raw, 4, b"$"), (3, 8))

    def test_zero(self):
        self.assertEqual(self.read(b"$0\r\n", prefix=b"$"), (0, 4))

    def test_multi_digit(self):
        self.assertEqual(self.read(b"$1234567\r\n", prefix=b"$"), (1234567, 10))

    def test_negative_keeps_its_sign(self):
        # *-1 and $-1 are legal RESP ("null"); the caller decides what they mean
        self.assertEqual(self.read(b"*-1\r\n"), (-1, 5))
        self.assertEqual(self.read(b"$-1\r\n", prefix=b"$"), (-1, 5))
        self.assertEqual(self.read(b"$-42\r\n", prefix=b"$"), (-42, 6))

    def test_only_the_first_line_is_read(self):
        self.assertEqual(self.read(b"*2\r\n*3\r\n"), (2, 4))

    # Incomplete: wait for more bytes

    def test_nothing_at_pos_yet(self):
        self.assertIsNone(self.read(b""))
        self.assertIsNone(self.read(b"*2\r\n", 4, b"$"))

    def test_line_not_finished(self):
        self.assertIsNone(self.read(b"*"))
        self.assertIsNone(self.read(b"*2"))

    def test_crlf_split_across_reads(self):
        self.assertIsNone(self.read(b"*2\r"))

    def test_every_prefix_of_a_line_waits(self):
        raw = b"$1234\r\n"
        for i in range(1, len(raw)):
            self.assertIsNone(self.read(raw[:i], prefix=b"$"), raw[:i])

    # Garbage: can never become valid

    def test_wrong_prefix(self):
        with self.assertRaises(ProtocolError) as cm:
            self.read(b"%4\r\n", prefix=b"$")
        self.assertIn("$", str(cm.exception))
        self.assertIn("%", str(cm.exception))

    def test_wrong_prefix_fails_before_the_line_ends(self):
        # "GET / HTTP/1.1" is rejected at its first byte, without waiting for \r\n
        with self.assertRaises(ProtocolError):
            self.read(b"GET / HTTP/1.1")

    def test_numbers_int_would_accept_but_redis_rejects(self):
        for digits in (b" 3", b"3 ", b"+3", b"1_2", b"0x1"):
            with self.subTest(digits=digits), self.assertRaises(ProtocolError):
                self.read(b"$" + digits + b"\r\n", prefix=b"$")

    def test_malformed_numbers(self):
        for digits in (b"", b"-", b"--1", b"1-2", b"abc", b"1.5"):
            with self.subTest(digits=digits), self.assertRaises(ProtocolError):
                self.read(b"*" + digits + b"\r\n")

    # The 64 KiB guard on a line that never ends

    def test_line_longer_than_the_limit_is_rejected(self):
        with self.assertRaises(ProtocolError):
            self.read(b"*" + b"9" * PROTO_INLINE_MAX_SIZE)  # LIMIT + 1 bytes, no \r\n

    def test_line_exactly_at_the_limit_still_waits(self):
        self.assertIsNone(self.read(b"*" + b"9" * (PROTO_INLINE_MAX_SIZE - 1)))

    def test_limit_counts_only_bytes_after_pos(self):
        # A valid 70 KB argument already read, then a short header still arriving:
        # the buffer is over the limit, the pending line is 2 bytes
        raw = b"*3\r\n$3\r\nSET\r\n$70000\r\n" + b"x" * 70000 + b"\r\n$2"
        self.assertIsNone(self.read(raw, len(raw) - 2, b"$"))

    def test_rbuf_is_not_modified(self):
        rbuf = bytearray(b"*2\r\n$4\r\nECHO\r\n")
        before = bytes(rbuf)
        _read_header(rbuf, 0, b"*")
        self.assertEqual(rbuf, before)


class TestReadBulk(unittest.TestCase):
    """_read_bulk reads one '$<len>\\r\\n<data>\\r\\n': (data, next_pos), None, or ProtocolError."""

    def read(self, raw: bytes, pos: int = 0):
        return _read_bulk(bytearray(raw), pos)

    # Complete bulks

    def test_simple(self):
        self.assertEqual(self.read(b"$3\r\nhey\r\n"), (b"hey", 9))

    def test_data_is_bytes_so_it_can_be_a_dict_key(self):
        data, _ = self.read(b"$1\r\nk\r\n")
        self.assertIs(type(data), bytes)
        self.assertEqual({data: 1}[b"k"], 1)

    def test_empty_string(self):
        self.assertEqual(self.read(b"$0\r\n\r\n"), (b"", 6))

    def test_crlf_inside_the_data(self):
        # The length decides where the data ends, never a search for \r\n
        self.assertEqual(self.read(b"$6\r\na\r\nb c\r\n"), (b"a\r\nb c", 12))

    def test_every_byte_value(self):
        blob = bytes(range(256))
        raw = b"$256\r\n" + blob + b"\r\n"
        self.assertEqual(self.read(raw), (blob, len(raw)))

    def test_at_an_offset(self):
        self.assertEqual(self.read(b"*1\r\n$3\r\nhey\r\n", 4), (b"hey", 13))

    def test_chains_into_the_next_bulk(self):
        raw = b"$4\r\nECHO\r\n$3\r\nhey\r\n"
        first, pos = self.read(raw)
        self.assertEqual(first, b"ECHO")
        self.assertEqual(self.read(raw, pos), (b"hey", len(raw)))

    def test_only_the_first_bulk_is_read(self):
        self.assertEqual(self.read(b"$1\r\na\r\n$1\r\nb\r\n"), (b"a", 7))

    # Incomplete: wait for more bytes

    def test_every_prefix_waits(self):
        # Header, data and closing \r\n can each be cut anywhere by TCP
        raw = b"$6\r\na\r\nb c\r\n"
        for i in range(len(raw)):
            self.assertIsNone(self.read(raw[:i]), raw[:i])

    def test_data_complete_but_closing_crlf_missing(self):
        self.assertIsNone(self.read(b"$3\r\nhey"))
        self.assertIsNone(self.read(b"$3\r\nhey\r"))

    def test_max_length_waits_for_its_data(self):
        self.assertIsNone(self.read(b"$%d\r\n" % PROTO_MAX_BULK_LEN))

    # Garbage: can never become valid

    def test_closing_bytes_are_not_crlf(self):
        # The length was wrong: the stream is out of step
        for raw in (b"$3\r\nheyXY", b"$2\r\nhey\r\n", b"$3\r\nhe\r\n\r\n"):
            with self.subTest(raw=raw), self.assertRaises(ProtocolError):
                self.read(raw)

    def test_negative_lengths_are_rejected(self):
        # $-1 is null; a client can't send a null argument (Redis: "invalid bulk length")
        for raw in (b"$-1\r\n", b"$-2\r\n", b"$-1\r\n*1\r\n"):
            with self.subTest(raw=raw), self.assertRaises(ProtocolError):
                self.read(raw)

    def test_length_over_the_limit_is_rejected_before_any_data(self):
        with self.assertRaises(ProtocolError):
            self.read(b"$%d\r\n" % (PROTO_MAX_BULK_LEN + 1))
        with self.assertRaises(ProtocolError):
            self.read(b"$999999999999\r\n")

    def test_wrong_prefix(self):
        with self.assertRaises(ProtocolError):
            self.read(b"*3\r\nhey\r\n")

    def test_rbuf_is_not_modified(self):
        rbuf = bytearray(b"$3\r\nhey\r\n")
        before = bytes(rbuf)
        _read_bulk(rbuf, 0)
        self.assertEqual(rbuf, before)



class TestTryParse(unittest.TestCase):
    """try_parse frames one command: (args, consumed), None to wait, or ProtocolError."""

    def parse(self, raw: bytes):
        return try_parse(bytearray(raw))

    # Complete commands

    def test_echo(self):
        raw = b"*2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n"
        self.assertEqual(self.parse(raw), ([b"ECHO", b"hey"], 23))

    def test_ping(self):
        self.assertEqual(self.parse(b"*1\r\n$4\r\nPING\r\n"), ([b"PING"], 14))

    def test_args_are_bytes(self):
        args, _ = self.parse(resp_cmd(b"SET", b"k", b"v"))
        self.assertTrue(all(type(a) is bytes for a in args))

    def test_awkward_arguments(self):
        # empty, containing \r\n, every byte value
        args = [b"SET", b"", b"a\r\nb", bytes(range(256))]
        raw = resp_cmd(*args)
        self.assertEqual(self.parse(raw), (args, len(raw)))

    def test_many_arguments(self):
        args = [b"x%d" % i for i in range(1000)]
        raw = resp_cmd(*args)
        self.assertEqual(self.parse(raw), (args, len(raw)))

    def test_empty_command(self):
        # Redis accepts *0 and *-1 as an empty command and sends no reply
        self.assertEqual(self.parse(b"*0\r\n"), ([], 4))
        self.assertEqual(self.parse(b"*-1\r\n"), ([], 5))

    # Pipelining: consumed covers exactly one command

    def test_only_the_first_command_is_framed(self):
        ping = resp_cmd(b"PING")
        self.assertEqual(self.parse(ping + resp_cmd(b"ECHO", b"hi")), ([b"PING"], len(ping)))

    def test_consumed_lets_the_caller_walk_a_pipeline(self):
        # What process_read_buffer does: frame, delete consumed, repeat until None
        cmds = [[b"PING"], [b"ECHO", b"hey"], [b"SET", b"k", b"v"]]
        rbuf = bytearray(b"".join(resp_cmd(*c) for c in cmds))
        seen = []
        while (parsed := try_parse(rbuf)) is not None:
            args, consumed = parsed
            seen.append(args)
            del rbuf[:consumed]
        self.assertEqual(seen, cmds)
        self.assertEqual(rbuf, b"")

    def test_pipeline_ending_in_a_partial_command(self):
        rbuf = bytearray(resp_cmd(b"PING") + resp_cmd(b"ECHO", b"hey")[:10])
        args, consumed = try_parse(rbuf)
        del rbuf[:consumed]
        self.assertEqual(args, [b"PING"])
        self.assertIsNone(try_parse(rbuf))

    # Incomplete: wait for more bytes

    def test_every_prefix_waits(self):
        # However TCP cuts the command, it is framed only once it has fully arrived
        raw = resp_cmd(b"SET", b"", b"a\r\nb")
        for i in range(len(raw)):
            self.assertIsNone(self.parse(raw[:i]), raw[:i])
        self.assertIsNotNone(self.parse(raw))

    def test_missing_arguments_wait(self):
        self.assertIsNone(self.parse(b"*2\r\n$4\r\nECHO\r\n"))
        self.assertIsNone(self.parse(b"*3\r\n"))

    def test_max_args_waits_for_its_arguments(self):
        self.assertIsNone(self.parse(b"*%d\r\n" % MAX_ARGS))

    # Garbage: ProtocolError

    def test_not_an_array(self):
        for raw in (b"PING\r\n", b"GET / HTTP/1.1\r\n", b"$4\r\nPING\r\n"):
            with self.subTest(raw=raw), self.assertRaises(ProtocolError):
                self.parse(raw)

    def test_too_many_arguments_is_rejected_before_any_arrive(self):
        with self.assertRaises(ProtocolError):
            self.parse(b"*%d\r\n" % (MAX_ARGS + 1))

    def test_bad_argument_anywhere_is_an_error(self):
        # Earlier arguments being fine doesn't help: the stream is out of step
        cases = (
            b"*2\r\n$4\r\nECHO\r\n:1\r\n",          # element isn't a bulk string
            b"*2\r\n$4\r\nECHO\r\n$-1\r\n",         # null argument
            b"*2\r\n$4\r\nECHO\r\n$3\r\nheyXY",     # wrong closing bytes
            b"*x\r\n",                                 # count isn't a number
        )
        for raw in cases:
            with self.subTest(raw=raw), self.assertRaises(ProtocolError):
                self.parse(raw)

    def test_rbuf_is_not_modified(self):
        rbuf = bytearray(resp_cmd(b"ECHO", b"hey") + resp_cmd(b"PING"))
        before = bytes(rbuf)
        try_parse(rbuf)
        self.assertEqual(rbuf, before)


class TestEncoders(unittest.TestCase):
    """Reply encoders append one RESP value to a bytearray."""

    def encode(self, fn, arg) -> bytes:
        out = bytearray()
        fn(out, arg)
        return bytes(out)

    def test_simple_string(self):
        self.assertEqual(self.encode(_encode_simple, b"PONG"), b"+PONG\r\n")
        self.assertEqual(self.encode(_encode_simple, b"OK"), b"+OK\r\n")

    def test_bulk_string(self):
        self.assertEqual(self.encode(_encode_bulk, b"hey"), b"$3\r\nhey\r\n")

    def test_empty_bulk_is_not_null(self):
        # $0 is the empty string; $-1 (null) is a different reply
        self.assertEqual(self.encode(_encode_bulk, b""), b"$0\r\n\r\n")

    def test_bulk_length_counts_bytes_not_characters(self):
        self.assertEqual(self.encode(_encode_bulk, "é".encode()), b"$2\r\n\xc3\xa9\r\n")

    def test_bulk_length_with_several_digits(self):
        self.assertEqual(self.encode(_encode_bulk, b"x" * 10000), b"$10000\r\n" + b"x" * 10000 + b"\r\n")

    def test_encoders_append(self):
        # A command's reply may already hold bytes (arrays later); never overwrite them
        out = bytearray(b"before")
        _encode_simple(out, b"PONG")
        _encode_bulk(out, b"hey")
        self.assertEqual(out, b"before+PONG\r\n$3\r\nhey\r\n")

    def test_integer(self):
        for n, expected in [(0, b":0\r\n"), (1798403907, b":1798403907\r\n"), (-1, b":-1\r\n"),
                            (2**63 - 1, b":9223372036854775807\r\n"), (-(2**63), b":-9223372036854775808\r\n")]:
            with self.subTest(n=n):
                self.assertEqual(self.encode(_encode_int, n), expected)

    def test_error(self):
        self.assertEqual(self.encode(_encode_err, "ERR boom"), b"-ERR boom\r\n")

    def test_error_newlines_become_spaces(self):
        # Error messages can quote client bytes; a \r\n inside would end the reply early
        # and let the rest pose as a second reply (Redis maps each to a space)
        self.assertEqual(self.encode(_encode_err, "ERR a\r\n+OK"), b"-ERR a  +OK\r\n")
        self.assertEqual(self.encode(_encode_err, "ERR a\nb\rc"), b"-ERR a b c\r\n")

    def test_error_appends(self):
        out = bytearray(b"+PONG\r\n")
        _encode_err(out, "ERR x")
        self.assertEqual(out, b"+PONG\r\n-ERR x\r\n")

    def test_null(self):
        out = bytearray()
        _encode_null(out)
        self.assertEqual(out, b"$-1\r\n")

    def test_null_is_not_an_empty_string(self):
        # A missing key ($-1) and a key holding "" ($0) must look different to a client
        null, empty = bytearray(), bytearray()
        _encode_null(null)
        _encode_bulk(empty, b"")
        self.assertNotEqual(null, empty)

    def test_null_appends(self):
        out = bytearray(b"+OK\r\n")
        _encode_null(out)
        self.assertEqual(out, b"+OK\r\n$-1\r\n")

    def test_a_null_reply_is_not_a_valid_request_argument(self):
        # Servers may answer "no value"; clients may not send one
        out = bytearray()
        _encode_null(out)
        with self.assertRaises(ProtocolError):
            _read_bulk(out, 0)

    def test_bulk_round_trips_through_the_parser(self):
        # Writing and reading are mirrors: _read_bulk gets back exactly what _encode_bulk wrote
        for value in (b"hey", b"", b"a\r\nb c", bytes(range(256)), "é".encode()):
            with self.subTest(value=value):
                out = bytearray()
                _encode_bulk(out, value)
                self.assertEqual(_read_bulk(out, 0), (value, len(out)))


class TestEncodeRdb(unittest.TestCase):
    """The RDB file after +FULLRESYNC: $<len>\r\n and the file's bytes, and nothing after them.
    It borrows a bulk string's header but has no \r\n at the end (stage CF8)."""

    def encode(self, b: bytes) -> bytes:
        out = bytearray()
        _encode_rdb(out, b)
        return bytes(out)

    def test_header_then_bytes_with_no_crlf_after(self):
        self.assertEqual(self.encode(b"REDIS0012"), b"$9\r\nREDIS0012")

    def test_the_length_counts_bytes_including_crlf_inside_the_file(self):
        self.assertEqual(self.encode(b"a\r\nb"), b"$4\r\na\r\nb")

    def test_appends_to_what_is_there(self):
        out = bytearray(b"+FULLRESYNC x 0\r\n")
        _encode_rdb(out, b"abc")
        self.assertEqual(out, b"+FULLRESYNC x 0\r\n$3\r\nabc")


class TestEncodeArray(unittest.TestCase):
    """_encode_array writes only the header *<n>\r\n; the caller appends the n elements
    with any encoder, including _encode_array itself for arrays inside arrays."""

    def header(self, n: int) -> bytes:
        out = bytearray()
        _encode_array(out, n)
        return bytes(out)

    def test_header_only(self):
        self.assertEqual(self.header(2), b"*2\r\n")

    def test_empty_array(self):
        # CONFIG GET with a name that matches nothing
        self.assertEqual(self.header(0), b"*0\r\n")

    def test_count_with_several_digits(self):
        # The count is ASCII digits, not raw bytes (bytes(12) would be twelve zero bytes)
        self.assertEqual(self.header(12), b"*12\r\n")
        self.assertEqual(self.header(1_000_000), b"*1000000\r\n")

    def test_appends(self):
        out = bytearray(b"before")
        _encode_array(out, 1)
        self.assertEqual(out, b"before*1\r\n")

    def test_config_get_reply_matches_redis(self):
        # Recorded from redis-server 8.4: CONFIG GET dir
        out = bytearray()
        _encode_array(out, 2)
        _encode_bulk(out, b"dir")
        _encode_bulk(out, b"/opt/homebrew/var/db/redis")
        self.assertEqual(out, b"*2\r\n$3\r\ndir\r\n$26\r\n/opt/homebrew/var/db/redis\r\n")

    def test_elements_of_different_kinds(self):
        # Recorded from redis-server 8.4: MULTI, PING, GET <missing key>, EXEC
        out = bytearray()
        _encode_array(out, 2)
        _encode_simple(out, b"PONG")
        _encode_null(out)
        self.assertEqual(out, b"*2\r\n+PONG\r\n$-1\r\n")

    def test_arrays_inside_arrays(self):
        # XRANGE's shape: entries, each [id, [field, value, ...]]
        out = bytearray()
        _encode_array(out, 1)
        _encode_array(out, 2)
        _encode_bulk(out, b"1-0")
        _encode_array(out, 2)
        _encode_bulk(out, b"f")
        _encode_bulk(out, b"v")
        self.assertEqual(out, b"*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n")

    def test_parser_reads_back_an_array_of_bulk_strings(self):
        # The encoder is the mirror of try_parse: requests are arrays of bulk strings
        items = [b"CONFIG", b"GET", b"", b"\r\n", bytes(range(256))]
        out = bytearray()
        _encode_array(out, len(items))
        for item in items:
            _encode_bulk(out, item)
        self.assertEqual(try_parse(out), (items, len(out)))


class TestParseInt(unittest.TestCase):
    """_parse_int reads a strict int64 the way Redis's string2ll does: an int or None.
    Every rejection below was checked against Redis 8.4 ("value is not an integer or out of range")."""

    def test_plain_integers(self):
        for raw, value in ((b"0", 0), (b"7", 7), (b"10", 10), (b"100", 100), (b"-7", -7), (b"-100", -100)):
            with self.subTest(raw=raw):
                self.assertEqual(_parse_int(raw), value)

    def test_int64_limits(self):
        self.assertEqual(_parse_int(b"9223372036854775807"), 2**63 - 1)
        self.assertEqual(_parse_int(b"-9223372036854775808"), -(2**63))

    def test_just_outside_int64(self):
        self.assertIsNone(_parse_int(b"9223372036854775808"))
        self.assertIsNone(_parse_int(b"-9223372036854775809"))
        self.assertIsNone(_parse_int(b"99999999999999999999"))

    def test_what_int_accepts_but_redis_rejects(self):
        for raw in (b"+100", b" 100", b"100 ", b"1_0", b"100\n", b"\t1"):
            with self.subTest(raw=raw):
                self.assertIsNone(_parse_int(raw))

    def test_leading_zeros(self):
        for raw in (b"007", b"-007", b"00", b"-0", b"01"):
            with self.subTest(raw=raw):
                self.assertIsNone(_parse_int(raw))

    def test_not_numbers(self):
        for raw in (b"", b"-", b"--1", b"1-", b"abc", b"1.5", b"1e3", b"0x10"):
            with self.subTest(raw=raw):
                self.assertIsNone(_parse_int(raw))

if __name__ == "__main__":
    unittest.main()
