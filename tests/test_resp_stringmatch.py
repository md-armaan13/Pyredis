"""Unit tests for pyredis/resp/stringmatch.py: Redis's glob matching. The full comparison with
real Redis is in test_resp_commands.TestKeys (tests/data/redis-8.4-keys-patterns.json)."""

import unittest

from pyredis.resp.stringmatch import compile_pattern, string_match


class TestStringMatch(unittest.TestCase):
    def check(self, pattern: bytes, matching: list[bytes], not_matching: list[bytes]):
        for key in matching:
            with self.subTest(pattern=pattern, key=key):
                self.assertTrue(string_match(pattern, key))
        for key in not_matching:
            with self.subTest(pattern=pattern, key=key):
                self.assertFalse(string_match(pattern, key))

    def test_literal(self):
        self.check(b"foo", [b"foo"], [b"fo", b"fooo", b"Foo", b""])

    def test_star_matches_any_run_including_none(self):
        self.check(b"f*", [b"f", b"fo", b"foo"], [b"", b"of"])
        self.check(b"*o", [b"o", b"foo"], [b"of"])
        self.check(b"a*b*c", [b"abc", b"aXbYc", b"abbbc", b"acbc"], [b"ab", b"acb"])

    def test_star_has_to_backtrack(self):
        # The first "b" isn't the one that lets the rest match
        self.check(b"*b?d", [b"abxbcd"], [b"abxbd"])

    def test_question_mark_is_exactly_one_byte(self):
        self.check(b"f?o", [b"foo", b"f\xffo"], [b"fo", b"fooo"])

    def test_class_range_and_negation(self):
        self.check(b"[bf]oo", [b"boo", b"foo"], [b"zoo"])
        self.check(b"[^f]oo", [b"boo", b"zoo"], [b"foo"])
        self.check(b"[a-c]", [b"a", b"b", b"c"], [b"d", b"-"])

    def test_reversed_range(self):
        self.check(b"[c-a]", [b"a", b"b", b"c"], [b"d"])

    def test_backslash_makes_the_next_byte_literal(self):
        self.check(b"a\\*b", [b"a*b"], [b"axb"])
        self.check(b"\\[x\\]", [b"[x]"], [b"x"])
        self.check(b"[\\]]", [b"]"], [b"\\"])

    def test_trailing_backslash_is_a_literal_backslash(self):
        self.check(b"a\\", [b"a\\"], [b"a"])

    def test_unclosed_class_runs_to_the_end_of_the_pattern(self):
        # Redis: "[foo" is the class {f, o}
        self.check(b"[foo", [b"f", b"o"], [b"foo", b"[foo"])
        self.check(b"[", [], [b"[", b"a"])

    def test_empty_class_matches_nothing_and_negated_empty_class_matches_anything(self):
        self.check(b"[]", [], [b"]", b"a"])
        self.check(b"[^]", [b"a", b"]"], [b"ab"])

    def test_empty_key_matches_only_the_empty_pattern(self):
        # Redis's matcher never matches "*" against an empty key (KEYS * lists it by skipping matching)
        self.check(b"", [b""], [b"a"])
        self.check(b"*", [b"a"], [b""])

    def test_bytes_that_are_not_utf8(self):
        self.check(b"\xff*", [b"\xff\x00"], [b"\xfe"])

    def test_compiled_pattern_can_be_reused(self):
        match = compile_pattern(b"h?llo")
        self.assertEqual([match(k) for k in (b"hello", b"hallo", b"hllo")], [True, True, False])


if __name__ == "__main__":
    unittest.main()
