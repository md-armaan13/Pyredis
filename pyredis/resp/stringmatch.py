"""Glob-style pattern matching, the way Redis's stringmatchlen (util.c) does it for KEYS.

*       any run of bytes, including none
?       any one byte
[abc]   one of these bytes; [^abc] any other; [a-z] a range (either way round: [z-a])
\\x      the byte x itself, so \\* is a literal star; inside [...] too

Redis's corner cases are kept: a "[" with no "]" makes the rest of the pattern one class,
a trailing "\\" is a literal backslash, and the empty key matches only the empty pattern
(KEYS skips matching for a lone "*", which is how it still lists the empty key).
"""

from collections.abc import Callable

Matcher = Callable[[bytes], bool]

_STAR = object()  # a run of "*": any number of bytes

_BACKSLASH, _CARET, _CLOSE, _DASH = ord("\\"), ord("^"), ord("]"), ord("-")


def _parse_class(pattern: bytes, i: int) -> tuple[Callable[[int], bool], int]:
    # i is just past the "["; returns the class and the position after its "]"
    n = len(pattern)
    negate = i < n and pattern[i] == _CARET
    if negate:
        i += 1
    singles: set[int] = set()
    ranges: list[tuple[int, int]] = []
    while i < n:
        c = pattern[i]
        if c == _BACKSLASH and i + 1 < n:
            singles.add(pattern[i + 1])
            i += 2
        elif c == _CLOSE:
            i += 1
            break
        elif i + 2 < n and pattern[i + 1] == _DASH:
            lo, hi = sorted((c, pattern[i + 2]))
            ranges.append((lo, hi))
            i += 3
        else:
            singles.add(c)
            i += 1

    def matches(b: int) -> bool:
        hit = b in singles or any(lo <= b <= hi for lo, hi in ranges)
        return hit != negate

    return matches, i


def _parse(pattern: bytes) -> list:
    # One token per byte of the key it matches, or _STAR
    tokens: list = []
    i, n = 0, len(pattern)
    while i < n:
        c = pattern[i]
        if c == ord("*"):
            if not tokens or tokens[-1] is not _STAR:
                tokens.append(_STAR)
            i += 1
        elif c == ord("?"):
            tokens.append(lambda b: True)
            i += 1
        elif c == ord("["):
            token, i = _parse_class(pattern, i + 1)
            tokens.append(token)
        else:
            if c == _BACKSLASH and i + 1 < n:
                i += 1
                c = pattern[i]
            tokens.append(lambda b, c=c: b == c)
            i += 1
    return tokens


def compile_pattern(pattern: bytes) -> Matcher:
    """Parse the pattern once; the result tells whether a key matches it."""
    tokens = _parse(pattern)
    empty_pattern = pattern == b""

    def match(key: bytes) -> bool:
        if not key:
            return empty_pattern
        p = k = 0
        star_p, star_k = -1, 0  # the last star seen, and where in the key it started
        while k < len(key):
            if p < len(tokens) and tokens[p] is _STAR:
                star_p, star_k = p, k
                p += 1
            elif p < len(tokens) and tokens[p](key[k]):
                p += 1
                k += 1
            elif star_p >= 0:
                # Backtrack: let the last star swallow one more byte
                star_k += 1
                p, k = star_p + 1, star_k
            else:
                return False
        while p < len(tokens) and tokens[p] is _STAR:
            p += 1
        return p == len(tokens)

    return match


def string_match(pattern: bytes, key: bytes) -> bool:
    return compile_pattern(pattern)(key)
