"""The settings: one shared Config object holding them, and how they are read (numbers the way
Redis's config reads them, the save setting) and shown by CONFIG GET.

Modules import the object (`from pyredis.resp.config import config`) and read its fields, so
they always see the current values. Change its fields; never replace the object, since every
module holds a reference to this one. Imports nothing from the project.
"""

import os
import re
from dataclasses import dataclass, field


@dataclass
class Config:
    # Set by run_server from the command line, shown by CONFIG GET (config_get below)
    dir: bytes = field(default_factory=lambda: os.fsencode(os.getcwd()))  # the path's exact bytes
    dbfilename: bytes = b"dump.rdb"
    # Redis's default save points: 3600 s and 1 change, 300 s and 100, or 60 s and 10000
    save_params: list[tuple[int, int]] = field(default_factory=lambda: [(3600, 1), (300, 100), (60, 10000)])


config = Config()

_CONFIG_INT = re.compile(r"[+-]?[0-9]+")  # [0-9] is ASCII only (\d would take any script's digits)


def config_int(word: str) -> int | None:
    """A number in a setting, read the way Redis reads config numbers (C's strtoll/strtol):
    an optional sign, then ASCII digits, using up the whole word. Leading zeros are fine
    ("+06379" is 6379). None if the word isn't one: int() alone would also take "6_379", a
    trailing newline, or digits from other scripts (Arabic-Indic, full-width). Ranges are
    the caller's to check.
    """
    if not _CONFIG_INT.fullmatch(word):
        return None
    return int(word)


def parse_save_params(text: str) -> list[tuple[int, int]]:
    """Read the save setting the way Redis's setConfigSaveOption does: "seconds changes"
    pairs, seconds at least 1 and changes at least 0; "" means no save points.

    Each word is a number as Redis reads config numbers (config_int): a sign and leading
    zeros are fine ("+60 01" is 60 1); "1.5", "6_0" or non-ASCII digits are not.
    Raises ValueError("Invalid save parameters").
    """
    words = text.split()  # like Redis: any run of whitespace separates words
    numbers = [config_int(w) for w in words]
    if len(words) % 2 or None in numbers:
        raise ValueError("Invalid save parameters")
    pairs = list(zip(numbers[0::2], numbers[1::2]))
    if any(seconds < 1 or changes < 0 for seconds, changes in pairs):
        raise ValueError("Invalid save parameters")
    return pairs


def format_save_params(pairs: list[tuple[int, int]]) -> bytes:
    """The save points as CONFIG GET save shows them: tidied, so "+60 01" reads "60 1"."""
    return " ".join(f"{seconds} {changes}" for seconds, changes in pairs).encode()


def config_get(name: bytes) -> bytes | None:
    """A setting's value as CONFIG GET shows it (name in lowercase), or None if Pyredis has no
    such setting. The names are listed one by one: a client's word must never reach an
    arbitrary attribute of the config object."""
    if name == b"dir":
        return config.dir
    if name == b"dbfilename":
        return config.dbfilename
    if name == b"save":
        return format_save_params(config.save_params)
    return None
