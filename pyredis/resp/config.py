import os
import re

g_config: dict[bytes, bytes] = {
    b"dir": os.fsencode(os.getcwd()),
    b"dbfilename": b"dump.rdb",
    # Save points, "seconds changes" pairs; Redis's default. Set through rdb_set_save_params
    b"save": b"3600 1 300 100 60 10000",
}


_CONFIG_INT = re.compile(
    r"[+-]?[0-9]+"
)  # [0-9] is ASCII only (\d would take any script's digits)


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
