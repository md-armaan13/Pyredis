import os

g_config: dict[bytes, bytes] = {
    b"dir": os.fsencode(
        os.getcwd()
    ),
    b"dbfilename": b"dump.rdb",
}
