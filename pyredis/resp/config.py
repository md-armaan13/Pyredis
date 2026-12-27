import os

g_config: dict[bytes, bytes] = {
    b"dir": os.fsencode(
        os.getcwd()
    ),  # Redis's default: the directory it was started in
    b"dbfilename": b"dump.rdb",
}
