import os

g_config: dict[bytes, bytes] = {
    b"dir": os.fsencode(
        os.getcwd()
    ),
    b"dbfilename": b"dump.rdb",
    # Save points, "seconds changes" pairs; Redis's default. Set through rdb_set_save_params
    b"save": b"3600 1 300 100 60 10000",
}
