import os
import socket
import traceback

from pyredis.resp.event_loop import run_event_loop
from pyredis.resp.config import g_config


def run_server(
    dir: str | None = None,
    dbfilename: str | None = None,
    host: str = "127.0.0.1",
    port: int = 6379,
):

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server_socket.bind((host, port))
    server_socket.listen(10)

    server_socket.setblocking(False)
    # A setting that wasn't given keeps its default from config.py.
    # os.fsencode gives back the exact bytes of a path, even ones that aren't UTF-8
    if dir is not None:
        g_config[b"dir"] = os.fsencode(dir)
    if dbfilename is not None:
        g_config[b"dbfilename"] = os.fsencode(dbfilename)

    print(f"Server listening on {host}:{port}")
    run_event_loop(server_socket)
