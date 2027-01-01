import os
import socket
import sys
import traceback

from pyredis.resp.event_loop import run_event_loop
from pyredis.resp.config import parse_save_params
from pyredis.resp.rdb import RDBError, load_rdb_file, rdb_path
from pyredis.resp.replication import replication_connect, replication_set_master
from pyredis.resp.state import server_state


def run_server(
    dir: str | None = None,
    dbfilename: str | None = None,
    save: str | None = None,
    host: str = "127.0.0.1",
    port: int = 6379,
    replicaof: str | None = None,
):

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server_socket.bind((host, port))
    server_socket.listen(10)

    server_socket.setblocking(False)
    # A setting that wasn't given keeps its default (state.py). os.fsencode gives back the
    # exact bytes of a path, even ones that aren't UTF-8
    if dir is not None:
        server_state.dir = os.fsencode(dir)
    if dbfilename is not None:
        server_state.dbfilename = os.fsencode(dbfilename)
    if save is not None:
        try:
            server_state.save_params = parse_save_params(save)
        except ValueError as e:
            # Like Redis: a bad setting stops the server before it serves anyone
            print(f"Fatal config error: save {save!r}: {e}", file=sys.stderr)
            raise SystemExit(1) from e
    if replicaof is not None:
        try:
            replication_set_master(replicaof)
        except ValueError as e:
            print(f"Fatal config error: replicaof {replicaof!r}: {e}", file=sys.stderr)
            raise SystemExit(1) from e
    # Like Redis, refuse to start on a file that can't be loaded rather than serve part of it
    try:
        loaded = load_rdb_file(rdb_path())
    except RDBError as e:
        print(f"Fatal error loading the DB: {e}. Exiting.", file=sys.stderr)
        raise SystemExit(1) from e
    print(f"DB loaded from disk: {loaded} keys")

    try:
        conn = replication_connect(port)
    except ConnectionError as e:
        print(f"Fatal error connecting to master: {e}. Exiting.")
        raise SystemExit(1) from e

    print(f"Server listening on {host}:{port}")
    run_event_loop(server_socket, conn)
