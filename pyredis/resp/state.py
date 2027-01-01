"""The server's state in one shared object, like Redis's global `server` (server.h): its
settings, what it knows about its saves, and its place in replication.

Modules import the object (`from pyredis.resp.state import server_state`) and read its fields,
so they always see the current values. Change its fields; never replace the object, since every
module holds a reference to this one. Imports nothing from the project.
"""

import os
import secrets
import socket
import time
from dataclasses import dataclass, field


@dataclass
class ServerState:
    # Config: set by run_server from the command line, shown by CONFIG GET (config.py)
    dir: bytes = field(
        default_factory=lambda: os.fsencode(os.getcwd())
    )  # the path's exact bytes
    dbfilename: bytes = b"dump.rdb"
    # Redis's default save points: 3600 s and 1 change, 300 s and 100, or 60 s and 10000
    save_params: list[tuple[int, int]] = field(
        default_factory=lambda: [(3600, 1), (300, 100), (60, 10000)]
    )

    # Saves (rdb.py)
    lastsave: int = field(
        default_factory=lambda: int(time.time())
    )  # Unix time of the last successful save; startup counts as one
    dirty: int = 0  # changes since the last save (Redis's server.dirty)
    child_pid: int | None = None  # the background save's child, while one runs
    child_tmp: bytes | None = None  # the temp file that child writes
    dirty_before_bgsave: int = (
        0  # dirty when the child started: what a successful save covers
    )
    lastbgsave_ok: bool = (
        True  # did the last background save succeed (Redis's lastbgsave_status)
    )
    lastbgsave_try: int = 0  # Unix time (s) of the last background save attempt

    # Replication (replication.py)
    master_host: str | None = (
        None  # the master this server copies (--replicaof); None on a master
    )
    master_port: int | None = None
    master_replid: str = field(
        default_factory=lambda: secrets.token_hex(20)
    )  # this server's history ID
    master_repl_offset: int = 0  # how far into that history, in bytes
    master_sock: socket.socket | None = (
        None  # a replica's connection to its master, after the handshake
    )
    replicas: list = field(
        default_factory=list
    )  # a master's replicas: their Client objects

    waiting_clients: list = field(
        default_factory=list
    )  # clients blocked in WAIT, waiting for replicas to ack
    get_ack_pending: bool = False
    repl_next_ack_ms: int | None = (
        None  # a replica's next REPLCONF ACK (now_ms), while linked
    )


server_state = ServerState()
