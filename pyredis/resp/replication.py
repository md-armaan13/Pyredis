"""Replication state, as in Redis's replication.c. Pyredis is a master for now; --replicaof
(the next stage) will make it a replica."""

import secrets
from pyredis.resp.config import config_int

g_master_host: str | None = None
g_master_port: int | None = None
g_master_replid: str = secrets.token_hex(20)
g_master_repl_offset: int = 0

def replication_info() -> bytes:
    """INFO's replication section: a heading, then key:value lines, each ending in CRLF."""
    role = "master" if g_master_host is None else "slave"
    return f"# Replication\r\nrole:{role}\r\nmaster_replid:{g_master_replid}\r\nmaster_repl_offset:{g_master_repl_offset}\r\n".encode()


def parse_replicaof(text: str) -> tuple[str, int] | None:
    """Parse --replicaof's argument, which is "host port" or "host"."""
    parts = text.split()
    host: str | None = None
    port: int | None = None
    if len(parts) != 2:
        raise ValueError("wrong number of arguments")
    if parts[0].lower() == "no" and parts[1].lower() == "one":
        return None
    try:
        host = parts[0]
        port = config_int(parts[1])
        if port is None or not 0 <= port <= 65535:
            raise ValueError("Invalid master port")
        return host, port
    except ValueError:
        raise ValueError("Invalid master port")


def replication_set_master(replicaof: str | None) -> None:
    """Set the master's host and port, or clear them if replicaof is None."""
    global g_master_host, g_master_port

    master_data = parse_replicaof(replicaof) if replicaof is not None else None
    if master_data is None:
        g_master_host = None
        g_master_port = None
    else:
        g_master_host, g_master_port = master_data
