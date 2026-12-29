"""Replication state, as in Redis's replication.c. Pyredis is a master for now; --replicaof
(the next stage) will make it a replica."""

g_role = "master"


def replication_info() -> bytes:
    """INFO's replication section: a heading, then key:value lines, each ending in CRLF."""
    return f"# Replication\r\nrole:{g_role}\r\n".encode()
