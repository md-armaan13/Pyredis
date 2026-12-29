"""Replication state, as in Redis's replication.c. Pyredis is a master for now; --replicaof
(the next stage) will make it a replica."""

import secrets
import socket
from pyredis.resp.config import config_int
from pyredis.resp.protocol import _encode_array, _encode_bulk

REPL_TIMEOUT_S = 60
g_master_host: str | None = None
g_master_port: int | None = None
g_master_replid: str = secrets.token_hex(20)
g_master_repl_offset: int = 0
g_master_sock: socket.socket | None = None

g_replicas: list = []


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


def _send_command(sock: socket.socket, *args) -> None:
    # Send a command to a client, and wait for its response. The client must be in the
    # "reading" state, and will be left in the "reading" state. The command is sent as a
    # RESP array, with the first element being the command name (as a bulk string) and the
    # rest being the arguments (as bulk strings)
    data = bytearray()
    _encode_array(data, len(args))
    for arg in args:
        _encode_bulk(data, arg)
    sock.sendall(data)


def _read_line(sock) -> bytes:
    data = bytearray()
    while not data.endswith(b"\r\n"):
        byte = sock.recv(1)
        if not byte:
            raise ConnectionError("master closed the connection")
        data += byte
    return bytes(data[:-2])


def _send_and_read(conn, *args) -> bytes:
    _send_command(conn, *args)
    return _read_line(conn)


def replication_connect(listening_port: int) -> socket.socket | None:
    global g_master_sock, g_master_replid, g_master_repl_offset
    if g_master_host is None:
        return None
    print(f"Connecting to master {g_master_host}:{g_master_port}...")

    conn = None  # so a failure before the connection exists has nothing to close
    try:
        conn = socket.create_connection(
            (g_master_host, g_master_port), timeout=REPL_TIMEOUT_S
        )
        reply = _send_and_read(conn, b"PING")
        if reply[:1] != b"+":
            print(f"Error reply to PING from master: {reply.decode(errors='replace')}")
            conn.close()
            return None
        print("Master replied to PING, replication can continue")
        reply = _send_and_read(
            conn, b"REPLCONF", b"listening-port", str(listening_port).encode()
        )
        if reply[:1] == b"-":
            print(
                f"(Non critical) Master does not understand REPLCONF: {reply.decode(errors='replace')}"
            )
        reply = _send_and_read(conn, b"REPLCONF", b"capa", b"psync2")
        if reply[:1] == b"-":
            print(
                f"(Non critical) Master does not understand REPLCONF: {reply.decode(errors='replace')}"
            )

        print("Partial resynchronization not possible (no cached master)")
        reply = _send_and_read(conn, b"PSYNC", b"?", b"-1")
        print(f"Master replied to PSYNC: {reply.decode(errors='replace')}")
        if reply.startswith(b"+FULLRESYNC"):
            parts = reply.split(b" ")
            offset = (
                config_int(parts[2].decode(errors="replace"))
                if len(parts) == 3
                else None
            )
            if len(parts) == 3 and len(parts[1]) == 40 and offset is not None:
                g_master_replid, g_master_repl_offset = parts[1].decode(), offset
                print(
                    f"Full resync from master: {g_master_replid}:{g_master_repl_offset}"
                )
            else:
                print("Master replied with wrong +FULLRESYNC syntax.")
        else:
            print(
                f"Unexpected reply to PSYNC from master: {reply.decode(errors='replace')}"
            )
            conn.close()
            return None
        g_master_sock = conn
        return conn

    except OSError as e:
        print(f"Unable to connect to MASTER: {e}")
        if conn is not None:
            conn.close()
        return None


def replication_fullresync_reply() -> bytes:
    """The text of the +FULLRESYNC reply: this server's replication ID and offset, read now."""
    return f"FULLRESYNC {g_master_replid} {g_master_repl_offset}".encode()


def replication_continue_reply() -> bytes:
    """The text of the +CONTINUE reply: this server's replication ID, read now."""
    return f"CONTINUE {g_master_replid}".encode()


def replication_try_partial(replid: bytes, offset: int) -> bool:
    """Can a replica continue from offset instead of loading a whole new RDB file?

    Redis's masterTryPartialResynchronization: only if it names our history and the bytes
    from offset on are still in the backlog. The ID is compared as bytes: it came from a
    client, so it may not be valid UTF-8.
    """
    if replid != g_master_replid.encode():
        return False
    # The backlog check goes here (first_byte_offset <= offset <= first_byte_offset +
    # histlen). Pyredis has no backlog yet, so nothing can be resent from offset
    return False
