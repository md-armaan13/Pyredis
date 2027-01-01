"""Replication, as in Redis's replication.c: the replica's handshake with its master, and the
master's answers. The state it works on is in server_state (state.py)."""

import socket
import os
from pyredis.resp.client import (
    REPL_ONLINE,
    REPL_SEND_BULK,
    REPL_WAIT_BGSAVE_END,
    REPL_WAIT_BGSAVE_START,
    Client,
)
from pyredis.resp.config import config_int
from pyredis.resp.db import db_flush
from pyredis.resp.protocol import _encode_array, _encode_bulk, _parse_int
from pyredis.resp.rdb import (
    RDBError,
    rdb_child_running,
    rdb_load,
    rdb_parse,
    rdb_path,
    rdb_save_background,
)
from pyredis.resp.state import server_state

REPL_TIMEOUT_S = 60
RDB_CHUNK_SIZE = 16 * 1024


def replication_info() -> bytes:
    """INFO's replication section: a heading, then key:value lines, each ending in CRLF."""
    role = "master" if server_state.master_host is None else "slave"
    return f"# Replication\r\nrole:{role}\r\nmaster_replid:{server_state.master_replid}\r\nmaster_repl_offset:{server_state.master_repl_offset}\r\n".encode()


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
    master_data = parse_replicaof(replicaof) if replicaof is not None else None
    if master_data is None:
        server_state.master_host = None
        server_state.master_port = None
    else:
        server_state.master_host, server_state.master_port = master_data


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


def _build_command(*args: bytes) -> bytes:
    """Build a command as a RESP array, with the first element being the command name (as a
    bulk string) and the rest being the arguments (as bulk strings)."""
    data = bytearray()
    _encode_array(data, len(args))
    for arg in args:
        _encode_bulk(data, arg)
    return bytes(data)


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
    if server_state.master_host is None:
        return None
    print(
        f"Connecting to master {server_state.master_host}:{server_state.master_port}..."
    )

    conn = None  # so a failure before the connection exists has nothing to close
    try:
        conn = socket.create_connection(
            (server_state.master_host, server_state.master_port), timeout=REPL_TIMEOUT_S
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
        replid, offset = server_state.master_replid, server_state.master_repl_offset
        print(f"Master replied to PSYNC: {reply.decode(errors='replace')}")
        if reply.startswith(b"+FULLRESYNC"):
            parts = reply.split(b" ")
            parsed_offset = (
                config_int(parts[2].decode(errors="replace"))
                if len(parts) == 3
                else None
            )
            if len(parts) == 3 and len(parts[1]) == 40 and parsed_offset is not None:
                replid, offset = (
                    parts[1].decode(),
                    parsed_offset,
                )
                print(f"Full resync from master: {replid}:{offset}")
            else:
                print("Master replied with wrong +FULLRESYNC syntax.")
        else:
            print(
                f"Unexpected reply to PSYNC from master: {reply.decode(errors='replace')}"
            )
            conn.close()
            return None
        rdb_data = _read_rdb_payload(conn)
        entries = rdb_parse(rdb_data)
        print("REPLICA sync: Flushing old data")
        db_flush()
        keys = rdb_load(entries)
        print(f"Loaded {keys} keys from master")
        server_state.master_sock = conn
        server_state.master_replid, server_state.master_repl_offset = replid, offset
        print("Replication handshake with master completed successfully")
        return conn

    except OSError as e:
        print(f"Unable to connect to MASTER: {e}")
        if conn is not None:
            conn.close()
        return None
    except RDBError as e:
        print(f"Failed trying to load the MASTER synchronization DB: {e}")
        if conn is not None:
            conn.close()
        return None


def replication_fullresync_reply() -> bytes:
    """The text of the +FULLRESYNC reply: this server's replication ID and offset, read now."""
    return f"FULLRESYNC {server_state.master_replid} {server_state.master_repl_offset}".encode()


def replication_continue_reply() -> bytes:
    """The text of the +CONTINUE reply: this server's replication ID, read now."""
    return f"CONTINUE {server_state.master_replid}".encode()


def replication_try_partial(replid: bytes, offset: int) -> bool:
    """Can a replica continue from offset instead of loading a whole new RDB file?

    Redis's masterTryPartialResynchronization: only if it names our history and the bytes
    from offset on are still in the backlog. The ID is compared as bytes: it came from a
    client, so it may not be valid UTF-8.
    """
    if replid != server_state.master_replid.encode():
        return False
    # The backlog check goes here (first_byte_offset <= offset <= first_byte_offset +
    # histlen). Pyredis has no backlog yet, so nothing can be resent from offset
    return False


def replication_start_pending_fork() -> list[Client]:
    """Start a BGSAVE for SYNC with replicas, if needed."""

    if rdb_child_running():
        return []

    replicas = [
        conn
        for conn in server_state.replicas
        if conn.repl_state == REPL_WAIT_BGSAVE_START
    ]

    if len(replicas) == 0:
        return []

    print("Starting BGSAVE for SYNC with target: disk")

    try:
        rdb_save_background(rdb_path())
    except RDBError as e:
        print(f"BGSAVE failed: {e}")
        return replicas

    for conn in replicas:
        conn.repl_state = REPL_WAIT_BGSAVE_END

    return []


def replication_bgsave_done() -> tuple[list[Client], list[Client]]:
    """Called when a BGSAVE finishes. Return two lists of replicas: those that can now be sent
    the RDB file, and those that failed to open it."""
    replicas = [
        conn
        for conn in server_state.replicas
        if conn.repl_state == REPL_WAIT_BGSAVE_END
    ]

    if not server_state.lastbgsave_ok:
        return [], replicas

    successful = []
    failed = []
    for conn in replicas:
        f = None
        try:
            f = open(rdb_path(), "rb")
            file_size = os.fstat(f.fileno()).st_size
            conn.wbuf += b"$%d\r\n" % file_size
            conn.repl_file = f
            conn.repl_state = REPL_SEND_BULK
            successful.append(conn)
        except OSError as e:
            failed.append(conn)
            if f is not None:
                f.close()
            print(f"Unable to open RDB file: {e}")

    return successful, failed


def replication_next_rdb_chunk(conn) -> bool:
    """Read a chunk of RDB data from the replica's file and send it to the replica."""
    if conn.repl_file is None:
        return False

    chunk = conn.repl_file.read(RDB_CHUNK_SIZE)
    if len(chunk) == 0:
        conn.repl_file.close()
        conn.repl_file = None
        conn.repl_state = REPL_ONLINE
        print("Synchronization with replica succeeded")
        conn.wbuf += conn.repl_pending
        conn.repl_pending.clear()
        return bool(conn.wbuf)

    conn.wbuf += chunk
    return True


def replication_feed_replicas(argv: list[bytes]) -> None:
    """Send a command to all replicas that are online and not waiting for a BGSAVE."""
    data = _build_command(*argv)

    if len(server_state.replicas) > 0 and server_state.master_sock is None:
        server_state.master_repl_offset += len(data)

    for conn in server_state.replicas:
        if conn.repl_state == REPL_ONLINE:
            conn.wbuf += data
        elif (
            conn.repl_state == REPL_WAIT_BGSAVE_END or conn.repl_state == REPL_SEND_BULK
        ):
            conn.repl_pending += data


def _read_rdb_payload(conn) -> bytes:

    header = _read_line(conn).lstrip(b"\n")
    if header[0:1] != b"$":
        raise ConnectionError("Bad protocol from MASTER, the first byte is not '$'")

    length = _parse_int(header[1:])
    if length is None or length < 0:
        raise ConnectionError(
            "Bad protocol from MASTER, the length is not a positive integer"
        )
    print(f"Reading {length} bytes of RDB payload from MASTER...")
    remaining = length
    rdb_data = bytearray()
    while remaining > 0:
        chunk = conn.recv(min(remaining, RDB_CHUNK_SIZE))
        if not chunk:
            raise ConnectionError(
                "Master closed the connection while sending RDB payload"
            )
        rdb_data += chunk
        remaining -= len(chunk)

    return rdb_data


def replication_send_ack(master: Client) -> None:
    """Queue REPLCONF ACK <offset> on the master link: the bytes of the stream this replica has
    processed (Redis's replicationSendAck). The master never answers it."""
    master.wbuf += _build_command(
        b"REPLCONF", b"ACK", b"%d" % server_state.master_repl_offset
    )


def replication_count_acks(offset: int) -> int:
    """Count how many replicas have acknowledged at least offset bytes."""
    return sum(
        1
        for r in server_state.replicas
        if r.ack_offset >= offset and r.repl_state == REPL_ONLINE
    )


def replication_release_waiting(now: int) -> list[Client]:
    """Release replicas that have been waiting for a BGSAVE for too long."""

    clients_to_release = []
    for conn in server_state.waiting_clients:
        count = replication_count_acks(conn.woff)
        if count >= conn.wait_numreplicas or (
            conn.wait_deadline is not None and now >= conn.wait_deadline
        ):
            conn.blocked = False
            conn.add_reply_int(count)
            conn.wbuf += conn.reply
            conn.reply.clear()
            clients_to_release.append(conn)

    return clients_to_release


def replication_next_wait_deadline() -> int | None:
    """Return the timestamp of the next waiting replica that will timeout."""
    wait_deadline = None
    for conn in server_state.waiting_clients:
        if conn.wait_deadline is not None:
            if wait_deadline is None:
                wait_deadline = conn.wait_deadline
            else:
                wait_deadline = min(wait_deadline, conn.wait_deadline)
    return wait_deadline
