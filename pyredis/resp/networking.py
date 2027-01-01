import select
import socket

from pyredis.resp.client import STATE_DELETE, STATE_READ, STATE_WRITE, Client
from pyredis.resp.commands import process_command
from pyredis.resp.db import db_next_deadline, process_key_deletion
from pyredis.resp.protocol import ProtocolError, try_parse
from pyredis.resp.rdb import (
    rdb_check_child,
    rdb_child_running,
    rdb_cron,
    rdb_next_cron_ms,
)
from pyredis.resp.replication import (
    replication_bgsave_done,
    replication_feed_replicas,
    replication_next_rdb_chunk,
    replication_next_wait_deadline,
    replication_release_waiting,
    replication_send_ack,
    replication_start_pending_fork,
)
from pyredis.resp.state import server_state
from pyredis.utils import now_ms

MAX_WBUF = 64 * 1024  # 64 KiB
MAX_POLL_TIMEOUT_MS = (1 << 31) - 1
TCP_KEEPALIVE_S = 300  # Redis's tcp-keepalive default
CHILD_CHECK_INTERVAL_MS = 100
# A replica reports its offset to its master once a second (Redis's replicationCron); a Redis
# master drops a replica that has sent no ACK for repl-timeout (60 s)
REPL_ACK_INTERVAL_MS = 1000


def next_timeout_ms() -> int:
    """Return the number of milliseconds to sleep until the next event."""
    ttl_deadline = db_next_deadline()
    repl_wait_deadline = replication_next_wait_deadline()
    now = now_ms()
    timeout = -1
    if ttl_deadline is not None:
        timeout = max(0, ttl_deadline - now)
    if repl_wait_deadline is not None:
        wait_ms = max(0, repl_wait_deadline - now)
        timeout = wait_ms if timeout == -1 else min(timeout, wait_ms)
    if server_state.repl_next_ack_ms is not None:
        ack_ms = max(0, server_state.repl_next_ack_ms - now)
        timeout = ack_ms if timeout == -1 else min(timeout, ack_ms)
    if rdb_child_running():
        if timeout == -1:
            timeout = CHILD_CHECK_INTERVAL_MS
        else:
            timeout = min(timeout, CHILD_CHECK_INTERVAL_MS)
    # Wake when a save point falls due
    cron = rdb_next_cron_ms()
    if cron is not None:
        timeout = cron if timeout == -1 else min(timeout, cron)

    return min(timeout, MAX_POLL_TIMEOUT_MS)


def add_master_link(sock, poller, connections) -> Client:
    """Add a connection to the master, for replication. Returns the Client object."""
    sock.setblocking(False)
    conn = Client(sock)
    conn.is_master = True  # Mark this connection as the master link
    connections[conn.fd] = conn
    poller.register(conn.fd, select.POLLIN)
    server_state.repl_next_ack_ms = now_ms() + REPL_ACK_INTERVAL_MS
    return conn


def close_conn(
    conn: Client, poller: select.poll, connections: dict[int, Client]
) -> None:
    if conn in server_state.replicas:
        server_state.replicas.remove(conn)
        print("Connection closed: replica disconnected")
        if conn.repl_file is not None:
            conn.repl_file.close()
            conn.repl_file = None

    if conn.is_master:
        print("Connection with master lost")
        server_state.master_sock = None
        server_state.repl_next_ack_ms = None
    if conn in server_state.waiting_clients:
        server_state.waiting_clients.remove(conn)

    poller.unregister(conn.fd)
    conn.con_socket.close()
    del connections[conn.fd]


def _enable_keepalive(sock: socket.socket, interval: int = TCP_KEEPALIVE_S) -> None:
    """Detect dead peers like Redis's anetKeepAlive: first probe after `interval` seconds
    of silence, then every interval/3 seconds; 3 unanswered probes mark the socket broken.

    Option names differ by platform, so each is looked up at run time (C uses #ifdef).
    """
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    idle_opt = getattr(socket, "TCP_KEEPIDLE", None)  # Linux
    if idle_opt is None:
        idle_opt = getattr(socket, "TCP_KEEPALIVE", None)  # macOS
    if idle_opt is not None:
        sock.setsockopt(socket.IPPROTO_TCP, idle_opt, interval)
    intvl_opt = getattr(socket, "TCP_KEEPINTVL", None)
    if intvl_opt is not None:
        sock.setsockopt(socket.IPPROTO_TCP, intvl_opt, max(1, interval // 3))
    cnt_opt = getattr(socket, "TCP_KEEPCNT", None)
    if cnt_opt is not None:
        sock.setsockopt(socket.IPPROTO_TCP, cnt_opt, 3)


def fill_buffer(conn: Client) -> bool:
    """
    Returns True if bytes arrived. Returns False if none are waiting, or if the client
    closed: the caller has already answered every request read before this call.
    """
    try:
        # client ──network──▶ [ kernel receive buffer for fd 5 ] ──recv()──▶ your program (chunk)
        # 4096 means it's a maximum, not an exact amount. If only 20 bytes are waiting, you get 20.
        chunk = conn.con_socket.recv(4096)
    except BlockingIOError:
        # The kernel buffer is empty: wait for the next POLLIN
        return False
    if not chunk:
        # Connection closed by client. Anything left in rbuf is half a request that
        # can never be completed, so it is dropped with the connection
        conn.state = STATE_DELETE
        return False
    conn.rbuf.extend(chunk)
    return True


def accept_new_connection(
    server_socket: socket.socket, poller: select.poll, connections: dict[int, Client]
):
    try:
        # accept the connection
        con_socket, _ = server_socket.accept()

        try:
            _enable_keepalive(con_socket)
        except OSError as e:
            print("Error enabling TCP keepalive:", e)

        # mark it non-blocking
        con_socket.setblocking(False)

        conn = Client(con_socket)

        connections[conn.fd] = conn

        # register the connection with the poller use the same fd of connection we save in dict
        poller.register(conn.fd, select.POLLIN)

    except OSError as e:
        # BlockingIOError (no pending connection) or ConnectionAbortedError (client gave up before accept)
        if not isinstance(e, BlockingIOError):
            print("Accept error:", e)


def flush_buffer(conn: Client):
    # Keep sending until wbuf is empty or the kernel send buffer is full
    while conn.wbuf_sent < len(conn.wbuf):
        try:
            # memoryview slice sends from the offset without copying the remaining bytes.
            # The view is released before wbuf.clear() below, otherwise the resize would raise BufferError
            with memoryview(conn.wbuf) as view:
                sent = conn.con_socket.send(view[conn.wbuf_sent :])
        except BlockingIOError:
            # Kernel send buffer full: stay in STATE_WRITE and wait for POLLOUT
            return
        conn.wbuf_sent += sent

    # Everything sent (or wbuf was empty): go back to reading
    conn.wbuf_sent = 0
    conn.wbuf.clear()
    if replication_next_rdb_chunk(conn):
        return
    conn.state = STATE_READ


def process_read_buffer(conn: Client):
    while True:
        if conn.blocked:
            break
        if len(conn.wbuf) - conn.wbuf_sent > MAX_WBUF:
            print("Write buffer exceeds maximum allowed size")
            break

        try:
            parsed = try_parse(conn.rbuf)
        except ProtocolError as e:
            print("Error:", e)
            conn.state = STATE_DELETE
            return
        if parsed is None:
            # Not enough data yet, but replies for earlier messages may already be in wbuf
            break
        cmd, consumed = parsed

        # Execute the Command. Its reply collects in conn.reply first: if the command raises,
        # whatever it had written is dropped and the client gets one error instead
        conn.argv = cmd or []
        conn.reply.clear()
        try:
            process_command(conn)
        except Exception as e:
            print("Command error", e)
            conn.reply.clear()
            conn.add_reply_error("ERR internal error")

        del conn.rbuf[:consumed]  # Remove processed data from rbuf
        if not conn.is_master or conn.force_reply:
            conn.wbuf.extend(conn.reply)
        conn.force_reply = False
        if conn.is_master:
            server_state.master_repl_offset += consumed
        conn.reply.clear()

    # All replies for this batch are buffered, switch to write if there is anything to send
    if conn.wbuf:
        conn.state = STATE_WRITE


def process_and_flush(conn: Client):

    # while is here in order to process more data in rbuf if there is any
    # write a data in wbuf if there is any
    while True:
        process_read_buffer(conn)
        if conn.state != STATE_WRITE:
            return  # need more data, or connection marked for delete
        flush_buffer(conn)
        if conn.state != STATE_READ:
            return  # kernel send buffer full, wait for POLLOUT
        # wbuf fully drained: rbuf may still hold requests held back by MAX_WBUF,
        # and no POLLIN will come for them, so loop and process them now


def process_timers(poller: select.poll, connections: dict[int, Client]) -> None:
    now = now_ms()
    process_key_deletion(now)
    if rdb_check_child():
        replicas = replication_bgsave_done()
        if replicas:
            succ, failed = replicas
            for conn in succ:
                conn.state = STATE_WRITE
                poller.modify(conn.fd, select.POLLOUT)
            for conn in failed:
                close_conn(conn, poller, connections)

    for conn in replication_start_pending_fork():
        close_conn(conn, poller, connections)
    rdb_cron()  # after the check: a save that just finished frees the way for the next
    if server_state.get_ack_pending:
        replication_feed_replicas([b"REPLCONF", b"GETACK", b"*"])
        server_state.get_ack_pending = False
    waiting_clients = replication_release_waiting(now)
    for c in waiting_clients:
        server_state.waiting_clients.remove(c)
        c.wait_numreplicas = 0
        c.wait_deadline = None
        c.state = STATE_WRITE
        poller.modify(c.fd, select.POLLOUT)

    # A replica: tell the master how far it has got, once a second
    if (
        server_state.repl_next_ack_ms is not None
        and now >= server_state.repl_next_ack_ms
    ):
        for conn in connections.values():
            if conn.is_master:
                replication_send_ack(conn)
                if conn.state == STATE_READ:
                    conn.state = STATE_WRITE
                    poller.modify(conn.fd, select.POLLOUT)
        server_state.repl_next_ack_ms = now + REPL_ACK_INTERVAL_MS

    for conn in server_state.replicas:
        if conn.wbuf and conn.state == STATE_READ:
            conn.state = STATE_WRITE
            poller.modify(conn.fd, select.POLLOUT)


def connection_io(
    conn: Client, event: int, poller: select.poll, connections: dict[int, Client]
):

    # since event is a bit mask, and it can be combination of events, we need to check each event
    # so if POLLERR or POLLNVAL is set (alone or with other bits), treat it as an error
    # POLLHUP is not an error, it just means the client closed the connection

    if event & (select.POLLERR | select.POLLNVAL):
        # Socket error or invalid fd, nothing more can be done with this connection
        conn.state = STATE_DELETE

    # client is sending data and server is ready to read
    elif conn.state == STATE_READ:
        try:
            # The loop stops when the kernel buffer is empty, the client has closed,
            # the send buffer is full (STATE_WRITE) or the connection is marked for delete
            while conn.state == STATE_READ and fill_buffer(conn):
                process_and_flush(conn)

        except OSError as e:
            # ConnectionResetError, etc. Drop this client only, keep the server running
            print("Connection error:", e)
            conn.state = STATE_DELETE
    elif conn.state == STATE_WRITE:
        try:
            flush_buffer(conn)
            if conn.state == STATE_READ:
                # wbuf drained: handle requests left in rbuf by backpressure
                process_and_flush(conn)
        except OSError as e:
            # BrokenPipeError, ConnectionResetError, etc.
            print("Connection error:", e)
            conn.state = STATE_DELETE

    if conn.state == STATE_READ:
        poller.modify(conn.fd, select.POLLIN)
    elif conn.state == STATE_WRITE:
        poller.modify(conn.fd, select.POLLOUT)
    elif conn.state == STATE_DELETE:
        close_conn(conn, poller, connections)
