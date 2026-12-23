import select
import socket
import struct

from pyredis.commands import process_command
from pyredis.db import db_next_deadline, process_key_deletion
from pyredis.dlist import DNode, DList
from pyredis.protocol import ERR_2BIG, ERR_UNKNOWN, MAX_MSG_SIZE, _encode_err
from pyredis.utils import now_ms

MAX_WBUF = 64 * 1024  # 64 KiB
IDLE_TIMEOUT_MS = 5000
MAX_POLL_TIMEOUT_MS = (1 << 31) - 1

idle_list = DList()

STATE_READ = 0
STATE_WRITE = 1
STATE_DELETE = 2

class Conn(DNode):
    def __init__(self, con_socket: socket.socket):
        super().__init__()
        self.con_socket = con_socket
        self.fd = con_socket.fileno()
        self.state = STATE_READ
        self.rbuf = bytearray()
        self.wbuf = bytearray()
        self.wbuf_sent = 0
        self.last_active_ms = now_ms()

def next_timeout_ms() -> int:
    """Return the number of milliseconds to sleep until the next event."""
    conn = idle_list.front()
    ttl_deadline = db_next_deadline()
    now = now_ms()
    timeout = -1
    if conn is None and ttl_deadline is None:
        return timeout                  # no connections: sleep until something happens
    if conn is None:
        timeout = max(0, ttl_deadline - now)
    elif ttl_deadline is None:
        timeout = max(0, conn.last_active_ms + IDLE_TIMEOUT_MS - now)
    else:
        conn_deadline = conn.last_active_ms + IDLE_TIMEOUT_MS
        timeout = min(max(0, conn_deadline - now), max(0, ttl_deadline - now))
    return min(timeout, MAX_POLL_TIMEOUT_MS)

def close_conn(conn: Conn, poller: select.poll, connections: dict[int, Conn]) -> None:
    poller.unregister(conn.fd)
    conn.con_socket.close()
    idle_list.detach(conn)
    del connections[conn.fd]

def process_timers(poller: select.poll, connections: dict[int, Conn]) -> None:
    now  = now_ms()
    while True:
        conn = idle_list.front()
        if conn is None:
            break
        if conn.last_active_ms + IDLE_TIMEOUT_MS > now:
            break
        close_conn(conn, poller, connections)

    process_key_deletion(now)

def fill_buffer(conn: Conn) -> bool:

    # The kernel buffer may hold more than 4096 bytes, so the loop keeps calling recv until the buffer is empty. On a non-blocking socket, an empty buffer means recv raises BlockingIOError
    while True:
        try:
            # client ──network──▶ [ kernel receive buffer for fd 5 ] ──recv()──▶ your program (chunk)
            # 4096 means it's a maximum, not an exact amount. If only 20 bytes are waiting, you get 20.
            chunk = conn.con_socket.recv(4096)
            if not chunk:
                # Connection closed by client
                conn.state = STATE_DELETE
                return False

            conn.rbuf.extend(chunk)
        except BlockingIOError:
            # stop reading when no more data is available
            break

    return True


def accept_new_connection(
    server_socket: socket.socket, poller: select.poll, connections: dict[int, Conn]
):
    try:
        # accept the connection
        con_socket, _ = server_socket.accept()

        # mark it non-blocking
        con_socket.setblocking(False)

        conn = Conn(con_socket)

        connections[conn.fd] = conn
        idle_list.push_back(conn)

        # register the connection with the poller use the same fd of connection we save in dict
        poller.register(conn.fd, select.POLLIN)

    except OSError as e:
        # BlockingIOError (no pending connection) or ConnectionAbortedError (client gave up before accept)
        if not isinstance(e, BlockingIOError):
            print("Accept error:", e)


def flush_buffer(conn: Conn):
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
    conn.state = STATE_READ
    conn.wbuf_sent = 0
    conn.wbuf.clear()


def process_read_buffer(conn: Conn):
    if len(conn.rbuf) < 4:
        # Not enough data to read the length header
        return

    while len(conn.rbuf) >= 4:
        # Unpack length (little-endian uint32)
        if len(conn.wbuf) - conn.wbuf_sent > MAX_WBUF:
            print("Write buffer exceeds maximum allowed size")
            break

        length = struct.unpack("<I", conn.rbuf[:4])[0]

        if length > MAX_MSG_SIZE:
            print("Error: Message length exceeds maximum allowed size")
            conn.state = STATE_DELETE
            return

        if len(conn.rbuf) < 4 + length:
            # Not enough data yet, but replies for earlier messages may already be in wbuf
            break

        payload = bytes(conn.rbuf[4 : 4 + length])
        # print("Received payload:", payload.decode('utf-8', errors='replace'))

        # Execute the Command
        data = bytearray()
        try:
            process_command(payload, data)
        except Exception as e:
            print("Command error", e)
            data.clear()
            _encode_err(data, ERR_UNKNOWN, "internal error")

        if len(data) > MAX_MSG_SIZE:
            print("Error: Response length exceeds maximum allowed size")
            data.clear()
            _encode_err(data, ERR_2BIG, "response too large")

        del conn.rbuf[: 4 + length]  # Remove processed data from rbuf

        conn.wbuf.extend(struct.pack("<I", len(data)))
        conn.wbuf.extend(data)

    # All replies for this batch are buffered, switch to write if there is anything to send
    if conn.wbuf:
        conn.state = STATE_WRITE


def process_and_flush(conn: Conn):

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


def connection_io(
    conn: Conn, event: int, poller: select.poll, connections: dict[int, Conn]
):

    # since event is a bit mask, and it can be combination of events, we need to check each event
    # so if POLLERR or POLLNVAL is set (alone or with other bits), treat it as an error
    # POLLHUP is not an error, it just means the client closed the connection
    conn.last_active_ms = now_ms()
    idle_list.detach(conn)
    idle_list.push_back(conn)

    if event & (select.POLLERR | select.POLLNVAL):
        # Socket error or invalid fd, nothing more can be done with this connection
        conn.state = STATE_DELETE

    # client is sending data and server is ready to read
    elif conn.state == STATE_READ:
        try:
            # fill the buffer with bytes received from the client so that no bytes are lost and process them sequentially
            buffer_ready = fill_buffer(conn)

            # buffer_ready can be False when the client closes the connection midway so we delete the connection and clean buffer
            if buffer_ready:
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
