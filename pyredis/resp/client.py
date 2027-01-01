"""A connected client (Redis's client struct): its socket and buffers, the request being run
(argv) and its reply. Every command handler takes the client as its one argument, and answers
with the add_reply_* methods (Redis's addReply*). Imports only protocol.py."""

import socket

from pyredis.resp.protocol import (
    _encode_array,
    _encode_bulk,
    _encode_err,
    _encode_int,
    _encode_null,
    _encode_simple,
)

STATE_READ = 0
STATE_WRITE = 1
STATE_DELETE = 2

REPL_WAIT_BGSAVE_START = 1
REPL_WAIT_BGSAVE_END = 2
REPL_SEND_BULK = 3
REPL_ONLINE = 4


class Client:
    def __init__(self, con_socket: socket.socket):
        self.con_socket = con_socket
        self.is_master = False
        self.force_reply = False
        self.fd = con_socket.fileno()
        self.state = STATE_READ
        self.rbuf = bytearray()
        self.wbuf = bytearray()
        self.wbuf_sent = 0
        self.argv: list[bytes] = []
        self.reply = bytearray()
        # Replication: what a replica tells its master about itself (REPLCONF, PSYNC)
        self.listening_port: int | None = None
        self.ack_offset = 0
        self.woff = 0  # write offset
        self.repl_state: int | None = None
        self.repl_file = None
        self.repl_pending = bytearray()

        self.blocked = False
        self.wait_numreplicas = 0
        self.wait_deadline: int | None = None

    def add_reply_simple(self, s: bytes) -> None:
        """+<s>: only for words the server chooses (addReplyStatus)."""
        _encode_simple(self.reply, s)

    def add_reply_bulk(self, b: bytes) -> None:
        """$<len> and the bytes: for anything that came from a client (addReplyBulk)."""
        _encode_bulk(self.reply, b)

    def add_reply_error(self, msg: str) -> None:
        """-<msg>, with CR and LF replaced by spaces (addReplyError)."""
        _encode_err(self.reply, msg)

    def add_reply_int(self, n: int) -> None:
        """:<n> (addReplyLongLong)."""
        _encode_int(self.reply, n)

    def add_reply_null(self) -> None:
        """$-1: a missing value, not an empty one (addReplyNull)."""
        _encode_null(self.reply)

    def add_reply_array_len(self, n: int) -> None:
        """*<n>: the header of an array whose n items follow (addReplyArrayLen)."""
        _encode_array(self.reply, n)
