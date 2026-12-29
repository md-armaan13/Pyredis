"""A connected client, as Redis's client struct (server.h): its socket and buffers, the request
being run, and that request's reply.

Every command handler gets one argument, the client, as Redis's xxxCommand(client *c) does: the
request is c.argv, and the add_reply_* methods (Redis's addReply* in networking.c) write the
answer. A leaf module (it imports only protocol.py), so anything can import it at run time.
"""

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


class Client:
    def __init__(self, con_socket: socket.socket):
        self.con_socket = con_socket
        self.fd = con_socket.fileno()
        self.state = STATE_READ
        self.rbuf = bytearray()
        self.wbuf = bytearray()
        self.wbuf_sent = 0
        self.argv: list[bytes] = []
        self.reply = bytearray()
        # Replication: what a replica tells its master about itself (REPLCONF, PSYNC)
        self.is_replica = False
        self.listening_port: int | None = None
        self.ack_offset = 0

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
