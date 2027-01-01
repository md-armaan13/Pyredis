import select
import socket

from pyredis.resp.client import Client
from pyredis.resp.networking import (
    accept_new_connection,
    add_master_link,
    connection_io,
    next_timeout_ms,
    process_timers,
)


def run_event_loop(
    server_socket: socket.socket, master_sock: socket.socket | None = None
):

    poller = select.poll()

    # Now we register the server socket to the poller so that we can poll the connections to the server
    poller.register(server_socket, select.POLLIN)

    # Connection dictionary to keep track of active connections
    connections: dict[int, Client] = {}
    if master_sock is not None:
        add_master_link(master_sock, poller, connections)
    while True:
        # Polling for events
        events = poller.poll(next_timeout_ms())

        for fd, event in events:
            # new connection
            # we registered server_socket with the poller, so it returns a POLLIN event
            # on server_socket's fd when a client is waiting to connect. That lets us
            # identify that any event received on server_socket's fd means a new connection
            if fd == server_socket.fileno():
                accept_new_connection(server_socket, poller, connections)
            elif fd in connections:
                conn = connections[fd]

                connection_io(conn, event, poller, connections)

        process_timers(poller, connections)
