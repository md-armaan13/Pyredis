"""Helpers for the RESP server's tests."""

import socket
import threading
import time
from unittest import mock

from tests.helpers import free_port


def fresh_server_state(test, **fields) -> None:
    """server_state (state.py) with every field at its default, except the ones given, for the
    length of the test; the old values come back afterwards. Call it before patching any field
    yourself: it resets them all.

    Its fields are patched, never the object itself: every module holds a reference to it,
    so a new object would only be seen by the test.
    """
    from pyredis.resp.state import ServerState, server_state

    test.enterContext(mock.patch.multiple(server_state, **{**vars(ServerState()), **fields}))


class _StopServer(Exception):
    pass


def resp_server_thread(test, **kwargs) -> socket.socket:
    """Start the RESP server on a thread and return a client connected to it.

    The server stops when the test ends. A loop left running would share resp.db with
    later tests and expire their keys on the real clock while they use a fake one.
    """
    from pyredis.resp import event_loop, server

    fresh_server_state(test)  # run_server sets fields: put them back afterwards
    port = free_port()
    stop = threading.Event()
    real_timers, real_loop = event_loop.process_timers, server.run_event_loop

    def process_timers(poller, connections):
        # Runs at the end of every pass of the loop: the place to stop it
        if stop.is_set():
            for conn in connections.values():
                conn.con_socket.close()
            raise _StopServer
        real_timers(poller, connections)

    def run_event_loop(server_socket, master_sock=None):
        with server_socket:
            try:
                real_loop(server_socket, master_sock)
            except _StopServer:
                pass

    for patcher in (
        mock.patch.object(event_loop, "process_timers", process_timers),
        mock.patch.object(server, "run_event_loop", run_event_loop),
    ):
        patcher.start()
        test.addCleanup(patcher.stop)

    thread = threading.Thread(target=server.run_server, kwargs={"port": port, **kwargs}, daemon=True)
    thread.start()

    def shut_down():
        stop.set()
        try:
            wake = socket.create_connection(("127.0.0.1", port), timeout=1)  # ends poll()
        except OSError:
            wake = None
        thread.join(5)
        if wake is not None:
            wake.close()
        test.assertFalse(thread.is_alive(), "the server thread did not stop")

    test.addCleanup(shut_down)

    deadline = time.time() + 3
    while True:
        try:
            client = socket.create_connection(("127.0.0.1", port), timeout=2)
            break
        except OSError:
            if time.time() > deadline:
                raise
            time.sleep(0.02)
    test.addCleanup(client.close)
    return client
