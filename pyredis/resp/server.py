import socket
import traceback

from pyredis.resp.event_loop import run_event_loop


def run_server(host: str = "127.0.0.1", port: int = 6379):

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server_socket.bind((host, port))
    server_socket.listen(10)

    server_socket.setblocking(False)

    run_event_loop(server_socket)