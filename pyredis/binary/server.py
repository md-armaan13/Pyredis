import socket

from pyredis.binary.event_loop import run_event_loop


def run_server(host: str = "127.0.0.1", port: int = 6379):

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server_socket.bind((host, port))
    server_socket.listen(10)

    server_socket.setblocking(False)

    run_event_loop(server_socket)


def __main__():
    try:
        print("Starting server on 127.0.0.1:6379")
        run_server()
    except KeyboardInterrupt:
        print("Server shutting down...")
    except Exception as e:
        print("Error:", e)


if __name__ == "__main__":
    __main__()
