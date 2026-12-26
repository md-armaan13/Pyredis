import socket
import traceback


def run_server(host: str = "127.0.0.1", port: int = 6379):

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server_socket.bind((host, port))
    server_socket.listen(10)
    print(f"Server listening on {host}:{port}")

    while True:
        client_socket, client_address = server_socket.accept()
        print(f"Connection from {client_address}")
        # From here on there is a client socket, so finally can always close it
        try:
            chunk = client_socket.recv(4096)
            print(chunk)
            client_socket.sendall(b"+PONG\r\n")
        except ConnectionResetError as e:
            print(f"Connection reset by client: {e}")
        except BrokenPipeError as e:
            print(f"Broken pipe: {e}")
        except ConnectionAbortedError as e:
            print(f"Connection aborted: {e}")
        except Exception as e:
            print(f"Unexpected error: {e}")
            traceback.print_exc()
        finally:
            client_socket.close()
