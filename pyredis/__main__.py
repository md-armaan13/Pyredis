import argparse
import os


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--protocol",
        choices=["resp", "binary"],
        default="resp",
        help="resp: the Redis protocol (default); binary: the book's protocol",
    )
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument("--dir", default=os.getcwd())
    parser.add_argument("--dbfilename", default="dump.rdb")

    args = parser.parse_args()

    # Import only the server that will run
    if args.protocol == "binary":
        from pyredis.binary.server import run_server
    else:
        from pyredis.resp.server import run_server

    print(f"Starting {args.protocol} server on port {args.port}")
    try:
        run_server(port=args.port, dir=args.dir, dbfilename=args.dbfilename)
    except KeyboardInterrupt:
        print("Server shutting down...")


if __name__ == "__main__":
    main()
