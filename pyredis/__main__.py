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
    parser.add_argument(
        "--save",
        action="append",
        help='save points: "seconds changes ..." (default "3600 1 300 100 60 10000"; "" turns '
        "them off). Several --save flags add up, as in Redis",
    )
    parser.add_argument(
        "--replicaof", nargs="+", help='"host port" of the master to copy, or "no one"'
    )

    args = parser.parse_args()

    # Import only the server that will run
    if args.protocol == "binary":
        from pyredis.binary.server import run_server
    else:
        from pyredis.resp.server import run_server

    print(f"Starting {args.protocol} server on port {args.port}")
    try:
        if args.protocol == "binary":
            run_server(port=args.port)  # the book's server keeps nothing on disk
        else:
            save = None if args.save is None else " ".join(args.save)
            replicaof = None if args.replicaof is None else " ".join(args.replicaof)
            run_server(
                port=args.port,
                dir=args.dir,
                dbfilename=args.dbfilename,
                save=save,
                replicaof=replicaof,
            )
    except KeyboardInterrupt:
        print("Server shutting down...")


if __name__ == "__main__":
    main()
