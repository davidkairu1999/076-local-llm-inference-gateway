"""Start a loopback gateway or run its genuine local HTTP demonstration."""

import argparse
import json
import socket
import sys


def main(argv=None):
    parser = argparse.ArgumentParser(description="Bounded local LLM inference gateway.")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="serve only on IPv4 loopback")
    serve.add_argument("--port", type=int, default=8076)
    serve.add_argument("--fd", type=int, help=argparse.SUPPRESS)
    commands.add_parser("demo", help="run actual cold, warm and streamed HTTP generation")
    args = parser.parse_args(argv)
    try:
        if args.command == "serve":
            import uvicorn

            from .api import create_app

            if not 0 <= args.port <= 65535:
                raise ValueError("port must be in [0, 65535]")
            if args.fd is not None:
                with socket.fromfd(args.fd, socket.AF_INET, socket.SOCK_STREAM) as listener:
                    if listener.getsockname()[0] != "127.0.0.1":
                        raise ValueError("inherited listener must be bound to IPv4 loopback")
            uvicorn.run(
                create_app(), host="127.0.0.1", port=args.port, fd=args.fd, access_log=False
            )
        else:
            from .demo import run_demo

            print(json.dumps(run_demo(), indent=2))
    except (OSError, ValueError, RuntimeError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
