"""mcp-mux - share one MCP server between several MCP clients.

Give every client (Claude Code, Gemini CLI, Cursor, your scripts...) the same command:

    mcp-mux connect --name studio -- roblox-studio-mcp

The first one starts a background daemon that runs `roblox-studio-mcp` ONCE; every other client joins it.
The daemon exits a while after the last client leaves.

    mcp-mux serve   --name studio [options] -- <server command...>   run the daemon in the foreground
    mcp-mux connect --name studio [options] -- <server command...>   stdio bridge for one client (starts the daemon)

Options (serve, or connect when it starts the daemon):
    --serialize            one request at a time upstream (servers that break under concurrency)
    --exclusive PATTERN    tools only one client may use at a time, e.g. --exclusive 'start_stop_play'
                           (repeatable, glob patterns). The first caller gets a lease; others get a "busy" tool error.
    --lease 300            seconds a lease lasts after the holder's last exclusive call
    --timeout SECONDS      fail requests that take longer (0 = never)
    --idle-exit SECONDS    stop when no client is connected for this long (connect's default: 300)
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from typing import Optional

from . import __version__
from .addresses import default_address, parse


def _common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--name", default="default", help="names the shared daemon (default: 'default')")
    p.add_argument("--address", help="unix:/path.sock or tcp:127.0.0.1:PORT (default: from --name)")
    p.add_argument("--serialize", action="store_true")
    p.add_argument("--exclusive", action="append", default=[], metavar="PATTERN")
    p.add_argument("--lease", type=float, default=300.0, metavar="SECONDS")
    p.add_argument("--timeout", type=float, default=0.0, metavar="SECONDS")
    p.add_argument("command", nargs=argparse.REMAINDER, help="-- <server command...>")


def _address(args):
    return parse(args.address) if args.address else default_address(args.name)


def _command(args) -> list[str]:
    cmd = list(args.command)
    if cmd and cmd[0] == "--":
        cmd = cmd[1:]
    return cmd


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="mcp-mux", description="Share one MCP server between several MCP clients.",
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    p.add_argument("--version", action="version", version=f"mcp-mux {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("serve", help="run the daemon in the foreground")
    _common(s)
    s.add_argument("--idle-exit", type=float, default=0.0, metavar="SECONDS")
    s.add_argument("-v", "--verbose", action="store_true")

    c = sub.add_parser("connect", help="stdio bridge for one MCP client; starts the daemon when needed")
    _common(c)
    c.add_argument("--idle-exit", type=float, default=300.0, metavar="SECONDS")
    c.add_argument("--no-start", action="store_true", help="never start the daemon")
    c.add_argument("--log", help="daemon log file when this command starts it (default: next to the socket)")
    return p


def main(argv: Optional[list] = None) -> int:
    args = build_parser().parse_args(argv)
    address = _address(args)
    command = _command(args)

    if args.cmd == "serve":
        if not command:
            print("mcp-mux serve: give the server command after --", file=sys.stderr)
            return 2
        logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                            format="%(asctime)s mcp-mux %(levelname)s %(message)s", stream=sys.stderr)
        from .daemon import Mux, serve

        async def go() -> int:
            mux = Mux(command, serialize=args.serialize, exclusive=tuple(args.exclusive),
                      lease_seconds=args.lease, idle_exit=args.idle_exit, request_timeout=args.timeout)
            return await serve(address, mux)

        try:
            return asyncio.run(go())
        except KeyboardInterrupt:
            return 0

    # connect
    from .shim import run

    serve_args = ["--idle-exit", str(args.idle_exit), "--lease", str(args.lease), "--timeout", str(args.timeout)]
    if args.serialize:
        serve_args.append("--serialize")
    for pattern in args.exclusive:
        serve_args += ["--exclusive", pattern]
    serve_args += ["--", *command]
    log_path = args.log
    if log_path is None and address.kind == "unix":
        log_path = address.path + ".log"
    autostart = bool(command) and not args.no_start
    return run(address, serve_args, autostart, log_path)


if __name__ == "__main__":
    sys.exit(main())
