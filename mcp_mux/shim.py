"""`mcp-mux connect`: the command an MCP client runs. It pipes stdio to the daemon and starts the daemon if needed."""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
from typing import Optional

from .addresses import Address, connect


def _start_daemon(address: Address, serve_args: list[str], log_path: Optional[str]) -> None:
    cmd = [sys.executable, "-m", "mcp_mux", "serve", "--address", str(address), *serve_args]
    log = open(log_path, "ab") if log_path else subprocess.DEVNULL
    kwargs: dict = {"stdin": subprocess.DEVNULL, "stdout": log, "stderr": log}
    if os.name == "nt":  # pragma: no cover
        kwargs["creationflags"] = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP  # type: ignore[attr-defined]
    else:
        kwargs["start_new_session"] = True
    env = dict(os.environ)
    pkg_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env["PYTHONPATH"] = pkg_root + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    subprocess.Popen(cmd, env=env, **kwargs)


def open_session(address: Address, serve_args: list[str], autostart: bool, log_path: Optional[str],
                 wait: float = 60.0):
    try:
        return connect(address)
    except OSError:
        if not autostart:
            raise
    _start_daemon(address, serve_args, log_path)
    deadline = time.monotonic() + wait
    delay = 0.05
    while True:
        try:
            return connect(address)
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(delay)
            delay = min(delay * 1.5, 0.5)


def run(address: Address, serve_args: list[str], autostart: bool, log_path: Optional[str]) -> int:
    try:
        sock = open_session(address, serve_args, autostart, log_path)
    except OSError as e:
        print(f"mcp-mux: cannot reach {address}: {e}", file=sys.stderr)
        return 1

    stdin = sys.stdin.buffer
    stdout = sys.stdout.buffer

    def pump_in() -> None:
        try:
            while True:
                line = stdin.readline()
                if not line:
                    break
                sock.sendall(line)
        except OSError:
            pass
        finally:
            try:
                sock.shutdown(1)  # SHUT_WR: the daemon sees the end of this session
            except OSError:
                pass

    threading.Thread(target=pump_in, daemon=True).start()
    f = sock.makefile("rb")
    try:
        for line in f:
            stdout.write(line)
            stdout.flush()
    except OSError:
        pass
    return 0
