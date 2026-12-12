"""Where the daemon listens: a Unix socket (default on Linux/macOS) or a localhost TCP port (any OS).

    unix:/tmp/studio.sock    or just  /tmp/studio.sock
    tcp:127.0.0.1:7777       or just  127.0.0.1:7777  /  7777

Only one daemon may serve an address. On Unix sockets a lock file next to the socket guarantees it, even when two
clients try to start the daemon at the same moment.
"""

from __future__ import annotations

import asyncio
import os
import socket
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Address:
    kind: str  # "unix" | "tcp"
    path: str = ""
    host: str = "127.0.0.1"
    port: int = 0
    _lock_fh: object = field(default=None, repr=False, compare=False)

    def __str__(self) -> str:
        return f"unix:{self.path}" if self.kind == "unix" else f"tcp:{self.host}:{self.port}"

    def cleanup(self) -> None:
        if self.kind == "unix":
            try:
                os.unlink(self.path)
            except OSError:
                pass
        if self._lock_fh is not None:
            try:
                self._lock_fh.close()  # type: ignore[attr-defined]
            except OSError:
                pass


def parse(text: str) -> Address:
    t = text.strip()
    if t.startswith("unix:"):
        return Address("unix", path=os.path.abspath(os.path.expanduser(t[5:])))
    if t.startswith("tcp:"):
        t = t[4:]
        host, _, port = t.rpartition(":")
        return Address("tcp", host=host or "127.0.0.1", port=int(port))
    if t.isdigit():
        return Address("tcp", port=int(t))
    if "/" in t or "\\" in t or t.endswith(".sock"):
        return Address("unix", path=os.path.abspath(os.path.expanduser(t)))
    host, _, port = t.rpartition(":")
    if port.isdigit():
        return Address("tcp", host=host or "127.0.0.1", port=int(port))
    raise ValueError(f"cannot read address {text!r}: use unix:/path/to.sock or tcp:127.0.0.1:7777")


def default_address(name: str) -> Address:
    if hasattr(socket, "AF_UNIX") and os.name != "nt":
        base = os.environ.get("XDG_RUNTIME_DIR") or "/tmp"
        return Address("unix", path=os.path.join(base, f"mcp-mux-{name}.sock"))
    # a stable port per name, in the dynamic range
    port = 49152 + (sum(ord(c) * (i + 1) for i, c in enumerate(name)) % 16000)
    return Address("tcp", port=port)


def _take_lock(path: str):
    """Non-blocking exclusive lock held for the daemon's lifetime. Returns the file or None if taken."""
    fh = open(path, "a+")
    try:
        import fcntl

        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fh
    except (OSError, ImportError):
        fh.close()
        return None


async def start_server(address: Address, handler) -> Optional[asyncio.AbstractServer]:
    """Starts listening, or returns None when another daemon already owns the address."""
    if address.kind == "unix":
        os.makedirs(os.path.dirname(address.path) or ".", exist_ok=True)
        lock = _take_lock(address.path + ".lock")
        if lock is None:
            return None
        address._lock_fh = lock
        if os.path.exists(address.path):
            os.unlink(address.path)  # stale: we hold the lock, so no live daemon uses it
        server = await asyncio.start_unix_server(handler, path=address.path, limit=64 * 1024 * 1024)
        os.chmod(address.path, 0o600)
        return server
    try:
        return await asyncio.start_server(handler, host=address.host, port=address.port, limit=64 * 1024 * 1024)
    except OSError:
        return None


def connect(address: Address, timeout: float = 2.0) -> socket.socket:
    """Blocking client connection (used by the stdio shim)."""
    if address.kind == "unix":
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(timeout)
        s.connect(address.path)
    else:
        s = socket.create_connection((address.host, address.port), timeout=timeout)
    s.settimeout(None)
    return s
