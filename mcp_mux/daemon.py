"""The multiplexer: one upstream MCP server (stdio), many client sessions (socket).

Each client speaks plain MCP (newline-delimited JSON-RPC) over its connection, exactly as it would over stdio.
The daemon:
  * runs the upstream `initialize` handshake once and answers every client's `initialize` from that result;
  * gives every forwarded request a fresh id and routes the response back to the client that asked, with its own id;
  * rewrites progress tokens and cancellation ids the same way, so clients can never see or cancel each other's work;
  * broadcasts list-changed / log notifications to everyone;
  * routes server-to-client requests (sampling, elicitation) to the client whose request is running;
  * optionally serializes calls (--serialize) and gives one client at a time a lease on some tools (--exclusive).
"""

from __future__ import annotations

import asyncio
import fnmatch
import itertools
import json
import logging
import os
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Optional

log = logging.getLogger("mcp-mux")

JSON = dict[str, Any]

LOCAL_ERROR = -32603
METHOD_NOT_FOUND = -32601

BROADCAST_NOTIFICATIONS = (
    "notifications/tools/list_changed",
    "notifications/resources/list_changed",
    "notifications/prompts/list_changed",
    "notifications/resources/updated",
    "notifications/message",
)


@dataclass
class Session:
    sid: int
    writer: asyncio.StreamWriter
    name: str = "client"
    initialized: bool = False
    pending: set = field(default_factory=set)  # global ids of this session's requests in flight
    closed: bool = False

    async def send(self, msg: JSON) -> None:
        if self.closed:
            return
        try:
            self.writer.write((json.dumps(msg, separators=(",", ":")) + "\n").encode())
            await self.writer.drain()
        except (ConnectionError, RuntimeError):
            self.closed = True

    def label(self) -> str:
        return f"{self.name}#{self.sid}"


@dataclass
class Forwarded:
    session: Session
    original_id: Any
    method: str
    tool: Optional[str] = None
    progress_token: Any = None
    done: asyncio.Event = field(default_factory=asyncio.Event)


@dataclass
class Lease:
    session: Session
    until: float


class Mux:
    def __init__(self, command: list[str], serialize: bool = False, exclusive: tuple[str, ...] = (),
                 lease_seconds: float = 300.0, idle_exit: float = 0.0, request_timeout: float = 0.0,
                 env: Optional[dict] = None) -> None:
        self.command = command
        self.serialize = serialize
        self.exclusive = exclusive
        self.lease_seconds = lease_seconds
        self.idle_exit = idle_exit
        self.request_timeout = request_timeout
        self.env = env
        self.proc: Optional[asyncio.subprocess.Process] = None
        self.init_result: Optional[JSON] = None
        self.init_error: Optional[JSON] = None
        self.ready = asyncio.Event()
        self.sessions: dict[int, Session] = {}
        self.forwarded: dict[int, Forwarded] = {}  # global id -> origin
        self.progress: dict[str, Forwarded] = {}  # rewritten token -> origin
        self.server_requests: dict[Any, Session] = {}  # upstream request id -> session that answers it
        self.ids = itertools.count(1)
        self.sids = itertools.count(1)
        self.tokens = itertools.count(1)
        self.call_lock = asyncio.Lock()
        self.lease: Optional[Lease] = None
        self.last_active = time.monotonic()
        self.stopping = asyncio.Event()
        self.stats = {"forwarded": 0, "sessions": 0}

    # ------------------------------------------------------------------ upstream
    async def start_upstream(self) -> None:
        self.proc = await asyncio.create_subprocess_exec(
            *self.command, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=None, env=self.env, limit=64 * 1024 * 1024)
        asyncio.get_running_loop().create_task(self._read_upstream())
        init_id = next(self.ids)
        waiter = asyncio.get_running_loop().create_future()
        self._init_waiter = (init_id, waiter)
        await self._to_upstream({
            "jsonrpc": "2.0", "id": init_id, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18", "capabilities": {"sampling": {}, "elicitation": {}},
                       "clientInfo": {"name": "mcp-mux", "version": _version()}},
        })
        reply = await waiter
        if "error" in reply:
            self.init_error = reply["error"]
            log.error("upstream initialize failed: %s", reply["error"])
        else:
            self.init_result = reply.get("result", {})
            await self._to_upstream({"jsonrpc": "2.0", "method": "notifications/initialized"})
            info = self.init_result.get("serverInfo", {})
            log.info("upstream ready: %s %s", info.get("name", "?"), info.get("version", ""))
        self.ready.set()

    async def _to_upstream(self, msg: JSON) -> None:
        assert self.proc and self.proc.stdin
        self.proc.stdin.write((json.dumps(msg, separators=(",", ":")) + "\n").encode())
        await self.proc.stdin.drain()

    async def _read_upstream(self) -> None:
        assert self.proc and self.proc.stdout
        while True:
            line = await self.proc.stdout.readline()
            if not line:
                break
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                log.warning("upstream wrote a non-JSON line: %r", line[:200])
                continue
            try:
                await self._from_upstream(msg)
            except Exception:  # noqa: BLE001
                log.exception("while handling upstream message")
        code = await self.proc.wait()
        log.error("upstream exited with code %s", code)
        if not self.ready.is_set():
            self.init_error = {"code": LOCAL_ERROR, "message": f"upstream server exited ({code})"}
            if hasattr(self, "_init_waiter") and not self._init_waiter[1].done():
                self._init_waiter[1].set_result({"error": self.init_error})
        for gid, fwd in list(self.forwarded.items()):
            await fwd.session.send(_error(fwd.original_id, LOCAL_ERROR, "upstream MCP server exited"))
            fwd.done.set()
        self.forwarded.clear()
        self.stopping.set()

    async def _from_upstream(self, msg: JSON) -> None:
        if "id" in msg and "method" not in msg:  # a response
            gid = msg["id"]
            if hasattr(self, "_init_waiter") and gid == self._init_waiter[0] and not self._init_waiter[1].done():
                self._init_waiter[1].set_result(msg)
                return
            fwd = self.forwarded.pop(gid, None) if isinstance(gid, int) else None
            if fwd is None:
                log.debug("response for unknown id %r", gid)
                return
            fwd.session.pending.discard(gid)
            if fwd.progress_token is not None:
                self.progress = {k: v for k, v in self.progress.items() if v is not fwd}
            out = dict(msg)
            out["id"] = fwd.original_id
            fwd.done.set()
            await fwd.session.send(out)
            return
        method = msg.get("method", "")
        if "id" in msg:  # a request from the server to the client
            await self._server_request(msg)
            return
        # a notification
        if method == "notifications/progress":
            token = (msg.get("params") or {}).get("progressToken")
            fwd = self.progress.get(token) if isinstance(token, str) else None
            if fwd:
                out = json.loads(json.dumps(msg))
                out["params"]["progressToken"] = fwd.progress_token
                await fwd.session.send(out)
            return
        if method == "notifications/cancelled":
            return  # the server gave up on one of its own requests; nothing to route
        if method in BROADCAST_NOTIFICATIONS or method.startswith("notifications/"):
            for s in list(self.sessions.values()):
                if s.initialized:
                    await s.send(msg)

    async def _server_request(self, msg: JSON) -> None:
        method = msg["method"]
        if method == "ping":
            await self._to_upstream({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
            return
        if method == "roots/list":
            await self._to_upstream({"jsonrpc": "2.0", "id": msg["id"], "result": {"roots": []}})
            return
        target = self._active_session()
        if target is None:
            await self._to_upstream(_error(msg["id"], METHOD_NOT_FOUND, f"no client available for {method}"))
            return
        self.server_requests[msg["id"]] = target
        await target.send(msg)

    def _active_session(self) -> Optional[Session]:
        # the client whose request started most recently and is still running
        for gid in sorted(self.forwarded, reverse=True):
            s = self.forwarded[gid].session
            if not s.closed:
                return s
        return None

    # ------------------------------------------------------------------- clients
    async def handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        s = Session(next(self.sids), writer)
        self.sessions[s.sid] = s
        self.stats["sessions"] += 1
        self.last_active = time.monotonic()
        log.info("client %s connected (%d open)", s.label(), len(self.sessions))
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    await s.send(_error(None, -32700, "parse error"))
                    continue
                if isinstance(msg, list):  # JSON-RPC batch (older protocol versions)
                    for m in msg:
                        await self._from_client(s, m)
                else:
                    await self._from_client(s, msg)
        except (ConnectionError, asyncio.IncompleteReadError):
            pass
        finally:
            await self._drop(s)

    async def _drop(self, s: Session) -> None:
        s.closed = True
        self.sessions.pop(s.sid, None)
        for gid in list(s.pending):
            fwd = self.forwarded.pop(gid, None)
            if fwd:
                fwd.done.set()
                await self._to_upstream_safe({"jsonrpc": "2.0", "method": "notifications/cancelled",
                                              "params": {"requestId": gid, "reason": "client disconnected"}})
        for rid, owner in list(self.server_requests.items()):
            if owner is s:
                del self.server_requests[rid]
                await self._to_upstream_safe(_error(rid, LOCAL_ERROR, "client disconnected"))
        if self.lease and self.lease.session is s:
            log.info("lease released: %s disconnected", s.label())
            self.lease = None
        self.last_active = time.monotonic()
        try:
            s.writer.close()
        except Exception:  # noqa: BLE001
            pass
        log.info("client %s left (%d open)", s.label(), len(self.sessions))

    async def _to_upstream_safe(self, msg: JSON) -> None:
        try:
            await self._to_upstream(msg)
        except Exception:  # noqa: BLE001
            pass

    async def _from_client(self, s: Session, msg: JSON) -> None:
        self.last_active = time.monotonic()
        method = msg.get("method")
        if method is None:  # a response to a server->client request
            rid = msg.get("id")
            if self.server_requests.pop(rid, None) is s:
                await self._to_upstream(msg)
            return
        if "id" not in msg:  # client notification
            if method == "notifications/initialized":
                s.initialized = True
            elif method == "notifications/cancelled":
                params = dict(msg.get("params") or {})
                gid = self._global_id(s, params.get("requestId"))
                if gid is not None:
                    params["requestId"] = gid
                    await self._to_upstream({"jsonrpc": "2.0", "method": method, "params": params})
            elif method.startswith("notifications/roots"):
                pass  # the mux answers roots/list itself
            else:
                await self._to_upstream(msg)
            return
        # client request
        if method == "initialize":
            await self.ready.wait()
            info = (msg.get("params") or {}).get("clientInfo") or {}
            s.name = str(info.get("name") or "client")[:40]
            if self.init_error:
                await s.send({"jsonrpc": "2.0", "id": msg["id"], "error": self.init_error})
            else:
                await s.send({"jsonrpc": "2.0", "id": msg["id"], "result": self.init_result})
            return
        if method == "ping":
            await s.send({"jsonrpc": "2.0", "id": msg["id"], "result": {}})
            return
        await self.ready.wait()
        if self.init_error:
            await s.send(_error(msg["id"], LOCAL_ERROR, "upstream MCP server failed to start"))
            return
        asyncio.get_running_loop().create_task(self._forward(s, msg))

    def _global_id(self, s: Session, original: Any) -> Optional[int]:
        for gid in s.pending:
            fwd = self.forwarded.get(gid)
            if fwd and fwd.original_id == original:
                return gid
        return None

    def _is_exclusive(self, tool: Optional[str]) -> bool:
        return tool is not None and any(fnmatch.fnmatchcase(tool, p) for p in self.exclusive)

    async def _forward(self, s: Session, msg: JSON) -> None:
        method = msg["method"]
        params = msg.get("params")
        tool = params.get("name") if method == "tools/call" and isinstance(params, dict) else None
        if self._is_exclusive(tool):
            now = time.monotonic()
            lease = self.lease
            if lease and lease.session is not s and lease.until > now and not lease.session.closed:
                left = int(lease.until - now)
                await s.send({"jsonrpc": "2.0", "id": msg["id"], "result": {"isError": True, "content": [{
                    "type": "text",
                    "text": (f"busy: '{tool}' is in use by {lease.session.label()} (lease ends in {left}s or when "
                             f"it disconnects). Try again later or do something else meanwhile."),
                }]}})
                return
            self.lease = Lease(s, now + self.lease_seconds)
        gid = next(self.ids)
        fwd = Forwarded(session=s, original_id=msg["id"], method=method, tool=tool)
        out = dict(msg)
        out["id"] = gid
        if isinstance(params, dict) and isinstance(params.get("_meta"), dict) and "progressToken" in params["_meta"]:
            token = f"mux-{next(self.tokens)}"
            fwd.progress_token = params["_meta"]["progressToken"]
            out["params"] = dict(params, _meta=dict(params["_meta"], progressToken=token))
            self.progress[token] = fwd
        self.forwarded[gid] = fwd
        s.pending.add(gid)
        self.stats["forwarded"] += 1
        if self.serialize:
            async with self.call_lock:
                if fwd.done.is_set():  # cancelled or disconnected while queued
                    return
                await self._send_and_wait(fwd, out)
        else:
            await self._send_and_wait(fwd, out)

    async def _send_and_wait(self, fwd: Forwarded, out: JSON) -> None:
        await self._to_upstream(out)
        if self.request_timeout > 0:
            try:
                await asyncio.wait_for(fwd.done.wait(), self.request_timeout)
            except asyncio.TimeoutError:
                gid = out["id"]
                if self.forwarded.pop(gid, None):
                    fwd.session.pending.discard(gid)
                    await self._to_upstream_safe({"jsonrpc": "2.0", "method": "notifications/cancelled",
                                                  "params": {"requestId": gid, "reason": "timeout"}})
                    await fwd.session.send(_error(fwd.original_id, LOCAL_ERROR,
                                                  f"timed out after {self.request_timeout:g}s"))
        elif self.serialize:
            await fwd.done.wait()

    # --------------------------------------------------------------------- serve
    async def watch_idle(self) -> None:
        if self.idle_exit <= 0:
            return
        while not self.stopping.is_set():
            await asyncio.sleep(min(5.0, self.idle_exit / 4))
            if not self.sessions and time.monotonic() - self.last_active >= self.idle_exit:
                log.info("no clients for %ss: exiting", self.idle_exit)
                self.stopping.set()

    async def shutdown(self) -> None:
        if self.proc and self.proc.returncode is None:
            try:
                self.proc.stdin.close()  # type: ignore[union-attr]
                await asyncio.wait_for(self.proc.wait(), 5)
            except Exception:  # noqa: BLE001
                self.proc.kill()


def _error(id_: Any, code: int, message: str) -> JSON:
    return {"jsonrpc": "2.0", "id": id_, "error": {"code": code, "message": message}}


def _version() -> str:
    from . import __version__

    return __version__


async def serve(address: "Address", mux: Mux) -> int:
    from .addresses import start_server

    server = await start_server(address, mux.handle_client)
    if server is None:
        log.info("another mcp-mux already serves %s", address)
        return 0
    await mux.start_upstream()
    tasks = [asyncio.get_running_loop().create_task(mux.watch_idle())]
    print(f"mcp-mux ready on {address}", file=sys.stderr, flush=True)
    await mux.stopping.wait()
    server.close()
    for t in tasks:
        t.cancel()
    await mux.shutdown()
    address.cleanup()
    return 0 if mux.init_error is None else 1


if False:  # typing only
    from .addresses import Address  # noqa: F401
