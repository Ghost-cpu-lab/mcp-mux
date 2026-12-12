"""A tiny stdio MCP server for the tests. It records what it sees so the tests can check the multiplexer."""

import json
import sys
import threading
import time

lock = threading.Lock()
state = {"initialize": 0, "inflight": 0, "max_inflight": 0, "cancelled": [], "ids": []}
waiting = {}  # our request id -> event + reply


def send(msg):
    with lock:
        sys.stdout.write(json.dumps(msg) + "\n")
        sys.stdout.flush()


def text(t):
    return {"content": [{"type": "text", "text": t}]}


TOOLS = [{"name": n, "description": n, "inputSchema": {"type": "object"}}
         for n in ("echo", "slow", "stats", "progress", "ask_client", "play", "notify_all")]


def call(req):
    params = req.get("params") or {}
    name = params.get("name")
    args = params.get("arguments") or {}
    if name == "echo":
        return text(json.dumps(args))
    if name == "slow":
        with lock:
            state["inflight"] += 1
            state["max_inflight"] = max(state["max_inflight"], state["inflight"])
        time.sleep(float(args.get("seconds", 0.5)))
        with lock:
            state["inflight"] -= 1
        return text("slept")
    if name == "stats":
        with lock:
            return text(json.dumps(state))
    if name == "progress":
        token = (params.get("_meta") or {}).get("progressToken")
        for i in range(3):
            send({"jsonrpc": "2.0", "method": "notifications/progress",
                  "params": {"progressToken": token, "progress": i + 1, "total": 3}})
        return text(f"token={token}")
    if name == "ask_client":
        rid = f"srv-{time.monotonic_ns()}"
        ev = threading.Event()
        waiting[rid] = [ev, None]
        send({"jsonrpc": "2.0", "id": rid, "method": "sampling/createMessage",
              "params": {"messages": [{"role": "user", "content": {"type": "text", "text": "hi"}}], "maxTokens": 5}})
        ev.wait(10)
        return text(json.dumps(waiting.pop(rid)[1]))
    if name == "play":
        return text("playing")
    if name == "notify_all":
        send({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})
        return text("sent")
    return None


def handle(req):
    method = req.get("method")
    if method == "initialize":
        with lock:
            state["initialize"] += 1
        send({"jsonrpc": "2.0", "id": req["id"], "result": {
            "protocolVersion": "2025-06-18", "capabilities": {"tools": {"listChanged": True}},
            "serverInfo": {"name": "fake", "version": "1"}}})
    elif method == "tools/list":
        send({"jsonrpc": "2.0", "id": req["id"], "result": {"tools": TOOLS}})
    elif method == "tools/call":
        with lock:
            state["ids"].append(req["id"])
        result = call(req)
        if result is None:
            send({"jsonrpc": "2.0", "id": req["id"], "error": {"code": -32602, "message": "unknown tool"}})
        else:
            send({"jsonrpc": "2.0", "id": req["id"], "result": result})
    elif "id" in req:
        send({"jsonrpc": "2.0", "id": req["id"], "error": {"code": -32601, "message": "nope"}})


for line in sys.stdin:
    msg = json.loads(line)
    if "method" not in msg:  # a response to our request
        slot = waiting.get(msg.get("id"))
        if slot:
            slot[1] = msg.get("result") or msg.get("error")
            slot[0].set()
        continue
    if msg.get("method") == "notifications/cancelled":
        with lock:
            state["cancelled"].append(msg["params"]["requestId"])
        continue
    if "id" not in msg:
        continue
    threading.Thread(target=handle, args=(msg,), daemon=True).start()
