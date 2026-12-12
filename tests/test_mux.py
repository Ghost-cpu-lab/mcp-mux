import json
import os
import queue
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FAKE = [sys.executable, str(ROOT / "tests" / "fake_server.py")]
ENV = dict(os.environ, PYTHONPATH=str(ROOT))
UNIX = hasattr(socket, "AF_UNIX") and os.name != "nt"


class Client:
    """A raw MCP client over the daemon's socket."""

    def __init__(self, address, name="test"):
        kind, _, rest = address.partition(":")
        if kind == "unix":
            self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.sock.connect(rest)
        else:
            host, _, port = rest.rpartition(":")
            self.sock = socket.create_connection((host, int(port)))
        self.inbox = queue.Queue()
        self.notes = queue.Queue()
        self.requests = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()
        self.name = name

    def _read(self):
        f = self.sock.makefile("rb")
        for line in f:
            msg = json.loads(line)
            if "method" in msg and "id" in msg:
                self.requests.put(msg)
            elif "method" in msg:
                self.notes.put(msg)
            else:
                self.inbox.put(msg)

    def send(self, msg):
        self.sock.sendall((json.dumps(msg) + "\n").encode())

    def request(self, id_, method, params=None, timeout=15):
        self.send({"jsonrpc": "2.0", "id": id_, "method": method, "params": params or {}})
        return self.wait(id_, timeout)

    def wait(self, id_, timeout=15):
        deadline = time.monotonic() + timeout
        held = []
        try:
            while True:
                msg = self.inbox.get(timeout=max(0.01, deadline - time.monotonic()))
                if msg.get("id") == id_:
                    return msg
                held.append(msg)
        finally:
            for m in held:
                self.inbox.put(m)

    def init(self):
        r = self.request(0, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {"sampling": {}},
                                           "clientInfo": {"name": self.name, "version": "1"}})
        self.send({"jsonrpc": "2.0", "method": "notifications/initialized"})
        return r

    def call(self, id_, tool, args=None, meta=None, timeout=15):
        params = {"name": tool, "arguments": args or {}}
        if meta:
            params["_meta"] = meta
        return self.request(id_, "tools/call", params, timeout)

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)  # the reader's makefile keeps the fd open otherwise
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


def text_of(resp):
    return resp["result"]["content"][0]["text"]


class Daemon:
    def __init__(self, *opts, tcp=False):
        self.tmp = tempfile.TemporaryDirectory()
        if UNIX and not tcp:
            self.address = "unix:" + os.path.join(self.tmp.name, "mux.sock")
        else:
            s = socket.socket()
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
            s.close()
            self.address = f"tcp:127.0.0.1:{port}"
        cmd = [sys.executable, "-m", "mcp_mux", "serve", "--address", self.address, *opts, "--", *FAKE]
        self.proc = subprocess.Popen(cmd, env=ENV, stderr=subprocess.PIPE, text=True)
        line = self.proc.stderr.readline()
        deadline = time.monotonic() + 20
        while "ready" not in line and time.monotonic() < deadline:
            line = self.proc.stderr.readline()
        threading.Thread(target=lambda: self.proc.stderr.read(), daemon=True).start()

    def client(self, name="test"):
        c = Client(self.address, name)
        c.init()
        return c

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
        self.tmp.cleanup()


class TestMux(unittest.TestCase):
    def setUp(self):
        self.d = Daemon()
        self.clients = []

    def tearDown(self):
        for c in self.clients:
            c.close()
        self.d.stop()

    def client(self, name="test"):
        c = self.d.client(name)
        self.clients.append(c)
        return c

    def stats(self, c):
        return json.loads(text_of(c.call("stats-req", "stats")))

    def test_one_upstream_initialize_for_many_clients(self):
        a, b, c = self.client("a"), self.client("b"), self.client("c")
        r = a.request(5, "tools/list")
        self.assertEqual(len(r["result"]["tools"]), 7)
        self.assertEqual(self.stats(b)["initialize"], 1)
        self.assertEqual(c.request(9, "ping")["result"], {})

    def test_same_ids_from_two_clients_are_routed_back(self):
        a, b = self.client("a"), self.client("b")
        a.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "echo", "arguments": {"who": "a"}}})
        b.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "echo", "arguments": {"who": "b"}}})
        self.assertEqual(json.loads(text_of(a.wait(1)))["who"], "a")
        self.assertEqual(json.loads(text_of(b.wait(1)))["who"], "b")
        # string ids too
        self.assertEqual(json.loads(text_of(a.call("x-1", "echo", {"k": 1})))["k"], 1)

    def test_parallel_by_default(self):
        a, b = self.client("a"), self.client("b")
        t0 = time.monotonic()
        a.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "slow", "arguments": {"seconds": 1}}})
        b.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "slow", "arguments": {"seconds": 1}}})
        a.wait(1)
        b.wait(1)
        self.assertLess(time.monotonic() - t0, 1.8)
        self.assertEqual(self.stats(a)["max_inflight"], 2)

    def test_progress_goes_to_the_right_client_with_its_token(self):
        a, b = self.client("a"), self.client("b")
        r = a.call(3, "progress", meta={"progressToken": "mine"})
        self.assertTrue(text_of(r).startswith("token=mux-"))  # upstream saw a rewritten token
        notes = [a.notes.get(timeout=5) for _ in range(3)]
        self.assertEqual({n["params"]["progressToken"] for n in notes}, {"mine"})
        self.assertTrue(b.notes.empty())

    def test_cancel_is_remapped(self):
        a = self.client("a")
        a.send({"jsonrpc": "2.0", "id": 77, "method": "tools/call", "params": {"name": "slow", "arguments": {"seconds": 1}}})
        time.sleep(0.2)
        a.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": 77}})
        time.sleep(0.2)
        s = self.stats(a)
        self.assertEqual(len(s["cancelled"]), 1)
        self.assertNotEqual(s["cancelled"][0], 77)
        self.assertIn(s["cancelled"][0], s["ids"])

    def test_server_request_goes_to_the_caller(self):
        a, b = self.client("a"), self.client("b")
        a.send({"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "ask_client", "arguments": {}}})
        req = a.requests.get(timeout=5)
        self.assertEqual(req["method"], "sampling/createMessage")
        a.send({"jsonrpc": "2.0", "id": req["id"], "result": {"role": "assistant", "content": {"type": "text", "text": "yo"}}})
        r = a.wait(4)
        self.assertIn("yo", text_of(r))
        self.assertTrue(b.requests.empty())

    def test_broadcast_notifications(self):
        a, b = self.client("a"), self.client("b")
        a.call(6, "notify_all")
        self.assertEqual(a.notes.get(timeout=5)["method"], "notifications/tools/list_changed")
        self.assertEqual(b.notes.get(timeout=5)["method"], "notifications/tools/list_changed")

    def test_disconnect_cancels_pending(self):
        a, b = self.client("a"), self.client("b")
        a.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "slow", "arguments": {"seconds": 1}}})
        time.sleep(0.2)
        a.close()
        time.sleep(0.3)
        self.assertEqual(len(self.stats(b)["cancelled"]), 1)

    def test_unknown_tool_error_passes_through(self):
        a = self.client()
        r = a.call(2, "nope")
        self.assertEqual(r["error"]["code"], -32602)


class TestOptions(unittest.TestCase):
    def test_serialize(self):
        d = Daemon("--serialize")
        try:
            a, b = d.client("a"), d.client("b")
            t0 = time.monotonic()
            a.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "slow", "arguments": {"seconds": 0.6}}})
            b.send({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "slow", "arguments": {"seconds": 0.6}}})
            a.wait(1)
            b.wait(1)
            self.assertGreaterEqual(time.monotonic() - t0, 1.15)
            self.assertEqual(json.loads(text_of(a.call(2, "stats")))["max_inflight"], 1)
            a.close()
            b.close()
        finally:
            d.stop()

    def test_exclusive_lease(self):
        d = Daemon("--exclusive", "pl*", "--lease", "30")
        try:
            a, b = d.client("claude"), d.client("gemini")
            self.assertEqual(text_of(a.call(1, "play")), "playing")
            busy = b.call(1, "play")
            self.assertTrue(busy["result"]["isError"])
            self.assertIn("claude", text_of(busy))
            self.assertEqual(text_of(b.call(2, "echo", {"x": 1})), '{"x": 1}')  # other tools still work
            self.assertEqual(text_of(a.call(2, "play")), "playing")  # the holder keeps it
            a.close()
            time.sleep(0.3)
            self.assertEqual(text_of(b.call(3, "play")), "playing")  # released on disconnect
            b.close()
        finally:
            d.stop()

    def test_lease_expires(self):
        d = Daemon("--exclusive", "play", "--lease", "0.5")
        try:
            a, b = d.client("a"), d.client("b")
            a.call(1, "play")
            self.assertTrue(b.call(1, "play")["result"].get("isError"))
            time.sleep(0.7)
            self.assertEqual(text_of(b.call(2, "play")), "playing")
            a.close()
            b.close()
        finally:
            d.stop()

    def test_timeout(self):
        d = Daemon("--timeout", "0.3")
        try:
            a = d.client()
            r = a.call(1, "slow", {"seconds": 1})
            self.assertIn("timed out", r["error"]["message"])
            a.close()
        finally:
            d.stop()

    def test_tcp(self):
        d = Daemon(tcp=True)
        try:
            a = d.client()
            self.assertEqual(text_of(a.call(1, "echo", {"t": 1})), '{"t": 1}')
            a.close()
        finally:
            d.stop()


@unittest.skipUnless(UNIX, "auto-start test uses a Unix socket")
class TestConnect(unittest.TestCase):
    def test_two_shims_share_one_daemon_and_it_exits_when_idle(self):
        tmp = tempfile.TemporaryDirectory()
        address = "unix:" + os.path.join(tmp.name, "auto.sock")
        cmd = [sys.executable, "-m", "mcp_mux", "connect", "--address", address, "--idle-exit", "1", "--", *FAKE]
        shims = [subprocess.Popen(cmd, env=ENV, stdin=subprocess.PIPE, stdout=subprocess.PIPE) for _ in range(2)]

        def rpc(p, msg):
            p.stdin.write((json.dumps(msg) + "\n").encode())
            p.stdin.flush()
            while True:
                r = json.loads(p.stdout.readline())
                if r.get("id") == msg.get("id"):
                    return r

        try:
            for p in shims:
                r = rpc(p, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                            "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "s"}}})
                self.assertEqual(r["result"]["serverInfo"]["name"], "fake")
            stats = json.loads(rpc(shims[1], {"jsonrpc": "2.0", "id": 2, "method": "tools/call",
                                              "params": {"name": "stats", "arguments": {}}})["result"]["content"][0]["text"])
            self.assertEqual(stats["initialize"], 1)  # both clients, one upstream
        finally:
            for p in shims:
                p.stdin.close()
                p.wait(10)
        # the daemon leaves after --idle-exit
        sock_path = address[5:]
        deadline = time.monotonic() + 15
        while os.path.exists(sock_path) and time.monotonic() < deadline:
            time.sleep(0.2)
        self.assertFalse(os.path.exists(sock_path))
        tmp.cleanup()


if __name__ == "__main__":
    unittest.main()
