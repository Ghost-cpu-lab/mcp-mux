# mcp-mux

**Share one MCP server between several MCP clients.**

Many MCP servers can only have one client: they drive a desktop app (Roblox Studio, Blender, a game engine, a
browser), hold a device or a login session, or are simply expensive to start. When you run Claude Code, Gemini CLI
and Cursor side by side, each one launches its own copy of the server, and they fight over the app, or the second one
just sees an empty tool list.

`mcp-mux` runs the server **once** and lets every client use it at the same time:

```
 Claude Code ─┐
 Gemini CLI  ─┼─ mcp-mux connect ──► mcp-mux daemon ──► roblox-studio-mcp (one process)
 Cursor      ─┘     (stdio)            (socket)            (stdio)
```

Every client is configured with the same command. The first one starts a small background daemon; the others join
it; the daemon leaves a few minutes after the last client is gone.

```sh
claude mcp add studio -- mcp-mux connect --name studio -- roblox-studio-mcp
```

It came out of a project where four agents from two vendors shared one Roblox Studio, whose MCP bridge accepts a
single connection.

## What it does for you

- **One handshake.** The daemon initializes the server once and answers each client's `initialize` from that result.
- **Routing you can trust.** Every request gets a fresh id upstream, and the response goes back to the client that
  asked, with that client's own id. Two clients can both send `id: 1` at the same moment.
- **Progress and cancellation stay private.** Progress tokens are rewritten per request, so a client only sees its own
  progress. A `notifications/cancelled` is mapped to the right upstream id, so a client can only cancel its own work.
  When a client disconnects, its pending requests are cancelled upstream.
- **Server-to-client requests** (sampling, elicitation) go to the client whose request is running. `ping` and
  `roots/list` are answered by the daemon.
- **Broadcasts.** `list_changed`, `resources/updated` and log messages reach every client.
- **Optional `--serialize`:** one request at a time, for servers that break under concurrency.
- **Optional `--exclusive PATTERN`:** tools that only one client may use at a time. The first caller gets a lease
  (renewed on each call, released after `--lease` seconds or when it disconnects); other clients get a clear tool
  error — `busy: 'start_stop_play' is in use by claude-code#1 ...` — so the model knows to wait. Other tools keep working.
- **Optional `--timeout`:** fail and cancel requests that hang.

Pure Python 3.10+, no dependencies. Unix sockets on Linux and macOS (mode 0600, single daemon guaranteed by a lock
file), localhost TCP everywhere (`--address tcp:127.0.0.1:7777`, also the Windows default).

## Install

```sh
pip install git+https://github.com/Ghost-cpu-lab/mcp-mux
```

## Use

```sh
# what each client runs (starts the daemon when needed)
mcp-mux connect --name NAME [options] -- <server command...>

# or run the daemon yourself, in the foreground, with logs
mcp-mux serve --name NAME [options] -v -- <server command...>
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--name` | `default` | which shared daemon (socket in `$XDG_RUNTIME_DIR` or `/tmp`) |
| `--address` | from `--name` | `unix:/path.sock` or `tcp:127.0.0.1:PORT` |
| `--serialize` | off | one upstream request at a time |
| `--exclusive PATTERN` | none | glob of tools one client at a time may use (repeatable) |
| `--lease SECONDS` | 300 | how long an exclusive lease lasts after the holder's last call |
| `--timeout SECONDS` | 0 (never) | fail requests that take longer |
| `--idle-exit SECONDS` | 300 for `connect`, never for `serve` | stop when no client has been connected this long |
| `--log FILE` | next to the socket | daemon log when `connect` starts it |
| `--no-start` | | `connect` only joins a running daemon |

Config snippets for Claude Code, Gemini CLI, Codex CLI and Cursor: [examples/clients.md](examples/clients.md).

## Things to know

- The upstream server sees **one** client. State it keeps per client (log level, resource subscriptions) is shared
  by everyone behind the mux.
- The daemon's options come from the client that started it. Give every client the same command.
- Only local connections: the Unix socket is private to your user; TCP listens on 127.0.0.1 only. Do not expose it.

## Tests

```sh
python -m unittest discover -s tests -v
```

15 tests run a real daemon against a fake MCP server: one upstream `initialize` for many clients, colliding ids,
parallel calls, progress routing, cancellation remapping, sampling routed to the caller, broadcasts, cleanup on
disconnect, `--serialize`, exclusive leases and their expiry, timeouts, TCP, and two auto-starting `connect` shims
sharing one daemon that exits when idle. It was also checked by hand against the official
`@modelcontextprotocol/server-everything` reference server. CI runs on Linux, macOS and Windows.

## Português

**mcp-mux** deixa várias IAs (Claude Code, Gemini CLI, Cursor...) usarem ao mesmo tempo um único servidor MCP, como o
do Roblox Studio, que só aceita uma conexão. O servidor roda uma vez só; cada IA recebe as próprias respostas; e dá
para marcar ferramentas que só uma IA pode usar por vez (como dar Play). Licença MIT.

## License

[MIT](LICENSE)
