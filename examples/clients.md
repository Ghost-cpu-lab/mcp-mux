# Pointing your clients at one shared server

Every client gets the same command. Whoever starts first launches the daemon; the rest join it.

**Claude Code**

```sh
claude mcp add studio -- mcp-mux connect --name studio --exclusive start_stop_play -- roblox-studio-mcp
```

**Gemini CLI** (`~/.gemini/settings.json` or `.gemini/settings.json`)

```json
{
  "mcpServers": {
    "studio": {
      "command": "mcp-mux",
      "args": ["connect", "--name", "studio", "--exclusive", "start_stop_play", "--", "roblox-studio-mcp"]
    }
  }
}
```

**Codex CLI** (`~/.codex/config.toml`)

```toml
[mcp_servers.studio]
command = "mcp-mux"
args = ["connect", "--name", "studio", "--exclusive", "start_stop_play", "--", "roblox-studio-mcp"]
```

**Cursor / Claude Desktop / anything with an `mcpServers` JSON:** same `command` and `args` as Gemini CLI.

All clients must use the same `--name` (or `--address`) and the same server command. The daemon options
(`--serialize`, `--exclusive`, `--lease`, `--timeout`, `--idle-exit`) are taken from the client that starts it.
