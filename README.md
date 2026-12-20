# Spindle

Bridge background coding agents (`acp`, `herdr` / `hc`, `rex`) 1:1 to IM threads (**Feishu**, **Slack**, and **Discord** — all native Rust transports with zero public webhook domain required), enabling humans, host bots (e.g. Dora / Meerkat), and worker agents across one or multiple machines to collaborate inside one thread with a unified SQLite context ledger.

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for crate boundaries, cluster protocol, collaboration semantics, and API details.

```
Feishu / Slack / Discord (1 Bot)
        │
        ▼
  spindle server (Hub + SQLite + MCP + HTTP/SSE + optional local node)
        ▲                 ▲
        │ WSS + Token     │ WSS + Token
  spindle node      spindle node
  (mac-studio)      (win11-arm / linux-gpu)
```

### Key Capabilities
- **Unified Server + Multi-Machine Remote Nodes**: Run one IM bot on `spindle server` and attach any number of macOS, Linux, or Windows (x64 & ARM64) machines via `spindle node` over outbound WebSocket — no public IP required on worker machines, with automatic attachment staging and remote hook relay.
- **One-Click Bot Provisioning**: Run `spindle setup feishu` (or `--lark`) to scan a QR code, automatically register a bot, authorize permissions, and save credentials with zero manual console copy-paste; `spindle setup slack` opens a pre-filled App Manifest.
- **Native Multi-IM Server + Stdio JSON-RPC Plugins**: Run **Feishu** (WebSocket + CardKit 2.0), **Slack** (Socket Mode + Block Kit), **Discord** (Gateway v10 + Components), and any custom IM platform (`[im.plugins.<name>]` over stdio JSON-RPC 2.0) simultaneously.
- **Cross-Platform Native**: First-class macOS, Linux, and Windows (x64 + ARM64) support — pure-Rust `PATH`/`PATHEXT` resolution, Windows `.cmd` shim spawning, cross-platform `spindle _hook` (zero `sh`/`jq`/`curl` dependencies), and native background services (macOS `launchd` and Windows Task Scheduler).
- **Natural `@worker` Triggering with Unread Context Injection**: Side discussions in the thread are persisted in SQLite and automatically injected as incremental context on the next `@worker` turn without duplicating earlier messages.
- **Bidirectional File & Image Attachments**: Inbound files are downloaded and transparently staged to remote nodes; outbound `--attach` uploads directly to the thread (even from remote machines).

## Install

macOS / Linux:

```bash
curl -fsSL https://raw.githubusercontent.com/what1f/spindle/main/install.sh | sh
```

Windows PowerShell (x64 & ARM64):

```powershell
& ([scriptblock]::Create((irm https://raw.githubusercontent.com/what1f/spindle/main/install.ps1)))
```

Verify installation:

```bash
spindle version
```

### Agent Skill

This repository ships an Agent Skill in [skills/spindle/SKILL.md](skills/spindle/SKILL.md) (with setup and extension references in `skills/spindle/references/`) so any skill-enabled IM bot or coding agent can dispatch and collaborate with Spindle threads out of the box.

## Quick Start

### 1. One-Click Bot Setup & Config

```bash
# Single machine (server + local agents)
spindle init

# Provision a Feishu bot via QR code (auto-writes dev.env + config.toml)
spindle setup feishu        # or `spindle setup feishu --lark`
# Or Slack via App Manifest:
spindle setup slack
```

Configuration lives in `~/.config/spindle/config.toml` (single file separated into `[server]`/`[im]` and `[node]`/`[agents]` sections), with secrets in `~/.config/spindle/dev.env` (`chmod 600`):

```env
# Shared auth token (required when binding non-loopback addresses for remote nodes)
SPINDLE_TOKEN=replace-with-a-random-secret

# Feishu (auto-filled by `spindle setup feishu`)
SPINDLE_WORKER_APP_ID=cli_...
SPINDLE_WORKER_APP_SECRET=...

# Slack (optional)
SPINDLE_SLACK_BOT_TOKEN=xoxb-...
SPINDLE_SLACK_APP_TOKEN=xapp-...

# Discord (optional)
SPINDLE_DISCORD_BOT_TOKEN=...
```

Example `~/.config/spindle/config.toml`:

```toml
[server]
listen = "127.0.0.1:7841"     # Use "0.0.0.0:7841" + SPINDLE_TOKEN to accept remote nodes
# hub_only = true             # Set true on a pure relay server without local agents

[im]
default = "feishu"            # feishu | slack | discord (auto-selects first configured IM)
default_owner_open_id = "ou_xxx"
locale = "auto"               # auto | en | zh

[im.feishu]
enabled = true

[node]
name = "mac-studio"
# server_url = "wss://hub.example.com"  # Only set on remote node machines
default_agent = "jimu"

[agents.jimu]
runtime = "acp"
command = "jimu"
args = ["acp"]

[agents.claude]
runtime = "herdr"
command = "claude"
hooks = true
```

### 2. Start the Server (or Connect Remote Nodes)

```bash
# Start unified server (foreground; `spindle daemon` is an alias)
spindle server

# Or install as a background service (macOS launchd / Windows Task Scheduler)
spindle service install
spindle service status
spindle service uninstall
```

On additional machines (Mac, Linux, Windows x64/ARM64) — **no IM bot credentials required**:

```bash
spindle init --node
# Set [node].server_url in config.toml and SPINDLE_TOKEN in dev.env, then:
spindle node
# Or install as a background node service:
spindle service install --role node
```

### 3. Shorthand CLI

```bash
spindle nodes                                          # List local + connected remote nodes
spindle agents                                         # List presets across all online nodes
spindle claude "Investigate auth lock"                 # Auto-routes to matching node
spindle claude "Fix Windows build" --node win11-arm    # Target a specific remote node
spindle jimu "Review recent diff" --platform slack     # Target a specific IM platform
spindle claude "Fix tests" -- --model opus             # Append extra args to preset
spindle attach t2                                      # Auto-detects herdr (t2) or rex (block:...)
spindle post <sid> "Focus on v2" --mention-worker --interrupt --attach ./trace.log
spindle cancel <sid>
spindle ask <sid> "Target env?" --option "Staging" --option "Prod" --free-text
spindle close <sid>
```

### 4. Connect via Streamable HTTP MCP (`/mcp`)

Point any MCP client (Dora, Meerkat, Claude Code, Codex, etc.) to `http://127.0.0.1:7841/mcp` (include `Authorization: Bearer <SPINDLE_TOKEN>` when auth is enabled).

Exposed MCP tools:
- `spindle_nodes` — List online execution nodes (local and connected remote nodes).
- `spindle_agents` — List configured presets across all online nodes.
- `spindle_spawn` — Spawn (by `node`, `agent` preset, or explicit `runtime`/`command`, optional `platform`) or attach (`attach_ref`).
- `spindle_post` — Post into the thread (`mention_worker: true`, optional `interrupt: true`, optional `attachments`).
- `spindle_cancel` — Cancel the currently active turn.
- `spindle_approve` — Resolve a pending approval request.
- `spindle_ask_user` — Post an interactive `AskUserQuestion` card and return the user's selection / free text.
- `spindle_context` — Fetch the unified thread context ledger.
- `spindle_events` — Query persisted monotonic events (`after_seq`, `kinds`, `limit`).
- `spindle_wait` — Block until the next matching event and return the latest worker reply.
- `spindle_sessions` — List active/historical sessions.
- `spindle_close` — Close a session (terminates owned workers; detaches `attach_ref` terminals).

## Verification

```bash
# Fast workspace E2E (Gateway multi-IM + Hub/Node cluster + Feishu setup + Slack/Discord mock WS)
cargo test --workspace

# Real herdr (`hc`) + rex (`rex`) multiplexer E2E
cargo test --test multiplexer_e2e -- --ignored --nocapture --test-threads=1
```
