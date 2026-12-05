# Spindle

Bridge background coding agents (`acp`, `herdr` / `hc`, `rex`) 1:1 to IM threads (**Feishu**, **Slack**, and **Discord** — all native Rust transports with zero public webhook domain required), enabling humans, host bots (e.g. Dora / Meerkat), and worker agents to collaborate inside one thread with a unified SQLite context ledger.

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for crate boundaries, collaboration semantics, and protocol details.

```
spindle-cli -> { spindle-store, spindle-acp, spindle-herdr, spindle-rex, spindle-im-feishu, spindle-im-slack, spindle-im-discord, spindle-plugin, spindle-gateway } -> spindle-core
```

### Key Capabilities
- **Native Multi-IM Daemon + Stdio JSON-RPC Plugins**: Run **Feishu** (WebSocket + CardKit 2.0), **Slack** (Socket Mode + Block Kit), **Discord** (Gateway v10 + Components), and any custom IM platform (`[im.plugins.<name>]` over stdio JSON-RPC 2.0) simultaneously inside one daemon.
- **Natural `@worker` Triggering with Unread Context Injection**: Side discussions in the thread (without `@worker`) are persisted in SQLite and automatically injected as incremental context on the next `@worker` turn without ever duplicating earlier messages.
- **Bidirectional File & Image Attachments**: Inbound images/files from Feishu, Slack, and Discord are downloaded locally and passed to the worker; outbound files can be uploaded via `spindle post --attach <file>` or MCP `spindle_post`.
- **Daemon Restart Self-Healing**: On startup, surviving `herdr`/`rex` terminals are automatically reattached via persisted `runtime_ref`, while dead processes are cleanly reconciled and closed.
- **Interactive Approval & `AskUserQuestion` Cards**: Native interactive buttons/forms across Feishu, Slack, and Discord, wired both to MCP (`spindle_ask_user`) and to Claude Code's ephemeral bidirectional hook (`PermissionRequest` + `PreToolUse(AskUserQuestion)` via `/api/v1/internal/hooks/{id}/interact`).

## Install

macOS / Linux:

```bash
curl -fsSL https://raw.githubusercontent.com/what1f/spindle/main/install.sh | sh
```

Windows PowerShell:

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

### 1. Auto-Generate Config (`spindle init`)

```bash
spindle init
```

`spindle init` probes installed CLIs (`jimu`, `claude`, `codex`, `pi`, `hc`, `rex`) via `which` and writes `~/.config/spindle/config.toml`. Keep bot credentials in `~/.config/spindle/dev.env` (`chmod 600`):

```env
# Feishu
SPINDLE_WORKER_APP_ID=cli_...
SPINDLE_WORKER_APP_SECRET=...

# Slack (optional, enables Slack automatically)
SPINDLE_SLACK_BOT_TOKEN=xoxb-...
SPINDLE_SLACK_APP_TOKEN=xapp-...

# Discord (optional, enables Discord automatically)
SPINDLE_DISCORD_BOT_TOKEN=...
```

Example `~/.config/spindle/config.toml`:

```toml
default_agent = "jimu"

[im]
default = "feishu"               # feishu | slack | discord
default_owner_open_id = "ou_xxx" # or default_chat_id = "oc_xxx"
locale = "auto"                  # auto | en | zh

[im.feishu]
enabled = true

# [im.slack]
# enabled = true
# default_channel_id = "C01234567"

# [im.discord]
# enabled = true
# default_channel_id = "123456789012345678"

# Optional: custom IM platform bridged over stdio JSON-RPC 2.0 (any language)
# [im.plugins.telegram]
# command = "spindle-im-telegram"
# args = ["--mode", "polling"]

[agents.jimu]
runtime = "acp"
command = "jimu"
args = ["acp", "--provider", "openai-codex", "--model", "gpt-6-luna"]

[agents.claude]
runtime = "herdr"
command = "claude"
hooks = true

[agents.codex]
runtime = "rex"
command = "codex"
args = ["-m", "gpt-6-luna"]
hooks = false
```

### 2. Start the Resident Daemon (or Install macOS `launchd` Service)

```bash
# Foreground
spindle daemon --listen 127.0.0.1:7841
spindle stop

# Or install as a background launchd service (macOS)
spindle service install
spindle service status
spindle service uninstall
```

### 3. Shorthand CLI

```bash
spindle agents                                         # List configured presets
spindle claude "Investigate auth lock"                 # Uses [agents.claude], cwd=., default IM
spindle jimu "Review recent diff" --platform slack     # Target a specific IM platform
spindle claude "Fix tests" -- --model opus             # Append extra args to preset
spindle attach t2                                      # Auto-detects herdr (t2) or rex (block:...)
spindle post <sid> "Focus on v2" --mention-worker --interrupt --attach ./trace.log
spindle cancel <sid>
spindle ask <sid> "Target env?" --option "Staging" --option "Prod" --free-text
spindle close <sid>
```

### 4. Connect via Streamable HTTP MCP (`/mcp`)

Point any MCP client (Dora, Meerkat, Claude Code, Codex, etc.) to `http://127.0.0.1:7841/mcp`.

Exposed MCP tools:
- `spindle_agents` — List configured presets (`[agents.<name>]`).
- `spindle_spawn` — Spawn (by `agent` preset or explicit `runtime`/`command`, optional `platform`) or attach (`attach_ref`).
- `spindle_post` — Post into the thread (`mention_worker: true`, optional `interrupt: true`, optional `attachments`).
- `spindle_cancel` — Cancel the currently active turn.
- `spindle_approve` — Resolve a pending approval request.
- `spindle_ask_user` — Post an interactive `AskUserQuestion` card and return the user's selection / free text.
- `spindle_context` — Fetch the unified thread context ledger.
- `spindle_events` — Query persisted monotonic events (`after_seq`, `kinds`, `limit`).
- `spindle_sessions` — List active/historical sessions.
- `spindle_close` — Close a session (terminates owned workers; detaches `attach_ref` terminals).

## Verification

```bash
# Fast workspace E2E (Gateway multi-IM + unread context + attachments + reconcile + native Slack & Discord mock HTTP/WS)
cargo test --workspace

# Real herdr (`hc`) + rex (`rex`) multiplexer E2E
cargo test --test multiplexer_e2e -- --ignored --nocapture --test-threads=1

# Live Feishu E2E (real user + host bot + worker bot + jimu acp + herdr + approval & AskUserQuestion cards)
cargo test --test feishu_live_e2e -- --ignored --nocapture
```
