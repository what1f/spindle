# Spindle

Bridge background coding agents (`acp`, `herdr` / `hc`, `rex`) 1:1 to IM threads (built-in Feishu + external JS IM plugins over stdio JSON-RPC), enabling humans, host bots (e.g. Dora / Meerkat), and the worker agent to collaborate inside one thread with a unified context ledger.

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for crate boundaries, collaboration semantics, and protocol specs.

```
spindle-cli -> { spindle-store, spindle-acp, spindle-herdr, spindle-rex, spindle-im-feishu, spindle-plugin, spindle-gateway } -> spindle-core
```

### Agent Access Layers
- **`acp`** (`spindle-acp`): Direct child process over ACP v1 stdio (e.g. `jimu acp`, `claude-code-acp`) — zero external multiplexer dependency.
- **`herdr`** (`spindle-herdr`) & **`rex`** (`spindle-rex`): Hosted real PTY terminals with live visibility, `attach` for existing terminals (never kills attached terminals on close), and progressive capabilities:
  - **Zero-hook base (default)**: Native OSC 7501 status stream (`working` / `blocked` / `done` / `error`) + **read-only JSONL transcript auto-discovery** (`claude`, `codex`, `pi`) + screen delta fallback.
  - **Optional session-scoped hooks (`hooks = true`)**: Ephemeral `0700` temp scripts (never mutates `~/.claude` / `~/.pi`) posting events to `POST /api/v1/internal/hooks/{id}` and blocking interactive approvals/questions to `POST /api/v1/internal/hooks/{id}/interact`.

### IM Extension (`spindle-plugin` + `sdk/js/`)
- Built-in **Feishu** (`spindle-im-feishu`): Dedicated topic groups, CardKit 2.0 streaming, horizontal structured **Approval Cards**, native **`AskUserQuestion`** interactive button/form cards, and `en_us` / `zh_cn` `i18n` with config copy overrides.
- External **JS IM Plugins** (`spindle-plugin` + `sdk/js/spindle-plugin.mjs`): Zero embedded JS engine in Rust — run any Node 18+ / Bun script over stdio JSON-RPC 2.0. See `sdk/js/examples/http-im-plugin.mjs`.

## Quick Start

### 1. Configure Presets (`~/.config/spindle/config.toml`)

Keep secrets in `~/.config/spindle/dev.env` (`SPINDLE_WORKER_APP_ID`, `SPINDLE_WORKER_APP_SECRET`) and put reusable presets/defaults in `~/.config/spindle/config.toml`:

```toml
default_agent = "jimu"

[im]
default_owner_open_id = "ou_xxx" # or default_chat_id = "oc_xxx"
locale = "auto"                  # auto / en / zh

# Optional: switch IM backend to an external JS plugin
# [im.plugin]
# command = "node"
# args = ["/path/to/my-slack-plugin.mjs"]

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

### 2. Start the Resident Daemon

```bash
cargo run --release -p spindle-cli -- daemon --listen 127.0.0.1:7841
```

### 3. Shorthand CLI

```bash
spindle agents                                 # List configured presets
spindle claude "Investigate auth lock"         # Uses [agents.claude], cwd=., default target
spindle jimu "Review recent diff"              # Uses [agents.jimu] over ACP
spindle claude "Fix tests" -- --model opus     # Append extra args to preset
spindle attach t2                              # Auto-detects herdr (t2) or rex (block:...)
spindle post <sid> "Focus on v2" --mention-worker --interrupt
spindle cancel <sid>
spindle ask <sid> "Target env?" --option "Staging" --option "Prod" --free-text
spindle close <sid>
```

### 4. Connect via Streamable HTTP MCP (`/mcp`)

Point any MCP client (Dora, Meerkat, Claude Code, Codex, etc.) to `http://127.0.0.1:7841/mcp`.

Exposed MCP tools:
- `spindle_agents` — List configured presets (`[agents.<name>]`).
- `spindle_spawn` — Spawn (by `agent` preset or explicit `runtime`/`command`) or attach (`attach_ref`).
- `spindle_post` — Post into the thread (`mention_worker: true` triggers worker; `interrupt: true` cancels the active turn first).
- `spindle_cancel` — Cancel the currently active turn.
- `spindle_approve` — Resolve a pending approval request.
- `spindle_ask_user` — Post an interactive `AskUserQuestion` card and return the user's selection / free text.
- `spindle_context` — Fetch the unified thread context ledger.
- `spindle_events` — Query persisted monotonic events (`after_seq`, `kinds`, `limit`).
- `spindle_sessions` — List active/historical sessions.
- `spindle_close` — Close a session (terminates owned workers; detaches `attach_ref` terminals).

## Verification

```bash
# Fast workspace E2E (SQLite + ACP + MCP + presets + interrupt + AskUserQuestion + blocking hook + real Node JS IM plugin)
cargo test --workspace

# Real herdr (`hc`) + rex (`rex`) multiplexer E2E (zero-hook OSC, zero-hook JSONL auto-discovery, attach, optional hooks)
cargo test --test multiplexer_e2e -- --ignored --nocapture --test-threads=1

# Live Feishu E2E (real user + host bot + jimu acp + herdr preset + structured approval & AskUserQuestion form card)
cargo test --test feishu_live_e2e -- --ignored --nocapture
```
