# Spindle

Bridge background coding agents (`acp`, `herdr` / `hc`, and `rex`) 1:1 to IM threads (Feishu), enabling humans, host bots (e.g. Dora / Meerkat), and the worker agent to collaborate inside one thread with a unified context ledger.

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for crate boundaries, collaboration semantics, and protocol specs.

```
spindle-cli -> { spindle-store, spindle-acp, spindle-herdr, spindle-rex, spindle-im-feishu, spindle-gateway } -> spindle-core
```

### Runtimes
- **`acp`** (`spindle-acp`, default): Structured ACP v1 over stdio (e.g. `jimu acp`).
- **`herdr`** (`spindle-herdr`): Drives `hc` (`herdr-core`) terminals with zero-hook base capabilities (`hc events --json` OSC 7501 status stream + screen delta fallback), `attach_ref` for existing terminals (never kills attached terminals on close), and optional session-scoped `--enable-hooks` enhancement.
- **`rex`** (`spindle-rex`): Drives `rex` windows/blocks with zero-hook base capabilities (`rex events --json` OSC 7501 status stream + screen delta fallback), `attach_ref` (`block:<id>` or `<session>|block:<id>`), and optional session-scoped `--enable-hooks` enhancement.

## Quick Start

### 1. Start the Resident Daemon

Credentials default to `~/.config/spindle/dev.env` (or environment variables `SPINDLE_WORKER_APP_ID`, `SPINDLE_WORKER_APP_SECRET`):

```bash
cargo run --release -p spindle-cli -- daemon --listen 127.0.0.1:7841
```

Optional runtime overrides: `SPINDLE_DEFAULT_RUNTIME` (`acp` | `herdr` | `rex`), `SPINDLE_HC_BIN`, `SPINDLE_HC_SESSION`, `SPINDLE_REX_BIN`, `SPINDLE_REX_SESSION`.

### 2. Connect via Streamable HTTP MCP (`/mcp`)

Point any MCP client (Dora, Meerkat, Claude Code, Codex, etc.) to:

```text
http://127.0.0.1:7841/mcp
```

Exposed MCP tools:
- `spindle_spawn` — Spawn or attach (`attach_ref`) a worker session (`runtime`: `acp` | `herdr` | `rex`, optional `enable_hooks: true`) and bind it to a new IM thread (auto-creates/reuses a dedicated Feishu topic group + P2P entry card when targeting a `direct_user`).
- `spindle_post` — Post a message into the thread (set `mention_worker: true` to naturally `@` and trigger the worker; omit it for side discussion).
- `spindle_approve` — Resolve a pending permission request (`blocked` state).
- `spindle_context` — Fetch the unified thread context ledger (humans, host bots, worker replies, tool calls, approvals).
- `spindle_events` — Query persisted monotonic events (`after_seq`, `kinds`, `limit`).
- `spindle_sessions` — List active/historical sessions.
- `spindle_close` — Close a session (terminates owned workers; detaches `attach_ref` terminals without killing them).

Real-time event stream (SSE):

```bash
curl -N "http://127.0.0.1:7841/api/v1/events?stream=true&after_seq=0&kinds=turn_completed,approval_requested,mentioned"
```

### 3. CLI Subcommands

```bash
spindle status
# ACP (default)
spindle spawn --title "Fix auth lock" --cwd /path/to/repo --owner-open-id ou_xxx --prompt "Inspect auth.rs"
# Herdr (zero-hook base mode, or add --enable-hooks for session-scoped enhancement)
spindle spawn --runtime herdr --title "Claude in hc" --cwd /path/to/repo --owner-open-id ou_xxx --command claude
spindle spawn --runtime herdr --attach-ref t2 --title "Attach hc t2" --cwd /path/to/repo --owner-open-id ou_xxx
# Rex (zero-hook base mode, or attach an existing block)
spindle spawn --runtime rex --title "Codex in rex" --cwd /path/to/repo --owner-open-id ou_xxx --command codex
spindle spawn --runtime rex --attach-ref "session:xxx|block:yyy" --title "Attach rex block" --cwd /path/to/repo --owner-open-id ou_xxx
# Thread interaction
spindle post <session_id> "Check v2 path too" --mention-worker
spindle context <session_id>
spindle events --session-id <session_id> --stream
spindle close <session_id>
```

## Verification

```bash
# Fast workspace E2E (SQLite + ACP + MCP + @-triggering + approval + topic-group reuse)
cargo test --workspace

# Real herdr (`hc`) + rex (`rex`) multiplexer E2E (zero-hook, OSC approval, attach_ref, optional hooks)
cargo test --test multiplexer_e2e -- --ignored --nocapture

# Live Feishu (real user + host bot + worker bot + CardKit + jimu acp + herdr) E2E
cargo test --test feishu_live_e2e -- --ignored --nocapture
```
