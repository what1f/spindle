# Spindle

Bridge background coding agents (Phase 1: ACP v1 such as `jimu acp`) 1:1 to IM threads (Phase 1: Feishu), enabling humans, host bots (e.g. Dora / Meerkat), and the worker agent to collaborate inside one thread with a unified context ledger.

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for crate boundaries, collaboration semantics, and protocol specs.

```
spindle-cli -> { spindle-store, spindle-acp, spindle-im-feishu, spindle-gateway } -> spindle-core
```

## Quick Start

### 1. Start the Resident Daemon

Credentials default to `~/.config/spindle/dev.env` (or environment variables `SPINDLE_WORKER_APP_ID`, `SPINDLE_WORKER_APP_SECRET`):

```bash
cargo run --release -p spindle-cli -- daemon --listen 127.0.0.1:7841
```

### 2. Connect via Streamable HTTP MCP (`/mcp`)

Point any MCP client (Dora, Meerkat, Claude Code, Codex, etc.) to:

```text
http://127.0.0.1:7841/mcp
```

Exposed MCP tools:
- `spindle_spawn` — Spawn an ACP worker session and bind it to a new IM thread (auto-creates/reuses a dedicated Feishu topic group + P2P entry card when targeting a `direct_user`).
- `spindle_post` — Post a message into the thread (set `mention_worker: true` to naturally `@` and trigger the worker; omit it for side discussion).
- `spindle_approve` — Resolve a pending permission request (`blocked` state).
- `spindle_context` — Fetch the unified thread context ledger (humans, host bots, worker replies, tool calls, approvals).
- `spindle_events` — Query persisted monotonic events (`after_seq`, `kinds`, `limit`).
- `spindle_sessions` — List active/historical sessions.
- `spindle_close` — Close a session and terminate the worker process.

Real-time event stream (SSE):

```bash
curl -N "http://127.0.0.1:7841/api/v1/events?stream=true&after_seq=0&kinds=turn_completed,approval_requested,mentioned"
```

### 3. CLI Subcommands

```bash
spindle status
spindle spawn --title "Fix auth lock" --cwd /path/to/repo --owner-open-id ou_xxx --prompt "Inspect auth.rs"
spindle post <session_id> "Check v2 path too" --mention-worker
spindle context <session_id>
spindle events --session-id <session_id> --stream
spindle close <session_id>
```

## Verification

```bash
# Fast hermetic E2E (SQLite + ACP + MCP + @-triggering + approval + topic-group reuse)
cargo test --workspace

# Live Feishu + real `jimu acp` (gpt-6-luna) E2E (uses ~/.config/spindle/dev.env)
cargo test --test feishu_live_e2e -- --ignored --nocapture
```
