# Spindle Architecture

Spindle is a standalone local gateway daemon that binds background coding agent sessions (`acp`, `herdr` / `hc`, `rex`) 1:1 to IM threads (native Rust transports for **Feishu**, **Slack**, and **Discord**), allowing humans, host bots (e.g. Dora / Meerkat), and worker agents to collaborate inside the same thread with a unified SQLite context ledger.

## Dependency Graph (Strict One-Way DAG)

```
                  +--> spindle-store -------+
                  +--> spindle-acp ---------+
                  +--> spindle-herdr -------+--> spindle-core (pure types, traits & helpers, zero I/O)
spindle-cli ------+--> spindle-rex ---------+
                  +--> spindle-im-feishu ---+
                  +--> spindle-im-slack ----+
                  +--> spindle-im-discord --+
                  +--> spindle-plugin ------+
                  +--> spindle-gateway -----+
```

### Hard Architectural Boundaries
1. `spindle-core` has **zero** network, database, or subprocess dependencies. It owns all domain models (`SessionRecord`, `Attachment`, `AgentPreset`, `CopyOverrides`), IDs (`ImPlatform::{Feishu, Slack, Discord, Mock, Custom(String)}`), events, errors, terminal/transcript parsers (`terminal.rs`, `transcript.rs`), and port traits (`SpindleStore`, `AgentRuntime`, `AgentSessionHandle`, `ImTransport`).
2. `spindle-gateway` depends **only** on `spindle-core` (plus Axum HTTP/MCP framing). It NEVER depends on concrete store, runtime, or IM crates. All concrete implementations are injected via traits from `spindle-cli` or E2E tests.
3. Agent runtimes (`spindle-acp`, `spindle-herdr`, `spindle-rex`) implement `AgentRuntime` independently:
   - `spindle-acp` drives direct ACP v1 stdio child processes (`jimu acp`, `claude-code-acp`) with zero external multiplexer dependency.
   - `spindle-herdr` and `spindle-rex` host live PTY terminals with full **zero-hook base capabilities** (OSC 7501 status streams, read-only JSONL transcript auto-discovery for `claude`/`codex`/`pi`, screen delta fallback, and `attach_ref` with explicit `preserve_on_close`).
   - Temporary session-scoped hooks (`hooks = true`, default `false`) are strictly opt-in and never mutate global `~/.claude` or `~/.pi` configs. Claude Code ephemeral hook scripts route `PermissionRequest` and `PreToolUse(AskUserQuestion)` through blocking `POST /api/v1/internal/hooks/{id}/interact` and non-blocking events through `POST /api/v1/internal/hooks/{id}`.
4. Native IM transports (`spindle-im-feishu`, `spindle-im-slack`, `spindle-im-discord`) each implement `ImTransport` cleanly in Rust with local-first long connections (zero public domain required):
   - **Feishu**: Protobuf WebSocket long connection, reusable dedicated topic groups for P2P targets, CardKit 2.0 streaming, structured approval & `AskUserQuestion` interactive cards, inbound/outbound image & file attachments, sender display-name caching, and `en_us`/`zh_cn` i18n + `CopyOverrides`.
   - **Slack**: Socket Mode WebSocket (immediate `envelope_id` ACK) + Slack Web API, native threads/DMs, throttled `chat.update` streaming, Block Kit approval & `AskUserQuestion` interactive actions, and external file upload / private file download.
   - **Discord**: Gateway v10 WebSocket (heartbeat + resume) + REST v10, channel thread creation + DM entry links, throttled Embed streaming, Action Row / Select Menu / Modal interactive cards, and multipart attachment uploads / CDN downloads.
   - **External IM Plugins (`spindle-plugin`)**: Language-agnostic stdio JSON-RPC 2.0 bridge implementing `ImTransport` for arbitrary custom platforms (`[im.plugins.<name>]`), routed alongside native transports via `ImPlatform::Custom(String)`.
5. `spindle-store` implements `SpindleStore` on SQLite (WAL mode) as the persistent Source of Truth for sessions (including `runtime_ref`, `owned_runtime`, and `last_seen_entry_id`), unified context entries, monotonic events, approvals, outbound echo IDs, and dedicated topic groups.
6. `spindle-cli` is the thin composition root (`spindle` binary): resident multi-IM `daemon` (with PID file lifecycle and macOS `launchd` `service` commands), `init` CLI detector, shorthand preset launcher (`spindle <preset>`), and thin HTTP CLI subcommands.

## Core Collaboration Semantics
- **1 Thread = 1 Worker Session**, initiated by host bots (via MCP) or CLI.
- **Multi-IM Routing**: A single `spindle daemon` can run Feishu, Slack, and Discord simultaneously; `spawn` selects the target platform (`platform` or configured default), and all subsequent operations route by `session.thread.platform`.
- **Natural `@` Triggering + Incremental Unread Context Injection**:
  - Thread messages without `@worker` are persisted into the unified SQLite context ledger without interrupting the worker.
  - When a participant subsequently `@worker`s (or posts with `mention_worker: true`), `spindle-gateway` fetches all unread non-worker messages between `last_seen_entry_id` and the triggering message, prepends them as a concise incremental context block (including any inbound attachment paths), and advances `last_seen_entry_id` so prior messages are never duplicated.
  - When no side discussion occurred, the triggering message is forwarded cleanly with zero wrapper overhead.
- **Inbound & Outbound Attachments**: Inbound images/files from Feishu, Slack, and Discord are downloaded to `attachment_dir` and passed as local file paths to the worker; outbound `spindle_post` / CLI `--attach` uploads files directly into the thread.
- **Daemon Restart Self-Healing**: On startup (`reconcile_on_startup`), `spindle-gateway` inspects all non-closed sessions in SQLite: surviving `herdr`/`rex` terminals are automatically reattached via `runtime_ref` (preserving `owned_runtime` semantics), stale pending approvals are cancelled, and dead ACP processes or vanished terminals are cleanly marked `closed` (`reason = "daemon_restarted"`).
- **Pull & Stream Primitives**: Every state transition emits a persisted monotonic event (`seq: u64`) consumable via `spindle_events` or SSE `GET /api/v1/events`.

## MCP & HTTP Surfaces
Single resident daemon listens on local HTTP (default `127.0.0.1:7841`):
- `POST /mcp`: Streamable HTTP MCP JSON-RPC 2.0 endpoint exposing `spindle_agents`, `spindle_spawn`, `spindle_post`, `spindle_cancel`, `spindle_approve`, `spindle_ask_user`, `spindle_context`, `spindle_events`, `spindle_wait`, `spindle_sessions`, `spindle_close`.
- HTTP REST & SSE:
  - `GET /api/v1/health`, `POST /api/v1/reload`, `GET /api/v1/agents`
  - `POST /api/v1/sessions`, `GET /api/v1/sessions`, `GET /api/v1/sessions/:id`
  - `POST /api/v1/sessions/:id/post`, `POST /api/v1/sessions/:id/cancel`, `POST /api/v1/sessions/:id/approve`, `POST /api/v1/sessions/:id/ask`, `POST /api/v1/sessions/:id/answer`, `POST /api/v1/sessions/:id/close`
  - `GET /api/v1/sessions/:id/context`, `GET /api/v1/sessions/:id/wait`, `GET /api/v1/events` (JSON / SSE)
  - `POST /api/v1/internal/hooks/:id`, `POST /api/v1/internal/hooks/:id/interact`
