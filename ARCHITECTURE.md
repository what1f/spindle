# Spindle Architecture

Spindle is a unified gateway and remote-node bridge that binds background coding agent sessions (`acp`, `herdr` / `hc`, `rex`) 1:1 to IM threads (native Rust transports for **Feishu**, **Slack**, and **Discord**), allowing humans, host bots (e.g. Dora / Meerkat), and worker agents across one or multiple machines to collaborate inside the same thread with a unified SQLite context ledger.

## Dependency Graph (Strict One-Way DAG)

```
                  +--> spindle-store -------+
                  +--> spindle-acp ---------+
                  +--> spindle-herdr -------+
                  +--> spindle-rex ---------+--> spindle-core (pure types, traits & helpers, zero I/O)
spindle-cli ------+--> spindle-im-feishu ---+
                  +--> spindle-im-slack ----+
                  +--> spindle-im-discord --+
                  +--> spindle-plugin ------+
                  +--> spindle-cluster -----+
                  +--> spindle-gateway -----+
```

### Hard Architectural Boundaries
1. `spindle-core` has **zero** network, database, or subprocess dependencies. It owns all domain models (`SessionRecord`, `Attachment`, `AgentPreset`, `NodeInfo`, `CopyOverrides`), IDs (`ImPlatform::{Feishu, Slack, Discord, Mock, Custom(String)}`), events, errors, terminal/transcript parsers (`terminal.rs`, `transcript.rs`), and port traits (`SpindleStore`, `AgentRuntime`, `AgentSessionHandle`, `ImTransport`, `NodeRegistry`).
2. `spindle-gateway` depends **only** on `spindle-core` (plus Axum HTTP/MCP framing and Bearer token auth middleware). It NEVER depends on concrete store, runtime, cluster, or IM crates. All concrete implementations are injected via traits from `spindle-cli` or E2E tests.
3. Agent runtimes (`spindle-acp`, `spindle-herdr`, `spindle-rex`) implement `AgentRuntime` independently:
   - `spindle-acp` drives direct ACP v1 stdio child processes (`jimu acp`, `claude-code-acp`) with cross-platform Windows `PATHEXT`/`.cmd` shim resolution and zero external multiplexer dependency.
   - `spindle-herdr` and `spindle-rex` host live PTY terminals with full **zero-hook base capabilities** (OSC 7501 status streams, read-only JSONL transcript auto-discovery for `claude`/`codex`/`pi`, screen delta fallback, and `attach_ref` with explicit `preserve_on_close`).
   - Temporary session-scoped hooks (`hooks = true`, default `false`) are strictly opt-in, never mutate global `~/.claude` or `~/.pi` configs, and invoke `spindle _hook` (pure Rust, zero `sh`/`jq`/`curl` dependencies, cross-platform across macOS/Linux/Windows) to route `PermissionRequest` and `PreToolUse(AskUserQuestion)` through blocking `POST /api/v1/internal/hooks/{id}/interact` and non-blocking events through `POST /api/v1/internal/hooks/{id}`.
4. Unified Hub & Remote Nodes (`spindle-cluster`):
   - `NodeHub` implements `spindle_core::NodeRegistry` and exposes `GET /ws/node` on the unified Axum router (protected by Bearer token auth).
   - `NodeClient` runs on any remote machine (macOS, Linux, Windows x64/ARM64 behind NAT), connects outbound over `ws://`/`wss://`, registers its local OS/arch/runtimes/presets, runs local agents, stages hub-downloaded attachments onto local disk, and hosts a local loopback hook relay so remote agent hooks forward seamlessly over the WebSocket channel back to the hub.
   - Reconnecting nodes report their surviving `active_sessions` so live sessions continue uninterrupted across transient network drops while dead sessions are closed cleanly.
5. Native IM transports (`spindle-im-feishu`, `spindle-im-slack`, `spindle-im-discord`) each implement `ImTransport` cleanly in Rust with local-first long connections (zero public domain required):
   - **Feishu**: Protobuf WebSocket long connection, reusable dedicated topic groups for P2P targets, CardKit 2.0 streaming, structured approval & `AskUserQuestion` interactive cards, inbound/outbound image & file attachments, sender display-name caching, `en_us`/`zh_cn` i18n + `CopyOverrides`, and one-click OAuth Device Flow bot registration & capability verification (`spindle_im_feishu::setup`).
   - **Slack**: Socket Mode WebSocket (immediate `envelope_id` ACK) + Slack Web API, native threads/DMs, throttled `chat.update` streaming, Block Kit approval & `AskUserQuestion` interactive actions, and external file upload / private file download.
   - **Discord**: Gateway v10 WebSocket (heartbeat + resume) + REST v10, channel thread creation + DM entry links, throttled Embed streaming, Action Row / Select Menu / Modal interactive cards, and multipart attachment uploads / CDN downloads.
   - **External IM Plugins (`spindle-plugin`)**: Language-agnostic stdio JSON-RPC 2.0 bridge implementing `ImTransport` for arbitrary custom platforms (`[im.plugins.<name>]`), routed alongside native transports via `ImPlatform::Custom(String)`.
6. `spindle-store` implements `SpindleStore` on SQLite (WAL mode) as the persistent Source of Truth for sessions (including `node_id`, `runtime_ref`, `owned_runtime`, and `last_seen_entry_id`), unified context entries, monotonic events, approvals, outbound echo IDs, and dedicated topic groups.
7. `spindle-cli` is the thin composition root (`spindle` binary): unified `server` (with optional built-in local node or `--hub-only`), remote `node` connector, `setup feishu` / `setup slack` bot provisioning, cross-platform `service` manager (macOS `launchd` and Windows Task Scheduler), `init [--server|--node]`, shorthand preset launcher (`spindle <preset>`), internal cross-platform `_hook` bridge, and thin HTTP CLI subcommands.

## Core Collaboration Semantics
- **1 Thread = 1 Worker Session**, initiated by host bots (via MCP) or CLI, executed on the local server node or any connected remote node (`--node <name>` or auto-routed by unique preset match).
- **Single Config File, Separated Schemas**: `~/.config/spindle/config.toml` holds `[server]` + `[im]` for hub configuration and `[node]` + `[agents]` for execution node configuration. Pure hub machines only need the server sections; pure node machines only need the node sections (with zero IM bot credentials).
- **Multi-IM Routing**: A single `spindle server` can run Feishu, Slack, and Discord simultaneously; `spawn` selects the target platform (`platform` or configured default), and all subsequent operations route by `session.thread.platform`.
- **Natural `@` Triggering + Incremental Unread Context Injection**:
  - Thread messages without `@worker` are persisted into the unified SQLite context ledger without interrupting the worker.
  - When a participant subsequently `@worker`s (or posts with `mention_worker: true`), `spindle-gateway` fetches all unread non-worker messages between `last_seen_entry_id` and the triggering message, prepends them as a concise incremental context block (staging any inbound attachments to the target remote node when applicable), and advances `last_seen_entry_id` so prior messages are never duplicated.
- **Inbound & Outbound Attachments**: Inbound images/files from Feishu, Slack, and Discord are downloaded to the hub's `attachment_dir` (and transparently staged to remote nodes); outbound `spindle_post` / CLI `--attach` uploads local files (inline base64 when targeting a remote hub) directly into the thread.
- **Daemon Restart Self-Healing**: On startup (`reconcile_on_startup`), `spindle-gateway` inspects all non-closed sessions in SQLite: surviving local `herdr`/`rex` terminals are automatically reattached via `runtime_ref`, stale pending approvals are cancelled, and dead processes are cleanly marked `closed` (`reason = "daemon_restarted"`).

## MCP & HTTP Surfaces
Single resident server listens on HTTP (default `127.0.0.1:7841`; non-loopback binds enforce `Authorization: Bearer <SPINDLE_TOKEN>`):
- `GET /ws/node`: Authenticated WebSocket channel for remote `spindle node` connections.
- `POST /mcp`: Streamable HTTP MCP JSON-RPC 2.0 endpoint exposing `spindle_nodes`, `spindle_agents`, `spindle_spawn`, `spindle_post`, `spindle_cancel`, `spindle_approve`, `spindle_ask_user`, `spindle_context`, `spindle_events`, `spindle_wait`, `spindle_sessions`, `spindle_close`.
- HTTP REST & SSE:
  - `GET /api/v1/health`, `POST /api/v1/reload`, `GET /api/v1/nodes`, `GET /api/v1/agents`
  - `POST /api/v1/sessions`, `GET /api/v1/sessions`, `GET /api/v1/sessions/:id`
  - `POST /api/v1/sessions/:id/post`, `POST /api/v1/sessions/:id/cancel`, `POST /api/v1/sessions/:id/approve`, `POST /api/v1/sessions/:id/ask`, `POST /api/v1/sessions/:id/answer`, `POST /api/v1/sessions/:id/close`
  - `GET /api/v1/sessions/:id/context`, `GET /api/v1/sessions/:id/wait`, `GET /api/v1/events` (JSON / SSE)
  - `POST /api/v1/internal/hooks/:id`, `POST /api/v1/internal/hooks/:id/interact`
