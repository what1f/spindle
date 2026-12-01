# Spindle Architecture

Spindle is a standalone local gateway daemon that binds a background coding agent session (Phase 1: ACP v1 such as `jimu acp`; future: Rex / Herdr) 1:1 to an IM thread (Phase 1: Feishu; future: Slack), allowing humans, host bots (e.g. Dora / Meerkat), and the worker agent to collaborate inside the same thread.

## Dependency Graph (Strict One-Way DAG)

```
                  +--> spindle-store -----+
                  +--> spindle-acp -------+
                  +--> spindle-herdr -----+--> spindle-core (pure types, traits & terminal helpers, zero I/O)
spindle-cli ------+--> spindle-rex -------+
                  +--> spindle-im-feishu -+
                  +--> spindle-gateway ---+
```

### Hard Architectural Boundaries
1. `spindle-core` has **zero** network, database, or subprocess dependencies. It owns all domain models, IDs, events, errors, pure terminal text helpers (`terminal.rs`), and port traits (`SpindleStore`, `AgentRuntime`, `AgentSessionHandle`, `ImTransport`).
2. `spindle-gateway` depends **only** on `spindle-core` (plus HTTP/MCP framing). It MUST NEVER depend on concrete store, runtime (`acp`/`herdr`/`rex`), or IM crates. All concrete implementations are injected via traits from `spindle-cli` or E2E tests.
3. `spindle-acp`, `spindle-herdr` (`hc` / `herdr-core`), and `spindle-rex` (`rex`) each implement `AgentRuntime` independently.
   - `spindle-herdr` and `spindle-rex` provide complete **zero-hook base capabilities** via native event streams (`hc events --json`, `rex events --json`, OSC 7501), screen delta capture, and `attach_ref` for existing terminals.
   - Temporary session-scoped hooks (`enable_hooks: true`, default `false`) are strictly opt-in enhancements routed through `POST /api/v1/internal/hooks/{session_id}` into `AgentSessionHandle::ingest_hook_event` without mutating global agent config files.
4. `spindle-im-feishu` implements `ImTransport` for Feishu (independent Worker Bot WebSocket long connection, topic group auto-creation/reuse for P2P targets, `reply_in_thread`, CardKit 2.0 streaming cards, interactive approval buttons, and P2P entry card). It knows nothing about ACP or SQLite.
5. `spindle-store` implements `SpindleStore` on SQLite (WAL mode). It owns the persistent Source of Truth for sessions, bindings, unified context entries, monotonic event log, approvals, and dedicated Feishu topic groups.
6. `spindle-cli` is the thin composition root (`spindle` binary): `daemon` (runs Gateway + Feishu WS + ACP runtime + MCP/HTTP server) and thin HTTP CLI subcommands (`spawn`, `post`, `approve`, `context`, `events`, `sessions`, `close`, `status`).

## Core Collaboration Semantics
- **1 Thread = 1 Worker Session**, initiated only by host bots (via MCP) or CLI.
- **Unified Context Ledger**: Every non-echo message from humans, host bots, or the worker agent, plus tool summaries and approvals, is recorded in `spindle-store` in order.
- **Natural `@` Triggering in Thread**:
  - Messages in the thread that `@` the Worker Bot trigger a turn on the attached worker agent (or answer a text-based blocked state).
  - Messages that do NOT `@` the Worker Bot (e.g., `@human`, `@host_bot`, or side discussion) are persisted into the unified context and emit `MessagePosted` (with mentions), without interrupting the worker.
  - `spawn` with an initial `prompt` immediately mirrors the task into the thread and starts the first turn.
  - Echo messages posted by the Worker Bot itself are tracked by `im_message_id` and ignored on inbound WS delivery to guarantee zero loops.
- **Feishu P2P Support via Dedicated Topic Group**:
  - Feishu P2P chats do not support native threads. When `spawn` targets a Feishu user (`owner_open_id` / P2P), `spindle-im-feishu` reuses (or creates) a dedicated Feishu topic group (`chat_mode: "topic"`) containing the owner + Worker Bot (+ optional configured collaborator bots), opens the new thread there, and sends a compact entry card with a direct applink to the owner's P2P chat.
  - When `spawn` targets an existing group `chat_id`, it creates the thread directly inside that group.
- **Pull & Stream Primitives (No Opinionated Waiting Loops)**:
  - Every significant state change emits a persisted event with a monotonically increasing `seq: u64`.
  - Callers specify optional `watch_events` metadata and consume events via basic primitives: `spindle_events` (query `after_seq`, `kinds`, `limit`) or SSE `GET /api/v1/events`. Callers decide whether to poll, block, or subscribe.
  - Callers fetch thread context on demand via `spindle_context` (`after_entry_id`, `limit`).

## MCP & HTTP Surfaces
Single resident daemon listens on local HTTP (default `127.0.0.1:7841`):
- `POST /mcp`: Streamable HTTP MCP JSON-RPC 2.0 endpoint exposing:
  - `spindle_spawn`
  - `spindle_post`
  - `spindle_approve`
  - `spindle_context`
  - `spindle_events`
  - `spindle_sessions`
  - `spindle_close`
- `GET /api/v1/health`
- `POST /api/v1/sessions` (spawn)
- `GET /api/v1/sessions`
- `GET /api/v1/sessions/:id`
- `POST /api/v1/sessions/:id/post`
- `POST /api/v1/sessions/:id/approve`
- `GET /api/v1/sessions/:id/context`
- `POST /api/v1/sessions/:id/close`
- `GET /api/v1/events` (JSON query when `Accept: application/json`, SSE stream when `Accept: text/event-stream` or `?stream=1`)
