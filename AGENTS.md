# Spindle Engineering Rules

1. **Respect Crate Boundaries**: Never violate the DAG in `ARCHITECTURE.md`. `spindle-gateway` must never import concrete store, ACP, or Feishu crates.
2. **No Legacy Compatibility / No Fallbacks**: Brand-new project. Write the cleanest final schema and API directly; no legacy shims or hardcoded fallback models.
3. **Zero Unit Tests — Minimal High-Value E2E Only**:
   - Do NOT write unit tests or brittle mocks of internal helpers.
   - Write only 1–3 focused end-to-end tests covering the real core workflows (in-process `gateway_e2e.rs` with mock IM + ACP, and ignored `feishu_live_e2e.rs` against real Feishu + `jimu acp`).
   - Zero `sleep`-based polling in tests; use event channels / notifications with explicit timeouts.
4. **Minimal, Clean IM Copy**:
   - Keep Feishu cards crisp and uncluttered. Do not expose internal system jargon, environment variable names, or dot-joined metadata (`·`). Use visual status indicators and clean markdown.
5. **Never Print Secrets**: Never log or print `app_secret`, `tenant_access_token`, `user_access_token`, or `refresh_token`.
6. **Git Hygiene**: Local commits only; do not push. Keep diffs tightly scoped to assigned crate(s).
