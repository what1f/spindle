//! SQLite-backed implementation of the Spindle ledger.
mod rows;

use async_trait::async_trait;
use chrono::Utc;
use rows::{tag, timestamp};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use spindle_core::{
    ApprovalDecision, ApprovalId, ApprovalRecord, ContextEntry, ContextEntryKind, EntryId,
    EventKind, EventQuery, ImPlatform, NewContextEntry, SessionId, SessionRecord, SessionState,
    SpindleError, SpindleEvent, SpindleResult, SpindleStore,
};
use std::{path::Path, sync::Arc};
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct SqliteStore {
    connection: Arc<Mutex<Connection>>,
}

fn store_error(err: rusqlite::Error) -> SpindleError {
    SpindleError::Store(err.to_string())
}

fn sql_limit(limit: Option<usize>) -> i64 {
    limit.map_or(-1, |n| i64::try_from(n).unwrap_or(i64::MAX))
}

impl SqliteStore {
    pub fn open(path: impl AsRef<Path>) -> SpindleResult<Self> {
        Self::configure(Connection::open(path).map_err(store_error)?)
    }

    pub fn open_in_memory() -> SpindleResult<Self> {
        Self::configure(Connection::open_in_memory().map_err(store_error)?)
    }

    fn configure(connection: Connection) -> SpindleResult<Self> {
        connection
            .execute_batch(include_str!("schema.sql"))
            .map_err(store_error)?;
        Ok(Self {
            connection: Arc::new(Mutex::new(connection)),
        })
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> SpindleResult<T> {
        let connection = self.connection.clone().lock_owned().await;
        tokio::task::spawn_blocking(move || operation(&connection))
            .await
            .map_err(|e| SpindleError::Internal(e.to_string()))?
            .map_err(store_error)
    }
}

#[async_trait]
impl SpindleStore for SqliteStore {
    async fn create_session(&self, session: SessionRecord) -> SpindleResult<()> {
        self.run(move |db| {
            let thread = session.thread;
            db.execute(
                "INSERT INTO sessions
                (id, title, node_id, runtime_kind, agent_command, cwd, state, platform, chat_id,
                 root_message_id, thread_id, thread_url, p2p_entry_message_id, worker_bot_id,
                 worker_bot_name, runtime_ref, owned_runtime, last_seen_entry_id,
                 watch_events_json, notify_mentions_json, metadata_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                params![
                    session.id.0,
                    session.title,
                    session.node_id,
                    session.runtime_kind,
                    session.agent_command,
                    session.cwd,
                    tag(json!(session.state)),
                    thread.platform.to_string(),
                    thread.chat_id,
                    thread.root_message_id,
                    thread.thread_id,
                    thread.thread_url,
                    thread.p2p_entry_message_id,
                    session.worker_bot_id,
                    session.worker_bot_name,
                    session.runtime_ref,
                    i64::from(session.owned_runtime),
                    session.last_seen_entry_id,
                    json!(session.watch_events).to_string(),
                    json!(session.notify_mentions).to_string(),
                    session.metadata.to_string(),
                    timestamp(session.created_at),
                    timestamp(session.updated_at)
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn get_session(&self, id: &SessionId) -> SpindleResult<Option<SessionRecord>> {
        let id = id.0.clone();
        self.run(move |db| {
            db.query_row("SELECT * FROM sessions WHERE id = ?", [id], rows::session)
                .optional()
        })
        .await
    }

    async fn list_sessions(&self, include_closed: bool) -> SpindleResult<Vec<SessionRecord>> {
        self.run(move |db| {
            db.prepare(
                "SELECT * FROM sessions WHERE ? OR state <> 'closed'
            ORDER BY created_at DESC, id",
            )?
            .query_map([include_closed], rows::session)?
            .collect()
        })
        .await
    }

    async fn update_session_state(&self, id: &SessionId, state: SessionState) -> SpindleResult<()> {
        let key = id.0.clone();
        let count = self
            .run(move |db| {
                db.execute(
                    "UPDATE sessions SET state = ?, updated_at = ? WHERE id = ?",
                    params![tag(json!(state)), timestamp(Utc::now()), key],
                )
            })
            .await?;
        if count == 0 {
            return Err(SpindleError::NotFound(id.to_string()));
        }
        Ok(())
    }

    async fn update_session_last_seen(
        &self,
        id: &SessionId,
        entry_id: EntryId,
    ) -> SpindleResult<()> {
        let key = id.0.clone();
        let count = self
            .run(move |db| {
                db.execute(
                    "UPDATE sessions SET last_seen_entry_id = MAX(last_seen_entry_id, ?), updated_at = ? WHERE id = ?",
                    params![entry_id, timestamp(Utc::now()), key],
                )
            })
            .await?;
        if count == 0 {
            return Err(SpindleError::NotFound(id.to_string()));
        }
        Ok(())
    }

    async fn cancel_pending_approvals(
        &self,
        session_id: &SessionId,
    ) -> SpindleResult<Vec<ApprovalId>> {
        let key = session_id.0.clone();
        self.run(move |db| {
            let mut stmt =
                db.prepare("SELECT id FROM approvals WHERE session_id = ? AND status = 'pending'")?;
            let ids: Vec<ApprovalId> = stmt
                .query_map([&key], |row| Ok(ApprovalId::from(row.get::<_, String>(0)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if !ids.is_empty() {
                db.execute(
                    "UPDATE approvals SET status = 'cancelled', resolved_at = ?
                     WHERE session_id = ? AND status = 'pending'",
                    params![timestamp(Utc::now()), &key],
                )?;
            }
            Ok(ids)
        })
        .await
    }

    async fn find_session_by_thread(
        &self,
        platform: ImPlatform,
        chat_id: &str,
        root_or_thread_id: &str,
    ) -> SpindleResult<Option<SessionRecord>> {
        let chat = chat_id.to_owned();
        let key = root_or_thread_id.to_owned();
        self.run(move |db| {
            db.query_row(
                "SELECT * FROM sessions WHERE
            platform = ?1 AND chat_id = ?2 AND (root_message_id = ?3 OR thread_id = ?3)
            ORDER BY (state = 'closed'), updated_at DESC, id LIMIT 1",
                params![platform.to_string(), chat, key],
                rows::session,
            )
            .optional()
        })
        .await
    }

    async fn append_context(&self, entry: NewContextEntry) -> SpindleResult<ContextEntry> {
        self.run(move |db| {
            db.query_row(
                "INSERT INTO context_entries
                 (session_id, kind, actor_json, text, mentions_json, im_message_id, metadata_json, created_at)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING *",
                params![
                    entry.session_id.0,
                    tag(json!(entry.kind)),
                    json!(entry.actor).to_string(),
                    entry.text,
                    json!(entry.mentions).to_string(),
                    entry.im_message_id,
                    entry.metadata.to_string(),
                    timestamp(Utc::now())
                ],
                rows::context,
            )
        })
        .await
    }

    async fn list_context(
        &self,
        session_id: &SessionId,
        after_entry_id: Option<EntryId>,
        kinds: &[ContextEntryKind],
        limit: Option<usize>,
    ) -> SpindleResult<Vec<ContextEntry>> {
        let id = session_id.0.clone();
        let kinds = kinds.to_vec();
        self.run(move |db| {
            let mut sql =
                String::from("SELECT * FROM context_entries WHERE session_id = ?1 AND id > ?2");
            if !kinds.is_empty() {
                sql.push_str(" AND kind IN (SELECT value FROM json_each(?3))");
            }
            sql.push_str(" ORDER BY id LIMIT ?4");
            db.prepare(&sql)?
                .query_map(
                    params![
                        id,
                        after_entry_id.unwrap_or(0),
                        json!(kinds).to_string(),
                        sql_limit(limit)
                    ],
                    rows::context,
                )?
                .collect()
        })
        .await
    }

    async fn append_event(
        &self,
        session_id: &SessionId,
        kind: EventKind,
        payload: Value,
    ) -> SpindleResult<SpindleEvent> {
        let id = session_id.0.clone();
        self.run(move |db| {
            db.query_row(
                "INSERT INTO events (session_id, kind, payload_json, created_at)
            VALUES (?, ?, ?, ?) RETURNING *",
                params![
                    id,
                    tag(json!(kind)),
                    payload.to_string(),
                    timestamp(Utc::now())
                ],
                rows::event,
            )
        })
        .await
    }

    async fn query_events(&self, query: EventQuery) -> SpindleResult<Vec<SpindleEvent>> {
        self.run(move |db| {
            let mut sql = String::from("SELECT * FROM events WHERE seq > ?1");
            if query.session_id.is_some() {
                sql.push_str(" AND session_id = ?2");
            }
            if !query.kinds.is_empty() {
                sql.push_str(" AND kind IN (SELECT value FROM json_each(?3))");
            }
            sql.push_str(" ORDER BY seq ASC LIMIT ?4");
            db.prepare(&sql)?
                .query_map(
                    params![
                        i64::try_from(query.after_seq).unwrap_or(i64::MAX),
                        query.session_id.map(|id| id.0),
                        json!(query.kinds).to_string(),
                        sql_limit(query.limit)
                    ],
                    rows::event,
                )?
                .collect()
        })
        .await
    }

    async fn create_approval(&self, approval: ApprovalRecord) -> SpindleResult<()> {
        self.run(move |db| {
            db.execute(
                "INSERT INTO approvals (id, session_id, title, summary, options_json, status,
                selected_option_id, resolved_by_json, im_message_id, created_at, resolved_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                params![
                    approval.id.0,
                    approval.session_id.0,
                    approval.title,
                    approval.summary,
                    json!(approval.options).to_string(),
                    tag(json!(approval.status)),
                    approval.selected_option_id,
                    approval.resolved_by.map(|a| json!(a).to_string()),
                    approval.im_message_id,
                    timestamp(approval.created_at),
                    approval.resolved_at.map(timestamp)
                ],
            )?;
            Ok(())
        })
        .await
    }

    async fn get_approval(&self, id: &ApprovalId) -> SpindleResult<Option<ApprovalRecord>> {
        let id = id.0.clone();
        self.run(move |db| {
            db.query_row("SELECT * FROM approvals WHERE id = ?", [id], rows::approval)
                .optional()
        })
        .await
    }

    async fn resolve_approval(
        &self,
        id: &ApprovalId,
        decision: &ApprovalDecision,
    ) -> SpindleResult<Option<ApprovalRecord>> {
        let id = id.0.clone();
        let decision = decision.clone();
        self.run(move |db| {
            let (status, selection) = if decision.cancelled {
                ("cancelled", None)
            } else {
                ("resolved", Some(decision.option_id))
            };
            db.query_row(
                "UPDATE approvals SET status = ?, selected_option_id = ?, resolved_by_json = ?,
                resolved_at = ? WHERE id = ? AND status = 'pending' RETURNING *",
                params![
                    status,
                    selection,
                    json!(decision.resolved_by).to_string(),
                    timestamp(Utc::now()),
                    id
                ],
                rows::approval,
            )
            .optional()
        })
        .await
    }

    async fn record_outbound_message_id(
        &self,
        platform: ImPlatform,
        im_message_id: &str,
    ) -> SpindleResult<()> {
        let id = im_message_id.to_owned();
        self.run(move |db| {
            db.execute(
                "INSERT INTO outbound_messages (platform, im_message_id, created_at) VALUES (?, ?, ?)
                 ON CONFLICT(platform, im_message_id) DO NOTHING",
                params![platform.to_string(), id, timestamp(Utc::now())],
            )?;
            Ok(())
        }).await
    }

    async fn is_outbound_message_id(
        &self,
        platform: ImPlatform,
        im_message_id: &str,
    ) -> SpindleResult<bool> {
        let id = im_message_id.to_owned();
        self.run(move |db| {
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM outbound_messages WHERE platform = ? AND im_message_id = ?)",
                params![platform.to_string(), id],
                |row| row.get(0),
            )
        }).await
    }

    async fn get_dedicated_group(
        &self,
        platform: ImPlatform,
        owner_key: &str,
    ) -> SpindleResult<Option<String>> {
        let owner = owner_key.to_owned();
        self.run(move |db| {
            db.query_row(
                "SELECT chat_id FROM dedicated_groups WHERE platform = ? AND owner_key = ?",
                params![platform.to_string(), owner],
                |row| row.get(0),
            )
            .optional()
        })
        .await
    }

    async fn set_dedicated_group(
        &self,
        platform: ImPlatform,
        owner_key: &str,
        chat_id: &str,
    ) -> SpindleResult<()> {
        let owner = owner_key.to_owned();
        let chat = chat_id.to_owned();
        self.run(move |db| {
            db.execute(
                "INSERT INTO dedicated_groups (platform, owner_key, chat_id, updated_at) VALUES (?, ?, ?, ?)
                 ON CONFLICT(platform, owner_key) DO UPDATE SET
                 chat_id = excluded.chat_id, updated_at = excluded.updated_at",
                params![platform.to_string(), owner, chat, timestamp(Utc::now())],
            )?;
            Ok(())
        }).await
    }
}
