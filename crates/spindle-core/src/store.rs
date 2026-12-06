use crate::error::SpindleResult;
use crate::ids::{ApprovalId, EntryId, ImPlatform, SessionId};
use crate::model::{
    ApprovalDecision, ApprovalRecord, ContextEntry, ContextEntryKind, EventKind, EventQuery,
    NewContextEntry, SessionRecord, SessionState, SpindleEvent,
};
use async_trait::async_trait;
use serde_json::Value;

#[async_trait]
pub trait SpindleStore: Send + Sync {
    async fn create_session(&self, session: SessionRecord) -> SpindleResult<()>;

    async fn get_session(&self, id: &SessionId) -> SpindleResult<Option<SessionRecord>>;

    async fn list_sessions(&self, include_closed: bool) -> SpindleResult<Vec<SessionRecord>>;

    async fn update_session_state(&self, id: &SessionId, state: SessionState) -> SpindleResult<()>;

    /// Persist the latest context entry ID delivered to the worker agent.
    async fn update_session_last_seen(
        &self,
        id: &SessionId,
        entry_id: EntryId,
    ) -> SpindleResult<()>;

    /// Cancel all pending approvals for a session (e.g. during daemon restart reconciliation).
    async fn cancel_pending_approvals(
        &self,
        session_id: &SessionId,
    ) -> SpindleResult<Vec<ApprovalId>>;

    /// Find an active/historical session bound to a given platform thread/root message.
    async fn find_session_by_thread(
        &self,
        platform: ImPlatform,
        chat_id: &str,
        root_or_thread_id: &str,
    ) -> SpindleResult<Option<SessionRecord>>;

    async fn append_context(&self, entry: NewContextEntry) -> SpindleResult<ContextEntry>;

    async fn list_context(
        &self,
        session_id: &SessionId,
        after_entry_id: Option<EntryId>,
        kinds: &[ContextEntryKind],
        limit: Option<usize>,
    ) -> SpindleResult<Vec<ContextEntry>>;

    async fn append_event(
        &self,
        session_id: &SessionId,
        kind: EventKind,
        payload: Value,
    ) -> SpindleResult<SpindleEvent>;

    async fn query_events(&self, query: EventQuery) -> SpindleResult<Vec<SpindleEvent>>;

    async fn create_approval(&self, approval: ApprovalRecord) -> SpindleResult<()>;

    async fn get_approval(&self, id: &ApprovalId) -> SpindleResult<Option<ApprovalRecord>>;

    async fn resolve_approval(
        &self,
        id: &ApprovalId,
        decision: &ApprovalDecision,
    ) -> SpindleResult<Option<ApprovalRecord>>;

    /// Track outbound IM message IDs emitted by Spindle itself for loop-free echo suppression.
    async fn record_outbound_message_id(
        &self,
        platform: ImPlatform,
        im_message_id: &str,
    ) -> SpindleResult<()>;

    async fn is_outbound_message_id(
        &self,
        platform: ImPlatform,
        im_message_id: &str,
    ) -> SpindleResult<bool>;

    /// Cache dedicated topic group chat_id per (platform, owner_open_id).
    async fn get_dedicated_group(
        &self,
        platform: ImPlatform,
        owner_key: &str,
    ) -> SpindleResult<Option<String>>;

    async fn set_dedicated_group(
        &self,
        platform: ImPlatform,
        owner_key: &str,
        chat_id: &str,
    ) -> SpindleResult<()>;
}
