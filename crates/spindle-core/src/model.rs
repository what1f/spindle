use crate::ids::{ApprovalId, EntryId, EventSeq, ImPlatform, SessionId};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    Idle,
    Working,
    Blocked,
    Done,
    Failed,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorKind {
    Human,
    HostBot,
    WorkerAgent,
    System,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Actor {
    pub kind: ActorKind,
    /// Platform-native ID (e.g. Feishu open_id) or logical host/worker name.
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mention {
    pub id: String,
    pub name: String,
    /// True if this mention targets the Worker Bot attached to the thread.
    #[serde(default)]
    pub is_worker: bool,
}

/// Where to open the thread when spawning a session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ThreadTarget {
    /// Open directly inside an existing IM group / channel.
    Group { chat_id: String },
    /// Target a human user's P2P chat (Feishu creates/reuses a dedicated topic group
    /// for owner + worker bot and sends an entry link card to P2P).
    DirectUser {
        owner_open_id: String,
        /// Optional collaborator bot open_ids to include in the dedicated topic group.
        #[serde(default)]
        collaborator_open_ids: Vec<String>,
        /// Optional P2P chat_id if already known; otherwise send entry card by open_id.
        #[serde(default)]
        p2p_chat_id: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRef {
    pub platform: ImPlatform,
    /// The chat/channel where the thread lives (group chat_id or dedicated topic group chat_id).
    pub chat_id: String,
    /// The root message ID (e.g. Feishu `om_...` root message) used for `reply_in_thread`.
    pub root_message_id: String,
    /// Platform thread ID if returned (e.g. Feishu `omt_...`), falls back to `root_message_id`.
    pub thread_id: String,
    /// Optional direct applink to jump into the thread/group.
    #[serde(default)]
    pub thread_url: Option<String>,
    /// Optional entry card message ID posted to the owner's P2P chat.
    #[serde(default)]
    pub p2p_entry_message_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRecord {
    pub id: SessionId,
    pub title: String,
    pub runtime_kind: String,
    pub agent_command: String,
    pub cwd: String,
    pub state: SessionState,
    pub thread: ThreadRef,
    pub worker_bot_id: String,
    pub worker_bot_name: String,
    #[serde(default)]
    pub watch_events: Vec<EventKind>,
    #[serde(default)]
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextEntryKind {
    Message,
    ToolCall,
    ApprovalRequest,
    ApprovalResolution,
    SystemNote,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextEntry {
    pub id: EntryId,
    pub session_id: SessionId,
    pub kind: ContextEntryKind,
    pub actor: Actor,
    pub text: String,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    #[serde(default)]
    pub im_message_id: Option<String>,
    #[serde(default)]
    pub metadata: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewContextEntry {
    pub session_id: SessionId,
    pub kind: ContextEntryKind,
    pub actor: Actor,
    pub text: String,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    #[serde(default)]
    pub im_message_id: Option<String>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalOption {
    pub option_id: String,
    pub label: String,
    /// Hint such as `allow_once`, `allow_always`, `reject_once`, `reject_always`.
    pub kind: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalStatus {
    Pending,
    Resolved,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalRecord {
    pub id: ApprovalId,
    pub session_id: SessionId,
    pub title: String,
    pub summary: String,
    pub options: Vec<ApprovalOption>,
    pub status: ApprovalStatus,
    #[serde(default)]
    pub selected_option_id: Option<String>,
    #[serde(default)]
    pub resolved_by: Option<Actor>,
    #[serde(default)]
    pub im_message_id: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub resolved_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalDecision {
    pub option_id: String,
    #[serde(default)]
    pub cancelled: bool,
    pub resolved_by: Actor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    SessionCreated,
    StateChanged,
    MessagePosted,
    Mentioned,
    ApprovalRequested,
    ApprovalResolved,
    TurnCompleted,
    SessionFailed,
    SessionClosed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpindleEvent {
    pub seq: EventSeq,
    pub session_id: SessionId,
    pub kind: EventKind,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EventQuery {
    #[serde(default)]
    pub session_id: Option<SessionId>,
    #[serde(default)]
    pub after_seq: EventSeq,
    #[serde(default)]
    pub kinds: Vec<EventKind>,
    #[serde(default)]
    pub limit: Option<usize>,
}
