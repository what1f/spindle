use crate::ids::{ApprovalId, EntryId, EventSeq, ImPlatform, QuestionId, SessionId};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attachment {
    pub filename: String,
    #[serde(default)]
    pub mime_type: Option<String>,
    /// Local file path on disk (downloaded inbound file or source outbound file).
    pub local_path: String,
    #[serde(default)]
    pub size_bytes: Option<u64>,
    #[serde(default)]
    pub im_file_key: Option<String>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRecord {
    pub id: SessionId,
    pub title: String,
    /// Target execution node (`local` or remote node ID).
    #[serde(default = "crate::node::default_local_node_id")]
    pub node_id: String,
    pub runtime_kind: String,
    pub agent_command: String,
    pub cwd: String,
    pub state: SessionState,
    pub thread: ThreadRef,
    pub worker_bot_id: String,
    pub worker_bot_name: String,
    /// Persistent runtime handle reference for restart recovery (`herdr` addr / `rex` session:block).
    #[serde(default)]
    pub runtime_ref: Option<String>,
    /// True if Spindle spawned this agent process; false if attached to an existing terminal.
    #[serde(default = "default_true")]
    pub owned_runtime: bool,
    /// Context ledger entry ID last delivered to the worker agent for incremental context injection.
    #[serde(default)]
    pub last_seen_entry_id: EntryId,
    #[serde(default)]
    pub watch_events: Vec<EventKind>,
    #[serde(default)]
    pub notify_mentions: Vec<Mention>,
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
    Question,
    QuestionAnswer,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuestionOption {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuestionAnswer {
    pub question_id: QuestionId,
    #[serde(default)]
    pub selected_option_ids: Vec<String>,
    #[serde(default)]
    pub free_text: Option<String>,
    #[serde(default)]
    pub cancelled: bool,
    pub answered_by: Actor,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentPreset {
    pub runtime: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub hooks: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CopyOverrides {
    #[serde(default)]
    pub locale: Option<String>,
    #[serde(default)]
    pub approval_title: Option<String>,
    #[serde(default)]
    pub allow_label: Option<String>,
    #[serde(default)]
    pub reject_label: Option<String>,
    #[serde(default)]
    pub question_title: Option<String>,
    #[serde(default)]
    pub submit_label: Option<String>,
    #[serde(default)]
    pub cancel_label: Option<String>,
    #[serde(default)]
    pub input_placeholder: Option<String>,
    #[serde(default)]
    pub select_placeholder: Option<String>,
    #[serde(default)]
    pub submitted_toast: Option<String>,
    #[serde(default)]
    pub open_chat_label: Option<String>,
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
    QuestionAsked,
    QuestionAnswered,
    TurnCancelled,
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
