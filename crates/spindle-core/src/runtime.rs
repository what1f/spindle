use crate::error::SpindleResult;
use crate::ids::{ApprovalId, SessionId};
use crate::model::{ApprovalDecision, ApprovalOption, QuestionAnswer, QuestionOption};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use tokio::sync::mpsc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnAgentSpec {
    pub session_id: SessionId,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: String,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Optional model override (e.g. `gpt-6-luna`).
    #[serde(default)]
    pub model: Option<String>,
    /// Optional reference to attach an already-running terminal/pane instead of spawning a new one:
    /// - `herdr`: terminal address or name (e.g. `t3` or `reviewer`)
    /// - `rex`: `<session>:<block_id>` or `<block_id>` (uses active `REX_SESSION`)
    #[serde(default)]
    pub attach_ref: Option<String>,
    /// If true, closing this session detaches without terminating the underlying terminal.
    #[serde(default)]
    pub preserve_on_close: bool,
    /// Opt-in temporary session-scoped hook enhancement (never mutates global agent configs).
    /// Must remain false by default; base capabilities work without hooks.
    #[serde(default)]
    pub enable_hooks: bool,
    /// Optional local callback URL injected by the gateway when `enable_hooks` is true.
    #[serde(default)]
    pub hook_endpoint: Option<String>,
}

/// Optional structured signals pushed back from temporary agent hooks/extensions.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuntimeHookEvent {
    SessionBound {
        agent_kind: String,
        #[serde(default)]
        agent_session_id: Option<String>,
        #[serde(default)]
        transcript_path: Option<String>,
    },
    ToolCall {
        tool_call_id: String,
        title: String,
        status: String,
        #[serde(default)]
        summary: Option<String>,
    },
    AssistantMessage {
        text: String,
    },
    ApprovalNeeded {
        title: String,
        summary: String,
    },
    TurnCompleted {
        #[serde(default)]
        summary: Option<String>,
    },
}

/// Blocking interactive hook request sent to `POST /api/v1/internal/hooks/{id}/interact`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuntimeInteractRequest {
    Approval {
        #[serde(default)]
        title: Option<String>,
        summary: String,
        #[serde(default)]
        details: Option<String>,
        #[serde(default)]
        options: Vec<ApprovalOption>,
    },
    AskUser {
        #[serde(default)]
        title: Option<String>,
        prompt: String,
        #[serde(default)]
        options: Vec<QuestionOption>,
        #[serde(default)]
        multi_select: bool,
        #[serde(default)]
        allow_free_text: bool,
        #[serde(default)]
        placeholder: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RuntimeInteractResponse {
    Approval { decision: ApprovalDecision },
    AskUser { answer: QuestionAnswer },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    /// Incremental assistant response text chunk.
    TextDelta { text: String },
    /// Incremental thought/reasoning chunk (optional display).
    ThoughtDelta { text: String },
    /// Tool execution started or updated.
    ToolCall {
        tool_call_id: String,
        title: String,
        #[serde(default)]
        kind: Option<String>,
        status: String,
        #[serde(default)]
        detail: Option<String>,
        #[serde(default)]
        summary: Option<String>,
    },
    /// Agent is blocked awaiting human or host bot approval.
    ApprovalRequested {
        approval_id: ApprovalId,
        title: String,
        summary: String,
        options: Vec<ApprovalOption>,
    },
    /// Current turn finished cleanly.
    TurnCompleted {
        stop_reason: String,
        final_text: String,
    },
    /// Runtime or turn error.
    Error { message: String },
    /// Underlying agent process exited.
    Exited { code: Option<i32> },
}

#[async_trait]
pub trait AgentSessionHandle: Send + Sync {
    /// Submit a prompt turn to the underlying agent.
    async fn prompt(&self, text: &str) -> SpindleResult<()>;

    /// Resolve a pending permission/approval request.
    async fn resolve_approval(
        &self,
        approval_id: &ApprovalId,
        decision: ApprovalDecision,
    ) -> SpindleResult<()>;

    /// Request cancellation of the currently active turn.
    async fn cancel_turn(&self) -> SpindleResult<()>;

    /// Terminate (or detach, for attached terminals) the underlying agent session cleanly.
    async fn close(&self) -> SpindleResult<()>;

    /// Optional hook callback ingestion when `enable_hooks` is enabled.
    async fn ingest_hook_event(&self, _event: RuntimeHookEvent) -> SpindleResult<()> {
        Ok(())
    }

    /// Optional persistent handle reference (`herdr` addr / `rex` session:block) for restart recovery.
    fn runtime_ref(&self) -> Option<String> {
        None
    }

    /// Optional runtime metadata (e.g. remote ACP session_id, hc address, rex block_id).
    fn metadata(&self) -> Value {
        Value::Null
    }
}

#[async_trait]
pub trait AgentRuntime: Send + Sync {
    fn kind(&self) -> &'static str;

    async fn spawn(
        &self,
        spec: SpawnAgentSpec,
        event_tx: mpsc::UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>>;
}
