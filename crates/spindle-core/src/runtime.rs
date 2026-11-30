use crate::error::SpindleResult;
use crate::ids::{ApprovalId, SessionId};
use crate::model::{ApprovalDecision, ApprovalOption};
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
    /// Optional ACP model override (e.g. `gpt-6-luna`).
    #[serde(default)]
    pub model: Option<String>,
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
        status: String,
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

    /// Terminate the underlying agent session/process cleanly.
    async fn close(&self) -> SpindleResult<()>;

    /// Optional runtime metadata (e.g. remote ACP session_id).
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
