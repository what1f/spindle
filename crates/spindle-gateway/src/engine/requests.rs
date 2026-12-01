use serde::{Deserialize, Serialize};
use serde_json::Value;
use spindle_core::{Actor, ApprovalId, EntryId, EventKind, Mention, SessionId, ThreadTarget};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub default_agent_command: String,
    pub default_agent_args: Vec<String>,
    pub default_model: Option<String>,
    /// Optional local HTTP base URL (e.g. `http://127.0.0.1:7841`) used to build
    /// per-session hook callback URLs when `enable_hooks` is requested.
    pub hook_base_url: Option<String>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            default_agent_command: "jimu".into(),
            default_agent_args: vec!["acp".into()],
            default_model: None,
            hook_base_url: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnRequest {
    pub title: String,
    pub target: ThreadTarget,
    pub cwd: String,
    /// Optional runtime selector (`acp`, `herdr`, `rex`). Defaults to gateway default runtime.
    #[serde(default)]
    pub runtime: Option<String>,
    /// Optional existing terminal/block reference to attach instead of spawning a new process.
    #[serde(default)]
    pub attach_ref: Option<String>,
    /// Opt-in temporary session-scoped hook enhancement (defaults to false).
    #[serde(default)]
    pub enable_hooks: bool,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub prompt: Option<String>,
    #[serde(default)]
    pub watch_events: Vec<EventKind>,
    #[serde(default)]
    pub initiated_by: Option<Actor>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostRequest {
    pub session_id: SessionId,
    pub text: String,
    #[serde(default)]
    pub sender: Option<Actor>,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    /// If true, explicitly @-mentions the attached Worker Bot so it naturally triggers a turn.
    #[serde(default)]
    pub mention_worker: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApproveRequest {
    pub approval_id: ApprovalId,
    pub option_id: String,
    #[serde(default)]
    pub cancelled: bool,
    #[serde(default)]
    pub resolved_by: Option<Actor>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContextQuery {
    pub session_id: SessionId,
    #[serde(default)]
    pub after_entry_id: Option<EntryId>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloseRequest {
    pub session_id: SessionId,
    #[serde(default)]
    pub summary: Option<String>,
}
