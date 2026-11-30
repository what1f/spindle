use serde::{Deserialize, Serialize};
use serde_json::Value;
use spindle_core::{
    Actor, AgentRuntime, ApprovalId, ContextEntry, EntryId, EventKind, EventQuery, ImTransport,
    Mention, SessionId, SessionRecord, SpindleError, SpindleEvent, SpindleResult, SpindleStore,
    ThreadTarget,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::sync::broadcast;

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub default_agent_command: String,
    pub default_agent_args: Vec<String>,
    pub default_model: Option<String>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            default_agent_command: "jimu".into(),
            default_agent_args: vec!["acp".into()],
            default_model: Some("gpt-6-luna".into()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnRequest {
    pub title: String,
    pub target: ThreadTarget,
    pub cwd: String,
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

pub struct SpindleGateway {
    store: Arc<dyn SpindleStore>,
    runtime: Arc<dyn AgentRuntime>,
    im: Arc<dyn ImTransport>,
    config: GatewayConfig,
    events_tx: broadcast::Sender<SpindleEvent>,
}

impl SpindleGateway {
    pub fn new(
        store: Arc<dyn SpindleStore>,
        runtime: Arc<dyn AgentRuntime>,
        im: Arc<dyn ImTransport>,
        config: GatewayConfig,
    ) -> Arc<Self> {
        let (events_tx, _) = broadcast::channel(1024);
        Arc::new(Self {
            store,
            runtime,
            im,
            config,
            events_tx,
        })
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<SpindleEvent> {
        self.events_tx.subscribe()
    }

    pub fn store(&self) -> &Arc<dyn SpindleStore> {
        &self.store
    }

    pub fn runtime(&self) -> &Arc<dyn AgentRuntime> {
        &self.runtime
    }

    pub fn im(&self) -> &Arc<dyn ImTransport> {
        &self.im
    }

    pub fn config(&self) -> &GatewayConfig {
        &self.config
    }

    pub async fn start(self: &Arc<Self>) -> SpindleResult<()> {
        Err(SpindleError::Internal("SpindleGateway::start not implemented yet".into()))
    }

    pub async fn spawn_session(
        self: &Arc<Self>,
        _req: SpawnRequest,
    ) -> SpindleResult<SessionRecord> {
        Err(SpindleError::Internal("SpindleGateway::spawn_session not implemented yet".into()))
    }

    pub async fn post_message(
        self: &Arc<Self>,
        _req: PostRequest,
    ) -> SpindleResult<ContextEntry> {
        Err(SpindleError::Internal("SpindleGateway::post_message not implemented yet".into()))
    }

    pub async fn approve(self: &Arc<Self>, _req: ApproveRequest) -> SpindleResult<()> {
        Err(SpindleError::Internal("SpindleGateway::approve not implemented yet".into()))
    }

    pub async fn get_context(&self, _query: ContextQuery) -> SpindleResult<Vec<ContextEntry>> {
        Err(SpindleError::Internal("SpindleGateway::get_context not implemented yet".into()))
    }

    pub async fn query_events(&self, _query: EventQuery) -> SpindleResult<Vec<SpindleEvent>> {
        Err(SpindleError::Internal("SpindleGateway::query_events not implemented yet".into()))
    }

    pub async fn list_sessions(&self, _include_closed: bool) -> SpindleResult<Vec<SessionRecord>> {
        Err(SpindleError::Internal("SpindleGateway::list_sessions not implemented yet".into()))
    }

    pub async fn get_session(&self, _id: &SessionId) -> SpindleResult<Option<SessionRecord>> {
        Err(SpindleError::Internal("SpindleGateway::get_session not implemented yet".into()))
    }

    pub async fn close_session(self: &Arc<Self>, _req: CloseRequest) -> SpindleResult<()> {
        Err(SpindleError::Internal("SpindleGateway::close_session not implemented yet".into()))
    }
}
