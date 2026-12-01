//! Herdr Core (`hc`) terminal multiplexer runtime adapter.
//!
//! Base capabilities work with zero hook injection (via `hc events --json` OSC 7501 status stream,
//! `hc send`, `hc keys`, `hc read` delta extraction, and `attach_ref` support).
//! Optional temporary session-scoped hooks (`enable_hooks: true`) enrich output via transcript/hook callbacks.

use async_trait::async_trait;
use spindle_core::{
    AgentEvent, AgentRuntime, AgentSessionHandle, SpawnAgentSpec, SpindleError, SpindleResult,
};
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct HerdrRuntime {
    pub hc_bin: String,
    pub session: Option<String>,
}

impl Default for HerdrRuntime {
    fn default() -> Self {
        Self {
            hc_bin: "hc".into(),
            session: None,
        }
    }
}

impl HerdrRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_bin(mut self, bin: impl Into<String>) -> Self {
        self.hc_bin = bin.into();
        self
    }

    pub fn with_session(mut self, session: impl Into<String>) -> Self {
        self.session = Some(session.into());
        self
    }
}

#[async_trait]
impl AgentRuntime for HerdrRuntime {
    fn kind(&self) -> &'static str {
        "herdr"
    }

    async fn spawn(
        &self,
        _spec: SpawnAgentSpec,
        _event_tx: mpsc::UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>> {
        Err(SpindleError::Runtime(
            "HerdrRuntime not implemented yet".into(),
        ))
    }
}
