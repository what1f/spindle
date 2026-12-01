//! Rex terminal multiplexer runtime adapter.
//!
//! Base capabilities work with zero hook injection (via `rex events --json` OSC 7501
//! `program_status_changed` stream, `rex send` / `rex send-key`, `rex capture` delta extraction,
//! and `attach_ref` support).
//! Optional temporary session-scoped hooks (`enable_hooks: true`) enrich output via transcript/hook callbacks.

use async_trait::async_trait;
use spindle_core::{
    AgentEvent, AgentRuntime, AgentSessionHandle, SpawnAgentSpec, SpindleError, SpindleResult,
};
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct RexRuntime {
    pub rex_bin: String,
    pub default_session: String,
}

impl Default for RexRuntime {
    fn default() -> Self {
        Self {
            rex_bin: "rex".into(),
            default_session: "spindle".into(),
        }
    }
}

impl RexRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_bin(mut self, bin: impl Into<String>) -> Self {
        self.rex_bin = bin.into();
        self
    }

    pub fn with_default_session(mut self, session: impl Into<String>) -> Self {
        self.default_session = session.into();
        self
    }
}

#[async_trait]
impl AgentRuntime for RexRuntime {
    fn kind(&self) -> &'static str {
        "rex"
    }

    async fn spawn(
        &self,
        _spec: SpawnAgentSpec,
        _event_tx: mpsc::UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>> {
        Err(SpindleError::Runtime(
            "RexRuntime not implemented yet".into(),
        ))
    }
}
