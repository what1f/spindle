//! ACP v1 stdio runtime adapter (`jimu acp` and any ACP v1 compatible agent).

use async_trait::async_trait;
use spindle_core::{
    AgentEvent, AgentRuntime, AgentSessionHandle, SpawnAgentSpec, SpindleError, SpindleResult,
};
use tokio::sync::mpsc;

#[derive(Debug, Default, Clone)]
pub struct AcpRuntime;

impl AcpRuntime {
    pub fn new() -> Self {
        Self
    }
}

#[async_trait]
impl AgentRuntime for AcpRuntime {
    fn kind(&self) -> &'static str {
        "acp"
    }

    async fn spawn(
        &self,
        _spec: SpawnAgentSpec,
        _event_tx: mpsc::UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>> {
        Err(SpindleError::Runtime("AcpRuntime not implemented yet".into()))
    }
}
