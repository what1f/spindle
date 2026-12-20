use crate::error::SpindleResult;
use crate::ids::SessionId;
use crate::model::{AgentPreset, Attachment};
use crate::runtime::AgentRuntime;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

pub const LOCAL_NODE_ID: &str = "local";

pub fn default_local_node_id() -> String {
    LOCAL_NODE_ID.to_owned()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Online,
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: String,
    pub os: String,
    pub arch: String,
    #[serde(default)]
    pub is_local: bool,
    pub status: NodeStatus,
    #[serde(default)]
    pub default_agent: Option<String>,
    pub default_runtime: String,
    #[serde(default)]
    pub runtimes: Vec<String>,
    #[serde(default)]
    pub agents: BTreeMap<String, AgentPreset>,
    pub connected_at: DateTime<Utc>,
}

/// Port implemented by remote node hub transports (`spindle-cluster`) and injected into
/// `spindle-gateway` without leaking transport dependencies across crate boundaries.
#[async_trait]
pub trait NodeRegistry: Send + Sync {
    async fn list_nodes(&self) -> Vec<NodeInfo>;

    async fn get_node(&self, node_id: &str) -> Option<NodeInfo>;

    async fn runtime_for(
        &self,
        node_id: &str,
        runtime_kind: &str,
    ) -> SpindleResult<Arc<dyn AgentRuntime>>;

    /// Transfer a hub-local inbound attachment to a remote node and return the staged attachment
    /// pointing to the file path on that node.
    async fn stage_attachment(
        &self,
        node_id: &str,
        session_id: &SessionId,
        attachment: &Attachment,
    ) -> SpindleResult<Attachment>;
}
