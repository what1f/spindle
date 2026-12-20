use serde::{Deserialize, Serialize};
use serde_json::Value;
use spindle_core::{
    AgentEvent, AgentPreset, ApprovalDecision, ApprovalId, RuntimeHookEvent,
    RuntimeInteractRequest, RuntimeInteractResponse, SessionId, SpawnAgentSpec,
};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HubToNode {
    Registered {
        server_version: String,
    },
    Ping {
        ts: i64,
    },
    Spawn {
        req_id: String,
        runtime_kind: String,
        spec: SpawnAgentSpec,
    },
    Prompt {
        req_id: String,
        session_id: SessionId,
        text: String,
    },
    ResolveApproval {
        req_id: String,
        session_id: SessionId,
        approval_id: ApprovalId,
        decision: ApprovalDecision,
    },
    CancelTurn {
        req_id: String,
        session_id: SessionId,
    },
    Close {
        req_id: String,
        session_id: SessionId,
    },
    StageFile {
        req_id: String,
        session_id: SessionId,
        filename: String,
        #[serde(default)]
        mime_type: Option<String>,
        content_base64: String,
    },
    HookInteractReply {
        req_id: String,
        ok: bool,
        #[serde(default)]
        response: Option<RuntimeInteractResponse>,
        #[serde(default)]
        error: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NodeToHub {
    Register {
        node_id: String,
        os: String,
        arch: String,
        #[serde(default)]
        default_agent: Option<String>,
        default_runtime: String,
        #[serde(default)]
        runtimes: Vec<String>,
        #[serde(default)]
        agents: BTreeMap<String, AgentPreset>,
        #[serde(default)]
        active_sessions: Vec<SessionId>,
    },
    Pong {
        ts: i64,
    },
    Response {
        req_id: String,
        ok: bool,
        #[serde(default)]
        payload: Value,
        #[serde(default)]
        error: Option<String>,
    },
    AgentEvent {
        session_id: SessionId,
        event: AgentEvent,
    },
    HookEvent {
        session_id: SessionId,
        event: RuntimeHookEvent,
    },
    HookInteract {
        req_id: String,
        session_id: SessionId,
        request: RuntimeInteractRequest,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnResponsePayload {
    #[serde(default)]
    pub runtime_ref: Option<String>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StageFileResponsePayload {
    pub local_path: String,
    pub size_bytes: u64,
}
