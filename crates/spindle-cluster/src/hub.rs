use crate::protocol::{HubToNode, NodeToHub, SpawnResponsePayload, StageFileResponsePayload};
use async_trait::async_trait;
use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::IntoResponse,
    routing::get,
};
use base64::Engine as _;
use chrono::Utc;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use spindle_core::{
    AgentEvent, AgentRuntime, AgentSessionHandle, ApprovalDecision, ApprovalId, Attachment,
    NodeInfo, NodeRegistry, NodeStatus, RuntimeHookEvent, RuntimeInteractRequest,
    RuntimeInteractResponse, SessionId, SpawnAgentSpec, SpindleError, SpindleResult,
};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::{Mutex, Notify, RwLock, mpsc, oneshot};
use uuid::Uuid;

const MAX_STAGED_FILE_BYTES: u64 = 32 * 1024 * 1024;
const RPC_TIMEOUT: Duration = Duration::from_secs(60);
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);

#[async_trait]
pub trait HubHookSink: Send + Sync {
    async fn ingest_hook_event(
        &self,
        session_id: &SessionId,
        event: RuntimeHookEvent,
    ) -> SpindleResult<()>;

    async fn handle_hook_interact(
        &self,
        session_id: &SessionId,
        req: RuntimeInteractRequest,
    ) -> SpindleResult<RuntimeInteractResponse>;
}

struct ConnectedNode {
    conn_id: Uuid,
    info: NodeInfo,
    tx: mpsc::UnboundedSender<HubToNode>,
}

struct RemoteSessionRoute {
    node_id: String,
    event_tx: mpsc::UnboundedSender<AgentEvent>,
}

struct RpcReply {
    ok: bool,
    payload: Value,
    error: Option<String>,
}

struct PendingRpc {
    node_id: String,
    tx: oneshot::Sender<RpcReply>,
}

pub struct NodeHub {
    nodes: RwLock<HashMap<String, ConnectedNode>>,
    sessions: RwLock<HashMap<SessionId, RemoteSessionRoute>>,
    pending_rpcs: Mutex<HashMap<String, PendingRpc>>,
    hook_sink: OnceLock<Arc<dyn HubHookSink>>,
    node_notify: Notify,
}

impl Default for NodeHub {
    fn default() -> Self {
        Self::new()
    }
}

impl NodeHub {
    pub fn new() -> Self {
        Self {
            nodes: RwLock::new(HashMap::new()),
            sessions: RwLock::new(HashMap::new()),
            pending_rpcs: Mutex::new(HashMap::new()),
            hook_sink: OnceLock::new(),
            node_notify: Notify::new(),
        }
    }

    pub fn set_hook_sink(&self, sink: Arc<dyn HubHookSink>) {
        let _ = self.hook_sink.set(sink);
    }

    pub async fn wait_for_node(&self, node_id: &str) {
        loop {
            let notified = self.node_notify.notified();
            if self.nodes.read().await.contains_key(node_id) {
                return;
            }
            notified.await;
        }
    }

    async fn call_node(
        &self,
        node_id: &str,
        build: impl FnOnce(String) -> HubToNode,
    ) -> SpindleResult<Value> {
        let tx = {
            let nodes = self.nodes.read().await;
            nodes
                .get(node_id)
                .map(|n| n.tx.clone())
                .ok_or_else(|| SpindleError::Runtime(format!("node '{node_id}' is offline")))?
        };
        let req_id = Uuid::new_v4().to_string();
        let (reply_tx, reply_rx) = oneshot::channel();
        self.pending_rpcs.lock().await.insert(
            req_id.clone(),
            PendingRpc {
                node_id: node_id.to_owned(),
                tx: reply_tx,
            },
        );
        if tx.send(build(req_id.clone())).is_err() {
            self.pending_rpcs.lock().await.remove(&req_id);
            return Err(SpindleError::Runtime(format!(
                "node '{node_id}' is offline"
            )));
        }
        let reply = match tokio::time::timeout(RPC_TIMEOUT, reply_rx).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(_)) => {
                return Err(SpindleError::Runtime(format!(
                    "node '{node_id}' disconnected during request"
                )));
            }
            Err(_) => {
                self.pending_rpcs.lock().await.remove(&req_id);
                return Err(SpindleError::Runtime(format!(
                    "request to node '{node_id}' timed out"
                )));
            }
        };
        if reply.ok {
            Ok(reply.payload)
        } else {
            Err(SpindleError::Runtime(reply.error.unwrap_or_else(|| {
                format!("node '{node_id}' request failed")
            })))
        }
    }

    async fn fail_pending_for_node(&self, node_id: &str) {
        let mut pending = self.pending_rpcs.lock().await;
        let keys: Vec<String> = pending
            .iter()
            .filter(|(_, entry)| entry.node_id == node_id)
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            if let Some(entry) = pending.remove(&key) {
                let _ = entry.tx.send(RpcReply {
                    ok: false,
                    payload: Value::Null,
                    error: Some(format!("node '{node_id}' disconnected")),
                });
            }
        }
    }

    async fn reconcile_reconnected_sessions(&self, node_id: &str, active: &[SessionId]) {
        let active_set: HashSet<&SessionId> = active.iter().collect();
        let dead: Vec<(SessionId, mpsc::UnboundedSender<AgentEvent>)> = {
            let mut sessions = self.sessions.write().await;
            let dead_ids: Vec<SessionId> = sessions
                .iter()
                .filter(|(sid, route)| route.node_id == node_id && !active_set.contains(sid))
                .map(|(sid, _)| sid.clone())
                .collect();
            dead_ids
                .into_iter()
                .filter_map(|sid| sessions.remove(&sid).map(|route| (sid, route.event_tx)))
                .collect()
        };
        for (sid, tx) in dead {
            tracing::info!(node = %node_id, session = %sid, "closing remote session absent after node reconnect");
            let _ = tx.send(AgentEvent::Exited { code: None });
        }
    }

    async fn handle_socket(self: Arc<Self>, socket: WebSocket) {
        let (mut ws_tx, mut ws_rx) = socket.split();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<HubToNode>();

        // First frame must be Register.
        let first_msg = match tokio::time::timeout(Duration::from_secs(15), ws_rx.next()).await {
            Ok(Some(Ok(Message::Text(text)))) => text,
            _ => return,
        };
        let register: NodeToHub = match serde_json::from_str(&first_msg) {
            Ok(msg) => msg,
            Err(err) => {
                tracing::warn!(error = %err, "invalid node registration payload");
                return;
            }
        };
        let (node_id, info, active_sessions) = match register {
            NodeToHub::Register {
                node_id,
                os,
                arch,
                default_agent,
                default_runtime,
                runtimes,
                agents,
                active_sessions,
            } => {
                let id = node_id.trim().to_owned();
                if id.is_empty() {
                    return;
                }
                let info = NodeInfo {
                    id: id.clone(),
                    os,
                    arch,
                    is_local: false,
                    status: NodeStatus::Online,
                    default_agent,
                    default_runtime,
                    runtimes,
                    agents,
                    connected_at: Utc::now(),
                };
                (id, info, active_sessions)
            }
            _ => return,
        };

        let conn_id = Uuid::new_v4();
        {
            let mut nodes = self.nodes.write().await;
            nodes.insert(
                node_id.clone(),
                ConnectedNode {
                    conn_id,
                    info,
                    tx: out_tx.clone(),
                },
            );
        }
        tracing::info!(node = %node_id, active_sessions = active_sessions.len(), "remote node connected");

        let _ = out_tx.send(HubToNode::Registered {
            server_version: env!("CARGO_PKG_VERSION").to_owned(),
        });
        self.reconcile_reconnected_sessions(&node_id, &active_sessions)
            .await;
        self.node_notify.notify_waiters();

        let writer_node = node_id.clone();
        let writer = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(HEARTBEAT_INTERVAL);
            ticker.tick().await;
            loop {
                tokio::select! {
                    msg = out_rx.recv() => {
                        let Some(msg) = msg else { break; };
                        let Ok(json) = serde_json::to_string(&msg) else { continue; };
                        if ws_tx.send(Message::Text(json.into())).await.is_err() {
                            break;
                        }
                    }
                    _ = ticker.tick() => {
                        let ping = HubToNode::Ping { ts: Utc::now().timestamp() };
                        let Ok(json) = serde_json::to_string(&ping) else { continue; };
                        if ws_tx.send(Message::Text(json.into())).await.is_err() {
                            tracing::debug!(node = %writer_node, "node heartbeat failed");
                            break;
                        }
                    }
                }
            }
        });

        while let Some(frame) = ws_rx.next().await {
            let text = match frame {
                Ok(Message::Text(t)) => t,
                Ok(Message::Close(_)) => break,
                Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Binary(_)) => continue,
                Err(_) => break,
            };
            let msg: NodeToHub = match serde_json::from_str(&text) {
                Ok(m) => m,
                Err(err) => {
                    tracing::warn!(node = %node_id, error = %err, "failed to parse node frame");
                    continue;
                }
            };
            match msg {
                NodeToHub::Pong { .. } | NodeToHub::Register { .. } => {}
                NodeToHub::Response {
                    req_id,
                    ok,
                    payload,
                    error,
                } => {
                    if let Some(pending) = self.pending_rpcs.lock().await.remove(&req_id) {
                        let _ = pending.tx.send(RpcReply { ok, payload, error });
                    }
                }
                NodeToHub::AgentEvent { session_id, event } => {
                    let tx = self
                        .sessions
                        .read()
                        .await
                        .get(&session_id)
                        .map(|r| r.event_tx.clone());
                    let exited = matches!(event, AgentEvent::Exited { .. });
                    if let Some(tx) = tx {
                        let _ = tx.send(event);
                    }
                    if exited {
                        self.sessions.write().await.remove(&session_id);
                    }
                }
                NodeToHub::HookEvent { session_id, event } => {
                    if let Some(sink) = self.hook_sink.get().cloned() {
                        tokio::spawn(async move {
                            if let Err(err) = sink.ingest_hook_event(&session_id, event).await {
                                tracing::warn!(session = %session_id, error = %err, "remote hook event failed");
                            }
                        });
                    }
                }
                NodeToHub::HookInteract {
                    req_id,
                    session_id,
                    request,
                } => {
                    let reply_tx = out_tx.clone();
                    let sink = self.hook_sink.get().cloned();
                    tokio::spawn(async move {
                        let reply = match sink {
                            Some(sink) => {
                                match sink.handle_hook_interact(&session_id, request).await {
                                    Ok(response) => HubToNode::HookInteractReply {
                                        req_id,
                                        ok: true,
                                        response: Some(response),
                                        error: None,
                                    },
                                    Err(err) => HubToNode::HookInteractReply {
                                        req_id,
                                        ok: false,
                                        response: None,
                                        error: Some(err.to_string()),
                                    },
                                }
                            }
                            None => HubToNode::HookInteractReply {
                                req_id,
                                ok: false,
                                response: None,
                                error: Some("hook sink unavailable".into()),
                            },
                        };
                        let _ = reply_tx.send(reply);
                    });
                }
            }
        }

        writer.abort();
        let removed_current = {
            let mut nodes = self.nodes.write().await;
            if nodes.get(&node_id).is_some_and(|n| n.conn_id == conn_id) {
                nodes.remove(&node_id);
                true
            } else {
                false
            }
        };
        if removed_current {
            self.fail_pending_for_node(&node_id).await;
            tracing::info!(node = %node_id, "remote node disconnected");
        }
    }
}

#[async_trait]
impl NodeRegistry for NodeHub {
    async fn list_nodes(&self) -> Vec<NodeInfo> {
        let mut out: Vec<NodeInfo> = self
            .nodes
            .read()
            .await
            .values()
            .map(|n| n.info.clone())
            .collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    async fn get_node(&self, node_id: &str) -> Option<NodeInfo> {
        self.nodes.read().await.get(node_id).map(|n| n.info.clone())
    }

    async fn runtime_for(
        &self,
        node_id: &str,
        runtime_kind: &str,
    ) -> SpindleResult<Arc<dyn AgentRuntime>> {
        let _ =
            self.nodes.read().await.get(node_id).ok_or_else(|| {
                SpindleError::NotFound(format!("node '{node_id}' is not connected"))
            })?;
        // NodeRegistry is held as Arc<NodeHub> via helper wrapper or self-owned Arc;
        // see NodeHubRegistry below. Here we return an error if invoked on non-Arc NodeHub.
        let _ = runtime_kind;
        Err(SpindleError::Internal(
            "use Arc<NodeHub> via NodeHub::registry()".into(),
        ))
    }

    async fn stage_attachment(
        &self,
        node_id: &str,
        session_id: &SessionId,
        attachment: &Attachment,
    ) -> SpindleResult<Attachment> {
        let meta = tokio::fs::metadata(&attachment.local_path)
            .await
            .map_err(|e| SpindleError::Runtime(format!("failed to read attachment: {e}")))?;
        if meta.len() > MAX_STAGED_FILE_BYTES {
            return Err(SpindleError::InvalidInput(format!(
                "attachment '{}' exceeds remote transfer limit ({} bytes)",
                attachment.filename, MAX_STAGED_FILE_BYTES
            )));
        }
        let bytes = tokio::fs::read(&attachment.local_path)
            .await
            .map_err(|e| SpindleError::Runtime(format!("failed to read attachment: {e}")))?;
        let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
        let session_id = session_id.clone();
        let filename = attachment.filename.clone();
        let mime_type = attachment.mime_type.clone();
        let payload = self
            .call_node(node_id, move |req_id| HubToNode::StageFile {
                req_id,
                session_id,
                filename,
                mime_type,
                content_base64: encoded,
            })
            .await?;
        let staged: StageFileResponsePayload = serde_json::from_value(payload)
            .map_err(|e| SpindleError::Protocol(format!("invalid stage_file reply: {e}")))?;
        Ok(Attachment {
            filename: attachment.filename.clone(),
            mime_type: attachment.mime_type.clone(),
            local_path: staged.local_path,
            size_bytes: Some(staged.size_bytes),
            im_file_key: attachment.im_file_key.clone(),
        })
    }
}

/// Thin `Arc<NodeHub>` wrapper that implements `NodeRegistry` cleanly without self-referential fields.
#[derive(Clone)]
pub struct NodeHubRegistry(pub Arc<NodeHub>);

impl NodeHub {
    pub fn registry(self: &Arc<Self>) -> Arc<dyn NodeRegistry> {
        Arc::new(NodeHubRegistry(self.clone()))
    }
}

#[async_trait]
impl NodeRegistry for NodeHubRegistry {
    async fn list_nodes(&self) -> Vec<NodeInfo> {
        self.0.list_nodes().await
    }

    async fn get_node(&self, node_id: &str) -> Option<NodeInfo> {
        self.0.get_node(node_id).await
    }

    async fn runtime_for(
        &self,
        node_id: &str,
        runtime_kind: &str,
    ) -> SpindleResult<Arc<dyn AgentRuntime>> {
        if self.0.get_node(node_id).await.is_none() {
            return Err(SpindleError::NotFound(format!(
                "node '{node_id}' is not connected"
            )));
        }
        Ok(Arc::new(RemoteRuntimeProxy {
            hub: self.0.clone(),
            node_id: node_id.to_owned(),
            runtime_kind: runtime_kind.to_owned(),
        }))
    }

    async fn stage_attachment(
        &self,
        node_id: &str,
        session_id: &SessionId,
        attachment: &Attachment,
    ) -> SpindleResult<Attachment> {
        self.0
            .stage_attachment(node_id, session_id, attachment)
            .await
    }
}

fn static_runtime_kind(kind: &str) -> &'static str {
    match kind {
        "acp" => "acp",
        "herdr" => "herdr",
        "rex" => "rex",
        _ => "remote",
    }
}

struct RemoteRuntimeProxy {
    hub: Arc<NodeHub>,
    node_id: String,
    runtime_kind: String,
}

#[async_trait]
impl AgentRuntime for RemoteRuntimeProxy {
    fn kind(&self) -> &'static str {
        static_runtime_kind(&self.runtime_kind)
    }

    async fn spawn(
        &self,
        spec: SpawnAgentSpec,
        event_tx: mpsc::UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>> {
        let session_id = spec.session_id.clone();
        self.hub.sessions.write().await.insert(
            session_id.clone(),
            RemoteSessionRoute {
                node_id: self.node_id.clone(),
                event_tx,
            },
        );
        let runtime_kind = self.runtime_kind.clone();
        let payload = match self
            .hub
            .call_node(&self.node_id, move |req_id| HubToNode::Spawn {
                req_id,
                runtime_kind,
                spec,
            })
            .await
        {
            Ok(payload) => payload,
            Err(err) => {
                self.hub.sessions.write().await.remove(&session_id);
                return Err(err);
            }
        };
        let spawned: SpawnResponsePayload = serde_json::from_value(payload)
            .map_err(|e| SpindleError::Protocol(format!("invalid spawn reply: {e}")))?;
        Ok(Box::new(RemoteSessionHandle {
            hub: self.hub.clone(),
            node_id: self.node_id.clone(),
            session_id,
            runtime_ref: spawned.runtime_ref,
            metadata: spawned.metadata,
        }))
    }
}

struct RemoteSessionHandle {
    hub: Arc<NodeHub>,
    node_id: String,
    session_id: SessionId,
    runtime_ref: Option<String>,
    metadata: Value,
}

#[async_trait]
impl AgentSessionHandle for RemoteSessionHandle {
    async fn prompt(&self, text: &str) -> SpindleResult<()> {
        let session_id = self.session_id.clone();
        let text = text.to_owned();
        self.hub
            .call_node(&self.node_id, move |req_id| HubToNode::Prompt {
                req_id,
                session_id,
                text,
            })
            .await?;
        Ok(())
    }

    async fn resolve_approval(
        &self,
        approval_id: &ApprovalId,
        decision: ApprovalDecision,
    ) -> SpindleResult<()> {
        let session_id = self.session_id.clone();
        let approval_id = approval_id.clone();
        self.hub
            .call_node(&self.node_id, move |req_id| HubToNode::ResolveApproval {
                req_id,
                session_id,
                approval_id,
                decision,
            })
            .await?;
        Ok(())
    }

    async fn cancel_turn(&self) -> SpindleResult<()> {
        let session_id = self.session_id.clone();
        self.hub
            .call_node(&self.node_id, move |req_id| HubToNode::CancelTurn {
                req_id,
                session_id,
            })
            .await?;
        Ok(())
    }

    async fn close(&self) -> SpindleResult<()> {
        let session_id = self.session_id.clone();
        let res = self
            .hub
            .call_node(&self.node_id, move |req_id| HubToNode::Close {
                req_id,
                session_id,
            })
            .await;
        self.hub.sessions.write().await.remove(&self.session_id);
        res.map(|_| ())
    }

    fn runtime_ref(&self) -> Option<String> {
        self.runtime_ref.clone()
    }

    fn metadata(&self) -> Value {
        self.metadata.clone()
    }
}

pub fn ws_router(hub: Arc<NodeHub>) -> Router {
    Router::new()
        .route("/ws/node", get(ws_upgrade))
        .with_state(hub)
}

async fn ws_upgrade(ws: WebSocketUpgrade, State(hub): State<Arc<NodeHub>>) -> impl IntoResponse {
    ws.on_upgrade(move |socket| hub.handle_socket(socket))
}
