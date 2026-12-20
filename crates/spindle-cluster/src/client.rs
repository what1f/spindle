use crate::protocol::{HubToNode, NodeToHub, SpawnResponsePayload, StageFileResponsePayload};
use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::post,
};
use base64::Engine as _;
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use spindle_core::{
    AgentEvent, AgentPreset, AgentRuntime, AgentSessionHandle, RuntimeHookEvent,
    RuntimeInteractRequest, RuntimeInteractResponse, SessionId, SpindleError, SpindleResult,
};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, RwLock, mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::{
    Message,
    client::IntoClientRequest,
    http::{HeaderValue, header},
};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct NodeClientConfig {
    pub node_id: String,
    pub server_url: String,
    pub token: Option<String>,
    pub default_agent: Option<String>,
    pub default_runtime: String,
    pub agents: BTreeMap<String, AgentPreset>,
    pub attachment_dir: PathBuf,
}

struct HookInteractOutcome {
    ok: bool,
    response: Option<RuntimeInteractResponse>,
    error: Option<String>,
}

struct SharedClientState {
    config: NodeClientConfig,
    runtimes: HashMap<String, Arc<dyn AgentRuntime>>,
    sessions: RwLock<HashMap<SessionId, Arc<dyn AgentSessionHandle>>>,
    outbound: RwLock<Option<mpsc::UnboundedSender<NodeToHub>>>,
    pending_interacts: Mutex<HashMap<String, oneshot::Sender<HookInteractOutcome>>>,
    hook_base_url: RwLock<Option<String>>,
}

impl SharedClientState {
    async fn send_to_hub(&self, msg: NodeToHub) -> bool {
        if let Some(tx) = self.outbound.read().await.as_ref() {
            tx.send(msg).is_ok()
        } else {
            false
        }
    }
}

pub struct NodeClient {
    state: Arc<SharedClientState>,
}

impl NodeClient {
    pub fn new(
        config: NodeClientConfig,
        runtimes: Vec<Arc<dyn AgentRuntime>>,
    ) -> SpindleResult<Self> {
        if config.node_id.trim().is_empty() {
            return Err(SpindleError::InvalidInput("node name is required".into()));
        }
        let mut map = HashMap::new();
        for rt in runtimes {
            map.insert(rt.kind().to_owned(), rt);
        }
        if map.is_empty() {
            return Err(SpindleError::InvalidInput(
                "at least one runtime must be registered on a node".into(),
            ));
        }
        Ok(Self {
            state: Arc::new(SharedClientState {
                config,
                runtimes: map,
                sessions: RwLock::new(HashMap::new()),
                outbound: RwLock::new(None),
                pending_interacts: Mutex::new(HashMap::new()),
                hook_base_url: RwLock::new(None),
            }),
        })
    }

    /// Run the node client until `shutdown` signals `true`, reconnecting automatically on drops.
    pub async fn run(&self, mut shutdown: watch::Receiver<bool>) -> SpindleResult<()> {
        let hook_listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| SpindleError::Runtime(format!("failed to bind local hook relay: {e}")))?;
        let hook_addr = hook_listener
            .local_addr()
            .map_err(|e| SpindleError::Runtime(e.to_string()))?;
        let hook_base = format!("http://{hook_addr}");
        *self.state.hook_base_url.write().await = Some(hook_base.clone());

        let hook_router = Router::new()
            .route("/hooks/{id}", post(local_hook_event))
            .route("/hooks/{id}/interact", post(local_hook_interact))
            .with_state(self.state.clone());

        let mut hook_shutdown = shutdown.clone();
        let hook_task = tokio::spawn(async move {
            let _ = axum::serve(hook_listener, hook_router)
                .with_graceful_shutdown(async move {
                    let _ = hook_shutdown.wait_for(|v| *v).await;
                })
                .await;
        });

        let ws_url = normalize_ws_url(&self.state.config.server_url)?;
        let mut backoff = Duration::from_secs(1);

        loop {
            if *shutdown.borrow() {
                break;
            }
            match self.connect_once(&ws_url, &mut shutdown).await {
                Ok(connected) => {
                    if connected {
                        backoff = Duration::from_secs(1);
                    }
                    if *shutdown.borrow() {
                        break;
                    }
                    tracing::warn!(
                        node = %self.state.config.node_id,
                        retry_secs = backoff.as_secs(),
                        "disconnected from spindle server, retrying"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        node = %self.state.config.node_id,
                        error = %err,
                        retry_secs = backoff.as_secs(),
                        "failed to connect to spindle server, retrying"
                    );
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = shutdown.wait_for(|v| *v) => break,
            }
            backoff = (backoff * 2).min(Duration::from_secs(15));
        }

        // Cleanly close any owned local sessions on explicit node shutdown.
        let handles: Vec<Arc<dyn AgentSessionHandle>> = self
            .state
            .sessions
            .write()
            .await
            .drain()
            .map(|(_, h)| h)
            .collect();
        for handle in handles {
            let _ = handle.close().await;
        }
        hook_task.abort();
        Ok(())
    }

    async fn connect_once(
        &self,
        ws_url: &str,
        shutdown: &mut watch::Receiver<bool>,
    ) -> SpindleResult<bool> {
        let mut request = ws_url
            .into_client_request()
            .map_err(|e| SpindleError::InvalidInput(format!("invalid server URL: {e}")))?;
        if let Some(token) = &self.state.config.token {
            let trimmed = token.trim();
            if !trimmed.is_empty() {
                let value = HeaderValue::from_str(&format!("Bearer {trimmed}"))
                    .map_err(|_| SpindleError::InvalidInput("invalid auth token".into()))?;
                request.headers_mut().insert(header::AUTHORIZATION, value);
            }
        }
        let (ws_stream, _) = tokio_tungstenite::connect_async(request)
            .await
            .map_err(|e| SpindleError::Runtime(format!("websocket connect failed: {e}")))?;
        let (mut ws_tx, mut ws_rx) = ws_stream.split();
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<NodeToHub>();
        *self.state.outbound.write().await = Some(out_tx.clone());

        let active_sessions: Vec<SessionId> =
            self.state.sessions.read().await.keys().cloned().collect();
        let mut runtimes: Vec<String> = self.state.runtimes.keys().cloned().collect();
        runtimes.sort();
        let register = NodeToHub::Register {
            node_id: self.state.config.node_id.clone(),
            os: std::env::consts::OS.to_owned(),
            arch: std::env::consts::ARCH.to_owned(),
            default_agent: self.state.config.default_agent.clone(),
            default_runtime: self.state.config.default_runtime.clone(),
            runtimes,
            agents: self.state.config.agents.clone(),
            active_sessions,
        };
        let _ = out_tx.send(register);

        let writer = tokio::spawn(async move {
            while let Some(msg) = out_rx.recv().await {
                let Ok(text) = serde_json::to_string(&msg) else {
                    continue;
                };
                if ws_tx.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
            let _ = ws_tx.close().await;
        });

        let mut registered = false;
        loop {
            let next_frame = tokio::select! {
                frame = ws_rx.next() => frame,
                _ = shutdown.wait_for(|v| *v) => break,
            };
            let Some(frame) = next_frame else {
                break;
            };
            let text = match frame {
                Ok(Message::Text(t)) => t,
                Ok(Message::Close(_)) => break,
                Ok(Message::Ping(_)) | Ok(Message::Pong(_)) | Ok(Message::Binary(_)) => continue,
                Err(_) => break,
                _ => continue,
            };
            let msg: HubToNode = match serde_json::from_str(&text) {
                Ok(m) => m,
                Err(err) => {
                    tracing::warn!(error = %err, "failed to parse hub frame");
                    continue;
                }
            };
            match msg {
                HubToNode::Registered { server_version } => {
                    registered = true;
                    tracing::info!(
                        node = %self.state.config.node_id,
                        server_version = %server_version,
                        "registered with spindle server"
                    );
                }
                HubToNode::Ping { ts } => {
                    let _ = out_tx.send(NodeToHub::Pong { ts });
                }
                HubToNode::HookInteractReply {
                    req_id,
                    ok,
                    response,
                    error,
                } => {
                    if let Some(tx) = self.state.pending_interacts.lock().await.remove(&req_id) {
                        let _ = tx.send(HookInteractOutcome {
                            ok,
                            response,
                            error,
                        });
                    }
                }
                other => {
                    let state = self.state.clone();
                    let reply_tx = out_tx.clone();
                    tokio::spawn(async move {
                        handle_hub_command(state, reply_tx, other).await;
                    });
                }
            }
        }

        *self.state.outbound.write().await = None;
        writer.abort();
        // Fail any in-flight blocking hook interactions immediately.
        let mut pending = self.state.pending_interacts.lock().await;
        for (_, tx) in pending.drain() {
            let _ = tx.send(HookInteractOutcome {
                ok: false,
                response: None,
                error: Some("disconnected from spindle server".into()),
            });
        }
        Ok(registered)
    }
}

async fn handle_hub_command(
    state: Arc<SharedClientState>,
    reply_tx: mpsc::UnboundedSender<NodeToHub>,
    cmd: HubToNode,
) {
    match cmd {
        HubToNode::Spawn {
            req_id,
            runtime_kind,
            mut spec,
        } => {
            let Some(runtime) = state.runtimes.get(&runtime_kind).cloned() else {
                send_err(
                    &reply_tx,
                    req_id,
                    format!("runtime '{runtime_kind}' not available on this node"),
                );
                return;
            };
            if spec.enable_hooks
                && let Some(base) = state.hook_base_url.read().await.clone()
            {
                spec.hook_endpoint = Some(format!("{base}/hooks/{}", spec.session_id));
            }
            let session_id = spec.session_id.clone();
            let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<AgentEvent>();
            match runtime.spawn(spec, ev_tx).await {
                Ok(handle) => {
                    let runtime_ref = handle.runtime_ref();
                    let metadata = handle.metadata();
                    let handle: Arc<dyn AgentSessionHandle> = Arc::from(handle);
                    state
                        .sessions
                        .write()
                        .await
                        .insert(session_id.clone(), handle);

                    let fwd_state = state.clone();
                    let fwd_sid = session_id.clone();
                    tokio::spawn(async move {
                        while let Some(event) = ev_rx.recv().await {
                            let exited = matches!(event, AgentEvent::Exited { .. });
                            let _ = fwd_state
                                .send_to_hub(NodeToHub::AgentEvent {
                                    session_id: fwd_sid.clone(),
                                    event,
                                })
                                .await;
                            if exited {
                                fwd_state.sessions.write().await.remove(&fwd_sid);
                                break;
                            }
                        }
                    });

                    let payload = serde_json::to_value(SpawnResponsePayload {
                        runtime_ref,
                        metadata,
                    })
                    .unwrap_or(Value::Null);
                    send_ok(&reply_tx, req_id, payload);
                }
                Err(err) => send_err(&reply_tx, req_id, err.to_string()),
            }
        }
        HubToNode::Prompt {
            req_id,
            session_id,
            text,
        } => {
            let handle = state.sessions.read().await.get(&session_id).cloned();
            match handle {
                Some(h) => match h.prompt(&text).await {
                    Ok(()) => send_ok(&reply_tx, req_id, Value::Null),
                    Err(e) => send_err(&reply_tx, req_id, e.to_string()),
                },
                None => send_err(
                    &reply_tx,
                    req_id,
                    format!("session '{session_id}' not active on node"),
                ),
            }
        }
        HubToNode::ResolveApproval {
            req_id,
            session_id,
            approval_id,
            decision,
        } => {
            let handle = state.sessions.read().await.get(&session_id).cloned();
            match handle {
                Some(h) => match h.resolve_approval(&approval_id, decision).await {
                    Ok(()) => send_ok(&reply_tx, req_id, Value::Null),
                    Err(e) => send_err(&reply_tx, req_id, e.to_string()),
                },
                None => send_err(
                    &reply_tx,
                    req_id,
                    format!("session '{session_id}' not active on node"),
                ),
            }
        }
        HubToNode::CancelTurn { req_id, session_id } => {
            let handle = state.sessions.read().await.get(&session_id).cloned();
            match handle {
                Some(h) => match h.cancel_turn().await {
                    Ok(()) => send_ok(&reply_tx, req_id, Value::Null),
                    Err(e) => send_err(&reply_tx, req_id, e.to_string()),
                },
                None => send_err(
                    &reply_tx,
                    req_id,
                    format!("session '{session_id}' not active on node"),
                ),
            }
        }
        HubToNode::Close { req_id, session_id } => {
            let handle = state.sessions.write().await.remove(&session_id);
            match handle {
                Some(h) => match h.close().await {
                    Ok(()) => send_ok(&reply_tx, req_id, Value::Null),
                    Err(e) => send_err(&reply_tx, req_id, e.to_string()),
                },
                None => send_ok(&reply_tx, req_id, Value::Null),
            }
        }
        HubToNode::StageFile {
            req_id,
            session_id,
            filename,
            mime_type: _,
            content_base64,
        } => {
            match stage_local_file(
                &state.config.attachment_dir,
                &session_id,
                &filename,
                &content_base64,
            )
            .await
            {
                Ok(payload) => send_ok(
                    &reply_tx,
                    req_id,
                    serde_json::to_value(payload).unwrap_or(Value::Null),
                ),
                Err(e) => send_err(&reply_tx, req_id, e.to_string()),
            }
        }
        HubToNode::Registered { .. }
        | HubToNode::Ping { .. }
        | HubToNode::HookInteractReply { .. } => {}
    }
}

async fn stage_local_file(
    base_dir: &std::path::Path,
    session_id: &SessionId,
    filename: &str,
    content_base64: &str,
) -> SpindleResult<StageFileResponsePayload> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(content_base64)
        .map_err(|e| SpindleError::Protocol(format!("invalid base64 attachment: {e}")))?;
    let safe_sid: String = session_id
        .as_str()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-'))
        .collect();
    let safe_name = sanitize_filename(filename);
    let dir = base_dir.join(if safe_sid.is_empty() {
        "session"
    } else {
        &safe_sid
    });
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| SpindleError::Runtime(format!("failed to create attachment dir: {e}")))?;
    let path = dir.join(format!("{}_{}", Uuid::new_v4().simple(), safe_name));
    tokio::fs::write(&path, &bytes)
        .await
        .map_err(|e| SpindleError::Runtime(format!("failed to write staged attachment: {e}")))?;
    let size_bytes = bytes.len() as u64;
    Ok(StageFileResponsePayload {
        local_path: path.to_string_lossy().into_owned(),
        size_bytes,
    })
}

fn sanitize_filename(name: &str) -> String {
    let base = std::path::Path::new(name)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("attachment");
    let cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        "attachment".into()
    } else {
        cleaned
    }
}

fn send_ok(tx: &mpsc::UnboundedSender<NodeToHub>, req_id: String, payload: Value) {
    let _ = tx.send(NodeToHub::Response {
        req_id,
        ok: true,
        payload,
        error: None,
    });
}

fn send_err(tx: &mpsc::UnboundedSender<NodeToHub>, req_id: String, error: String) {
    let _ = tx.send(NodeToHub::Response {
        req_id,
        ok: false,
        payload: Value::Null,
        error: Some(error),
    });
}

async fn local_hook_event(
    State(state): State<Arc<SharedClientState>>,
    Path(id): Path<SessionId>,
    Json(event): Json<RuntimeHookEvent>,
) -> impl IntoResponse {
    if let Some(handle) = state.sessions.read().await.get(&id).cloned() {
        let _ = handle.ingest_hook_event(event.clone()).await;
    }
    let _ = state
        .send_to_hub(NodeToHub::HookEvent {
            session_id: id,
            event,
        })
        .await;
    (StatusCode::OK, Json(json!({"ok": true})))
}

async fn local_hook_interact(
    State(state): State<Arc<SharedClientState>>,
    Path(id): Path<SessionId>,
    Json(request): Json<RuntimeInteractRequest>,
) -> impl IntoResponse {
    let req_id = Uuid::new_v4().to_string();
    let (tx, rx) = oneshot::channel();
    state
        .pending_interacts
        .lock()
        .await
        .insert(req_id.clone(), tx);
    if !state
        .send_to_hub(NodeToHub::HookInteract {
            req_id: req_id.clone(),
            session_id: id,
            request,
        })
        .await
    {
        state.pending_interacts.lock().await.remove(&req_id);
        return (
            StatusCode::BAD_GATEWAY,
            Json(json!({"error": "node is not connected to spindle server"})),
        )
            .into_response();
    }
    match tokio::time::timeout(Duration::from_secs(600), rx).await {
        Ok(Ok(HookInteractOutcome {
            ok: true,
            response: Some(resp),
            ..
        })) => (StatusCode::OK, Json(serde_json::to_value(resp).unwrap())).into_response(),
        Ok(Ok(HookInteractOutcome { error, .. })) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({"error": error.unwrap_or_else(|| "hook interaction failed".into())})),
        )
            .into_response(),
        _ => {
            state.pending_interacts.lock().await.remove(&req_id);
            (
                StatusCode::GATEWAY_TIMEOUT,
                Json(json!({"error": "hook interaction timed out"})),
            )
                .into_response()
        }
    }
}

pub fn normalize_ws_url(raw: &str) -> SpindleResult<String> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(SpindleError::InvalidInput(
            "server_url must not be empty".into(),
        ));
    }
    let mut url = url::Url::parse(trimmed)
        .map_err(|e| SpindleError::InvalidInput(format!("invalid server_url '{raw}': {e}")))?;
    match url.scheme() {
        "http" => {
            let _ = url.set_scheme("ws");
        }
        "https" => {
            let _ = url.set_scheme("wss");
        }
        "ws" | "wss" => {}
        other => {
            return Err(SpindleError::InvalidInput(format!(
                "unsupported server_url scheme '{other}'"
            )));
        }
    }
    if url.path() == "/" || url.path().is_empty() {
        url.set_path("/ws/node");
    } else if !url.path().ends_with("/ws/node") {
        let joined = format!("{}/ws/node", url.path().trim_end_matches('/'));
        url.set_path(&joined);
    }
    Ok(url.to_string())
}
