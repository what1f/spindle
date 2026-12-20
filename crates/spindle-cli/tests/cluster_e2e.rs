//! End-to-end verification of the unified Spindle Server (Hub) + remote Node cluster:
//! - Bearer token auth on HTTP, MCP, and WebSocket node endpoints
//! - Reverse WebSocket node registration & discovery (`/api/v1/nodes`, MCP `spindle_nodes`)
//! - Remote session routing, streaming replies, inbound attachment staging to the remote node,
//!   inline outbound attachment uploads, and remote hook approval relay.

use async_trait::async_trait;
use base64::Engine as _;
use serde_json::{Value, json};
use spindle_cluster::{HubHookSink, NodeClient, NodeClientConfig, NodeHub, ws_router};
use spindle_core::{
    Actor, ActorKind, AgentEvent, AgentPreset, AgentRuntime, AgentSessionHandle, ApprovalCardSpec,
    ApprovalDecision, ApprovalId, Attachment, BotIdentity, CreateThreadRequest, EventKind,
    ImPlatform, ImTransport, InboundImEvent, Mention, OutboundMessage, RuntimeHookEvent,
    RuntimeInteractRequest, RuntimeInteractResponse, SessionId, SpawnAgentSpec, SpindleResult,
    StreamCardHandle, StreamTurn, ThreadRef, ThreadTarget,
};
use spindle_gateway::{GatewayConfig, SpindleGateway, build_router_with_options};
use spindle_store::SqliteStore;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::{mpsc, watch};
use uuid::Uuid;

struct MockIm {
    inbound_tx: Mutex<Option<mpsc::UnboundedSender<InboundImEvent>>>,
    uploaded: Arc<Mutex<Vec<Attachment>>>,
}

impl MockIm {
    fn new() -> Self {
        Self {
            inbound_tx: Mutex::new(None),
            uploaded: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn emit(&self, event: InboundImEvent) {
        if let Some(tx) = self.inbound_tx.lock().unwrap().as_ref() {
            let _ = tx.send(event);
        }
    }
}

struct NoopCard(String);

#[async_trait]
impl StreamCardHandle for NoopCard {
    fn message_id(&self) -> &str {
        &self.0
    }
    async fn update(&self, _turn: &StreamTurn) -> SpindleResult<()> {
        Ok(())
    }
    async fn finish(
        &self,
        _title: &str,
        _turn: &StreamTurn,
        _status_tag: &str,
    ) -> SpindleResult<()> {
        Ok(())
    }
}

#[async_trait]
impl ImTransport for MockIm {
    fn platform(&self) -> ImPlatform {
        ImPlatform::Mock
    }

    async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        Ok(BotIdentity {
            platform: ImPlatform::Mock,
            bot_id: "bot_hub".into(),
            bot_name: "SpindleHub".into(),
        })
    }

    async fn create_thread(&self, req: CreateThreadRequest) -> SpindleResult<ThreadRef> {
        let chat_id = match req.target {
            ThreadTarget::Group { chat_id } => chat_id,
            ThreadTarget::DirectUser { owner_open_id, .. } => format!("dm_{owner_open_id}"),
        };
        let root = format!("root_{}", Uuid::new_v4().simple());
        Ok(ThreadRef {
            platform: ImPlatform::Mock,
            chat_id,
            root_message_id: root.clone(),
            thread_id: root,
            thread_url: None,
            p2p_entry_message_id: None,
        })
    }

    async fn post_in_thread(
        &self,
        _thread: &ThreadRef,
        message: OutboundMessage,
    ) -> SpindleResult<String> {
        self.uploaded.lock().unwrap().extend(message.attachments);
        Ok(format!("msg_{}", Uuid::new_v4().simple()))
    }

    async fn start_stream_card(
        &self,
        _thread: &ThreadRef,
        _title: &str,
        _initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>> {
        Ok(Box::new(NoopCard(format!(
            "card_{}",
            Uuid::new_v4().simple()
        ))))
    }

    async fn post_approval_card(
        &self,
        _thread: &ThreadRef,
        _spec: ApprovalCardSpec,
    ) -> SpindleResult<String> {
        Ok(format!("apv_{}", Uuid::new_v4().simple()))
    }

    async fn update_approval_card(
        &self,
        _thread: &ThreadRef,
        _message_id: &str,
        _title: &str,
        _resolution_markdown: &str,
    ) -> SpindleResult<()> {
        Ok(())
    }

    async fn start_inbound(&self, tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()> {
        *self.inbound_tx.lock().unwrap() = Some(tx);
        Ok(())
    }
}

/// Mock runtime running on the remote node; echoes prompts, checks staged attachment files on disk,
/// and invokes the node's local hook relay endpoint when `enable_hooks` is true.
struct MockRemoteRuntime {
    prompts: Arc<Mutex<Vec<String>>>,
    hook_endpoints: Arc<Mutex<Vec<String>>>,
}

impl MockRemoteRuntime {
    fn new() -> Self {
        Self {
            prompts: Arc::new(Mutex::new(Vec::new())),
            hook_endpoints: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

struct MockRemoteHandle {
    tx: mpsc::UnboundedSender<AgentEvent>,
    prompts: Arc<Mutex<Vec<String>>>,
    hook_endpoint: Option<String>,
}

#[async_trait]
impl AgentSessionHandle for MockRemoteHandle {
    async fn prompt(&self, text: &str) -> SpindleResult<()> {
        self.prompts.lock().unwrap().push(text.to_owned());
        if let Some(endpoint) = self.hook_endpoint.clone()
            && text.contains("trigger-hook")
        {
            let tx = self.tx.clone();
            tokio::spawn(async move {
                let client = reqwest::Client::new();
                let interact_url = format!("{}/interact", endpoint.trim_end_matches('/'));
                let resp: Value = client
                    .post(&interact_url)
                    .json(&json!({
                        "type": "approval",
                        "title": "RunRemoteCmd",
                        "summary": "echo hello on remote node"
                    }))
                    .send()
                    .await
                    .unwrap()
                    .json()
                    .await
                    .unwrap();
                let option_id = resp["decision"]["option_id"]
                    .as_str()
                    .unwrap_or("unknown")
                    .to_owned();
                let reply = format!("hook-approved:{option_id}");
                let _ = tx.send(AgentEvent::TextDelta {
                    text: reply.clone(),
                });
                let _ = tx.send(AgentEvent::TurnCompleted {
                    stop_reason: "end_turn".into(),
                    final_text: reply,
                });
            });
            return Ok(());
        }
        let reply = format!("remote-echo:{text}");
        let _ = self.tx.send(AgentEvent::TextDelta {
            text: reply.clone(),
        });
        let _ = self.tx.send(AgentEvent::TurnCompleted {
            stop_reason: "end_turn".into(),
            final_text: reply,
        });
        Ok(())
    }

    async fn resolve_approval(
        &self,
        _approval_id: &ApprovalId,
        _decision: ApprovalDecision,
    ) -> SpindleResult<()> {
        Ok(())
    }

    async fn cancel_turn(&self) -> SpindleResult<()> {
        Ok(())
    }

    async fn close(&self) -> SpindleResult<()> {
        let _ = self.tx.send(AgentEvent::Exited { code: Some(0) });
        Ok(())
    }
}

#[async_trait]
impl AgentRuntime for MockRemoteRuntime {
    fn kind(&self) -> &'static str {
        "acp"
    }

    async fn spawn(
        &self,
        spec: SpawnAgentSpec,
        event_tx: mpsc::UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>> {
        if let Some(ep) = &spec.hook_endpoint {
            self.hook_endpoints.lock().unwrap().push(ep.clone());
        }
        Ok(Box::new(MockRemoteHandle {
            tx: event_tx,
            prompts: self.prompts.clone(),
            hook_endpoint: spec.hook_endpoint,
        }))
    }
}

struct GatewayHookAdapter(Arc<SpindleGateway>);

#[async_trait]
impl HubHookSink for GatewayHookAdapter {
    async fn ingest_hook_event(
        &self,
        session_id: &SessionId,
        event: RuntimeHookEvent,
    ) -> SpindleResult<()> {
        self.0.ingest_hook_event(session_id, event).await
    }

    async fn handle_hook_interact(
        &self,
        session_id: &SessionId,
        req: RuntimeInteractRequest,
    ) -> SpindleResult<RuntimeInteractResponse> {
        self.0.handle_hook_interact(session_id, req).await
    }
}

async fn wait_event(
    rx: &mut tokio::sync::broadcast::Receiver<spindle_core::SpindleEvent>,
    kind: EventKind,
) -> spindle_core::SpindleEvent {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = rx.recv().await.expect("broadcast event");
            if ev.kind == kind {
                return ev;
            }
        }
    })
    .await
    .expect("timed out waiting for gateway event")
}

#[tokio::test]
async fn hub_node_auth_routing_attachments_and_hook_relay_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-cluster-e2e-{}", Uuid::new_v4().simple()));
    let hub_attach_dir = tmp.join("hub-attachments");
    let node_attach_dir = tmp.join("node-attachments");
    std::fs::create_dir_all(&hub_attach_dir).unwrap();
    std::fs::create_dir_all(&node_attach_dir).unwrap();

    let token = "spindle-test-secret-token";
    let store = Arc::new(SqliteStore::open_in_memory().unwrap());
    let im = Arc::new(MockIm::new());
    let hub = Arc::new(NodeHub::new());

    let gateway = SpindleGateway::new_multi(
        store,
        vec![im.clone()],
        Some(ImPlatform::Mock),
        Vec::new(), // hub-only: zero local runtimes
        GatewayConfig {
            default_platform: Some(ImPlatform::Mock),
            default_target: Some(ThreadTarget::Group {
                chat_id: "chat_1".into(),
            }),
            attachment_dir: Some(hub_attach_dir.clone()),
            local_node_enabled: false,
            ..GatewayConfig::default()
        },
    )
    .expect("hub-only gateway");
    gateway.set_node_registry(hub.registry());
    hub.set_hook_sink(Arc::new(GatewayHookAdapter(gateway.clone())));
    gateway.start().await.unwrap();
    let mut events_rx = gateway.subscribe_events();

    let router = build_router_with_options(
        gateway.clone(),
        Some(token.to_owned()),
        Some(ws_router(hub.clone())),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();

    // 1. Auth enforcement: health is open, protected endpoints require Bearer token.
    assert_eq!(
        http.get(format!("{base_url}/api/v1/health"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::OK
    );
    assert_eq!(
        http.get(format!("{base_url}/api/v1/nodes"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        http.get(format!("{base_url}/api/v1/nodes"))
            .bearer_auth("wrong-token")
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::UNAUTHORIZED
    );

    // 2. Connect remote NodeClient over WebSocket with valid token.
    let remote_rt = Arc::new(MockRemoteRuntime::new());
    let mut agents = BTreeMap::new();
    agents.insert(
        "win-claude".into(),
        AgentPreset {
            runtime: "acp".into(),
            command: "claude".into(),
            args: vec![],
            env: BTreeMap::new(),
            model: None,
            hooks: true,
        },
    );
    let node_client = NodeClient::new(
        NodeClientConfig {
            node_id: "win-arm-vm".into(),
            server_url: base_url.clone(),
            token: Some(token.to_owned()),
            default_agent: Some("win-claude".into()),
            default_runtime: "acp".into(),
            agents,
            attachment_dir: node_attach_dir.clone(),
        },
        vec![remote_rt.clone()],
    )
    .unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let node_task = tokio::spawn(async move {
        let _ = node_client.run(shutdown_rx).await;
    });

    tokio::time::timeout(Duration::from_secs(5), hub.wait_for_node("win-arm-vm"))
        .await
        .expect("remote node registered");

    // 3. Verify node & agent discovery via HTTP and MCP.
    let nodes: Value = http
        .get(format!("{base_url}/api/v1/nodes"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(nodes.as_array().unwrap().len(), 1);
    assert_eq!(nodes[0]["id"], "win-arm-vm");

    let mcp_nodes: Value = http
        .post(format!("{base_url}/mcp"))
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": "spindle_nodes", "arguments": {}}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        mcp_nodes["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("win-arm-vm")
    );

    // 4. Spawn by preset name without explicit `--node` -> auto-routes to unique matching node.
    let session: Value = http
        .post(format!("{base_url}/api/v1/sessions"))
        .bearer_auth(token)
        .json(&json!({
            "agent": "win-claude",
            "cwd": "C:\\Users\\leo\\repo",
            "prompt": "hello remote"
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid = session["id"].as_str().unwrap().to_owned();
    assert_eq!(session["node_id"], "win-arm-vm");
    let root_id = session["thread"]["root_message_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let _ = wait_event(&mut events_rx, EventKind::TurnCompleted).await;

    // 5. Inbound IM message with hub-local attachment -> staged to remote node disk before prompt.
    let hub_file = hub_attach_dir.join("spec.txt");
    std::fs::write(&hub_file, b"remote-file-payload-123").unwrap();
    im.emit(InboundImEvent::ThreadMessage {
        platform: ImPlatform::Mock,
        chat_id: "chat_1".into(),
        root_message_id: root_id.clone(),
        thread_id: Some(root_id.clone()),
        message_id: "in_1".into(),
        sender: Actor {
            kind: ActorKind::Human,
            id: "u1".into(),
            name: "Alice".into(),
        },
        text: "inspect attachment".into(),
        mentions: vec![Mention {
            id: "bot_hub".into(),
            name: "SpindleHub".into(),
            is_worker: true,
        }],
        attachments: vec![Attachment {
            filename: "spec.txt".into(),
            mime_type: Some("text/plain".into()),
            local_path: hub_file.to_string_lossy().into_owned(),
            size_bytes: Some(23),
            im_file_key: None,
        }],
    });
    let _ = wait_event(&mut events_rx, EventKind::TurnCompleted).await;

    let last_prompt = remote_rt.prompts.lock().unwrap().last().unwrap().clone();
    assert!(
        last_prompt.contains(node_attach_dir.to_string_lossy().as_ref()),
        "remote worker must receive staged path on remote node, got: {last_prompt}"
    );
    // Verify the staged file actually exists on the remote node's attachment dir with identical bytes.
    let staged_line = last_prompt
        .lines()
        .find(|l| l.starts_with("- "))
        .expect("staged file line");
    let staged_path = staged_line
        .trim_start_matches("- ")
        .split(" (")
        .next()
        .unwrap();
    assert_eq!(
        std::fs::read_to_string(staged_path).unwrap(),
        "remote-file-payload-123"
    );

    // 6. Remote hook interactive approval relay over WebSocket -> Hub -> approve -> remote node.
    assert!(
        !remote_rt.hook_endpoints.lock().unwrap().is_empty(),
        "node must inject local loopback hook endpoint"
    );
    let post_resp = http
        .post(format!("{base_url}/api/v1/sessions/{sid}/post"))
        .bearer_auth(token)
        .json(&json!({
            "text": "trigger-hook",
            "mention_worker": true,
            "attachments": [{
                "filename": "report.log",
                "content_base64": base64::engine::general_purpose::STANDARD.encode(b"inline-upload-ok")
            }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(post_resp.status(), reqwest::StatusCode::OK);
    // Verify inline base64 attachment was decoded on Hub and uploaded to IM.
    {
        let uploaded = im.uploaded.lock().unwrap();
        assert_eq!(uploaded.len(), 1);
        assert_eq!(uploaded[0].filename, "report.log");
        assert_eq!(
            std::fs::read_to_string(&uploaded[0].local_path).unwrap(),
            "inline-upload-ok"
        );
    }

    let apv_ev = wait_event(&mut events_rx, EventKind::ApprovalRequested).await;
    let approval_id = apv_ev.payload["approval_id"].as_str().unwrap().to_owned();
    let approve_status = http
        .post(format!("{base_url}/api/v1/sessions/{sid}/approve"))
        .bearer_auth(token)
        .json(&json!({
            "approval_id": approval_id,
            "option_id": "allow",
            "cancelled": false
        }))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(approve_status, reqwest::StatusCode::OK);

    let done_ev = wait_event(&mut events_rx, EventKind::TurnCompleted).await;
    assert_eq!(done_ev.payload["final_text"], "hook-approved:allow");

    // 7. Close remote session cleanly.
    let close_status = http
        .post(format!("{base_url}/api/v1/sessions/{sid}/close"))
        .bearer_auth(token)
        .json(&json!({ "summary": "done" }))
        .send()
        .await
        .unwrap()
        .status();
    assert_eq!(close_status, reqwest::StatusCode::OK);

    let _ = shutdown_tx.send(true);
    let _ = node_task.await;
    server_task.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}
