use async_trait::async_trait;
use serde_json::{Value, json};
use spindle_acp::AcpRuntime;
use spindle_core::{
    Actor, ActorKind, AgentPreset, ApprovalCardSpec, AskUserQuestionSpec, Attachment, BotIdentity,
    CreateThreadRequest, EventKind, ImPlatform, ImPluginConfig, ImTransport, InboundImEvent,
    Mention, OutboundMessage, SessionId, SpindleEvent, SpindleResult, StreamCardHandle, StreamTurn,
    ThreadRef, ThreadTarget,
};
use spindle_gateway::{GatewayConfig, SpindleGateway, build_router};
use spindle_plugin::PluginImTransport;
use spindle_store::SqliteStore;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc};
use uuid::Uuid;

#[derive(Default)]
struct MockImState {
    inbound_tx: Option<mpsc::UnboundedSender<InboundImEvent>>,
    threads_created: usize,
    dedicated_groups_created: usize,
    p2p_entries: Vec<String>,
    thread_posts: Vec<(String, OutboundMessage)>,
    stream_updates: Vec<String>,
    stream_finishes: Vec<(String, String, String)>,
    approval_cards: Vec<(String, ApprovalCardSpec)>,
    approval_resolutions: Vec<(String, String)>,
    question_cards: Vec<(String, AskUserQuestionSpec)>,
    question_resolutions: Vec<(String, String)>,
    next_id: u64,
}

impl MockImState {
    fn next_msg_id(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        format!("{prefix}_{}", self.next_id)
    }
}

struct MockImTransport {
    bot: BotIdentity,
    state: Arc<Mutex<MockImState>>,
}

impl MockImTransport {
    fn new() -> (Arc<Self>, Arc<Mutex<MockImState>>) {
        Self::for_platform(ImPlatform::Mock, "bot_worker_001", "SpindleWorker")
    }

    fn for_platform(
        platform: ImPlatform,
        bot_id: &str,
        bot_name: &str,
    ) -> (Arc<Self>, Arc<Mutex<MockImState>>) {
        let state = Arc::new(Mutex::new(MockImState::default()));
        let transport = Arc::new(Self {
            bot: BotIdentity {
                platform,
                bot_id: bot_id.into(),
                bot_name: bot_name.into(),
            },
            state: state.clone(),
        });
        (transport, state)
    }
}

struct MockStreamCard {
    message_id: String,
    state: Arc<Mutex<MockImState>>,
}

#[async_trait]
impl StreamCardHandle for MockStreamCard {
    fn message_id(&self) -> &str {
        &self.message_id
    }

    async fn update(&self, turn: &StreamTurn) -> SpindleResult<()> {
        self.state
            .lock()
            .await
            .stream_updates
            .push(turn.to_flat_markdown(true));
        Ok(())
    }

    async fn finish(&self, title: &str, turn: &StreamTurn, status_tag: &str) -> SpindleResult<()> {
        self.state.lock().await.stream_finishes.push((
            title.to_owned(),
            turn.to_flat_markdown(false),
            status_tag.to_owned(),
        ));
        Ok(())
    }
}

#[async_trait]
impl ImTransport for MockImTransport {
    fn platform(&self) -> ImPlatform {
        self.bot.platform.clone()
    }

    async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        Ok(self.bot.clone())
    }

    async fn start_inbound(&self, tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()> {
        self.state.lock().await.inbound_tx = Some(tx);
        Ok(())
    }

    async fn create_thread(&self, req: CreateThreadRequest) -> SpindleResult<ThreadRef> {
        let mut guard = self.state.lock().await;
        let (chat_id, p2p_entry_message_id) = match req.target {
            ThreadTarget::Group { chat_id } => (chat_id, None),
            ThreadTarget::DirectUser { owner_open_id, .. } => {
                let chat_id = match req.existing_topic_group_id {
                    Some(existing) => existing,
                    None => {
                        guard.dedicated_groups_created += 1;
                        format!("topic_group_{owner_open_id}")
                    }
                };
                let entry_id = guard.next_msg_id("p2p_entry");
                guard.p2p_entries.push(entry_id.clone());
                (chat_id, Some(entry_id))
            }
        };
        let root_message_id = guard.next_msg_id("root_msg");
        guard.threads_created += 1;
        Ok(ThreadRef {
            platform: self.bot.platform.clone(),
            chat_id: chat_id.clone(),
            thread_id: format!("thr_{root_message_id}"),
            root_message_id,
            thread_url: Some(format!("mock://chat/{chat_id}")),
            p2p_entry_message_id,
        })
    }

    async fn post_in_thread(
        &self,
        thread: &ThreadRef,
        msg: OutboundMessage,
    ) -> SpindleResult<String> {
        let mut guard = self.state.lock().await;
        let id = guard.next_msg_id("post");
        guard
            .thread_posts
            .push((thread.root_message_id.clone(), msg));
        Ok(id)
    }

    async fn start_stream_card(
        &self,
        _thread: &ThreadRef,
        _title: &str,
        initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>> {
        let mut guard = self.state.lock().await;
        let message_id = guard.next_msg_id("stream");
        guard.stream_updates.push(initial_markdown.to_owned());
        Ok(Box::new(MockStreamCard {
            message_id,
            state: self.state.clone(),
        }))
    }

    async fn post_approval_card(
        &self,
        _thread: &ThreadRef,
        spec: ApprovalCardSpec,
    ) -> SpindleResult<String> {
        let mut guard = self.state.lock().await;
        let id = guard.next_msg_id("appr_card");
        guard.approval_cards.push((id.clone(), spec));
        Ok(id)
    }

    async fn update_approval_card(
        &self,
        _thread: &ThreadRef,
        message_id: &str,
        _title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.state
            .lock()
            .await
            .approval_resolutions
            .push((message_id.to_owned(), resolution_markdown.to_owned()));
        Ok(())
    }

    async fn post_question_card(
        &self,
        _thread: &ThreadRef,
        spec: AskUserQuestionSpec,
    ) -> SpindleResult<String> {
        let mut guard = self.state.lock().await;
        let id = guard.next_msg_id("q_card");
        guard.question_cards.push((id.clone(), spec));
        Ok(id)
    }

    async fn update_question_card(
        &self,
        _thread: &ThreadRef,
        message_id: &str,
        _title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.state
            .lock()
            .await
            .question_resolutions
            .push((message_id.to_owned(), resolution_markdown.to_owned()));
        Ok(())
    }
}

fn write_fake_acp_agent(dir: &Path) -> PathBuf {
    let script = dir.join("fake_acp_agent.py");
    let code = r#"#!/usr/bin/env python3
import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

session_id = "acp_sess_1"
next_req_id = 100

def read_msg():
    line = sys.stdin.readline()
    if not line:
        return None
    return json.loads(line)

while True:
    msg = read_msg()
    if msg is None:
        break
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": 1,
                "agentCapabilities": {},
                "agentInfo": {"name": "fake-acp", "version": "0.1.0"}
            }
        })
    elif method == "session/new":
        send({"jsonrpc": "2.0", "id": req_id, "result": {"sessionId": session_id}})
    elif method == "session/set_model":
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
    elif method == "session/prompt":
        prompt_parts = params.get("prompt") or []
        text = " ".join(p.get("text", "") for p in prompt_parts if p.get("type") == "text")

        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "tc_1",
                    "title": "Inspect workspace",
                    "status": "in_progress"
                }
            }
        })

        if "WAIT_CANCEL" in text:
            while True:
                msg = read_msg()
                if msg is None:
                    sys.exit(0)
                if msg.get("method") == "session/cancel":
                    send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "cancelled"}})
                    break
            continue

        if "NEED_APPROVAL" in text:
            next_req_id += 1
            perm_id = next_req_id
            send({
                "jsonrpc": "2.0",
                "id": perm_id,
                "method": "session/request_permission",
                "params": {
                    "sessionId": session_id,
                    "toolCall": {
                        "toolCallId": "tc_perm",
                        "title": "Run deployment script",
                        "status": "pending"
                    },
                    "options": [
                        {"optionId": "allow_once", "name": "Allow once", "kind": "allow_once"},
                        {"optionId": "reject_once", "name": "Reject", "kind": "reject_once"}
                    ]
                }
            })
            # Wait for permission response from client
            decision = "unknown"
            while True:
                reply = read_msg()
                if reply is None:
                    sys.exit(0)
                if reply.get("id") == perm_id:
                    outcome = (reply.get("result") or {}).get("outcome") or {}
                    decision = outcome.get("optionId") or outcome.get("outcome") or "unknown"
                    break
            reply_text = f"Approved({decision}): completed '{text}'"
        else:
            reply_text = f"Ack: {text}"

        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "tc_1",
                    "title": "Inspect workspace",
                    "status": "completed"
                }
            }
        })
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": reply_text}
                }
            }
        })
        send({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"stopReason": "end_turn"}
        })
    elif method == "session/cancel":
        pass
"#;
    std::fs::write(&script, code).expect("write fake acp script");
    script
}

async fn mcp_call(client: &reqwest::Client, base_url: &str, name: &str, arguments: Value) -> Value {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": { "name": name, "arguments": arguments }
    });
    let resp: Value = client
        .post(format!("{base_url}/mcp"))
        .json(&body)
        .send()
        .await
        .expect("mcp request")
        .json()
        .await
        .expect("mcp json");
    assert!(
        resp.get("error").is_none(),
        "unexpected MCP JSON-RPC error: {resp}"
    );
    let result = &resp["result"];
    assert_eq!(result["isError"], Value::Bool(false), "tool error: {resp}");
    let text = result["content"][0]["text"]
        .as_str()
        .expect("tool content text");
    serde_json::from_str(text).expect("parse tool result json")
}

async fn wait_for_event(
    rx: &mut tokio::sync::broadcast::Receiver<SpindleEvent>,
    session_id: &SessionId,
    kind: EventKind,
) -> SpindleEvent {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let ev = rx.recv().await.expect("event stream open");
            if &ev.session_id == session_id && ev.kind == kind {
                return ev;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for event {kind:?}"))
}

#[tokio::test]
async fn mcp_thread_collaboration_at_trigger_and_approval_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let script = write_fake_acp_agent(&tmp);

    let store = Arc::new(SqliteStore::open_in_memory().unwrap());
    let runtime = Arc::new(AcpRuntime::new());
    let (im, im_state) = MockImTransport::new();
    let gateway = SpindleGateway::new(store, im, vec![runtime], GatewayConfig::default());
    gateway.start().await.unwrap();

    let mut events_rx = gateway.subscribe_events();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let router = build_router(gateway.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();

    // 1. MCP initialize & tools/list
    let init: Value = http
        .post(format!("{base_url}/mcp"))
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(init["result"]["serverInfo"]["name"], "spindle");

    let tools: Value = http
        .post(format!("{base_url}/mcp"))
        .json(&json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tool_names: Vec<&str> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(tool_names.contains(&"spindle_spawn"));
    assert!(tool_names.contains(&"spindle_context"));
    assert!(tool_names.contains(&"spindle_events"));

    // 2. Spawn session via MCP targeting DirectUser (dedicated topic group + P2P entry card)
    let spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Fix auth lock",
            "target": { "kind": "direct_user", "owner_open_id": "ou_owner_1" },
            "cwd": tmp.to_str().unwrap(),
            "command": "python3",
            "args": [script.to_str().unwrap()],
            "prompt": "Initial check",
            "watch_events": ["turn_completed", "approval_requested"]
        }),
    )
    .await;
    let session_id = SessionId(spawned["id"].as_str().unwrap().to_owned());
    let root_msg_id = spawned["thread"]["root_message_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let chat_id = spawned["thread"]["chat_id"].as_str().unwrap().to_owned();
    assert!(spawned["thread"]["p2p_entry_message_id"].as_str().is_some());

    // Wait for first turn completion
    let turn1 = wait_for_event(&mut events_rx, &session_id, EventKind::TurnCompleted).await;
    assert!(
        turn1.payload["final_text"]
            .as_str()
            .unwrap()
            .contains("Ack: Initial check")
    );

    // 3. Human posts a side comment WITHOUT @worker -> recorded in context, MUST NOT trigger worker
    let inbound_tx = im_state.lock().await.inbound_tx.clone().unwrap();
    inbound_tx
        .send(InboundImEvent::ThreadMessage {
            platform: ImPlatform::Mock,
            chat_id: chat_id.clone(),
            root_message_id: root_msg_id.clone(),
            thread_id: None,
            message_id: "human_side_1".into(),
            sender: Actor {
                kind: ActorKind::Human,
                id: "ou_owner_1".into(),
                name: "Leo".into(),
            },
            text: "Do not touch v1 endpoints, only v2".into(),
            mentions: vec![Mention {
                id: "ou_host_bot".into(),
                name: "Dora".into(),
                is_worker: false,
            }],
            attachments: Vec::new(),
        })
        .unwrap();

    let side_ev = wait_for_event(&mut events_rx, &session_id, EventKind::Mentioned).await;
    assert_eq!(side_ev.session_id, session_id);
    // Verify no second stream finish occurred
    assert_eq!(im_state.lock().await.stream_finishes.len(), 1);

    // 4. Human posts a message WITH @worker requesting an action that triggers ACP approval
    inbound_tx
        .send(InboundImEvent::ThreadMessage {
            platform: ImPlatform::Mock,
            chat_id: chat_id.clone(),
            root_message_id: root_msg_id.clone(),
            thread_id: None,
            message_id: "human_trigger_2".into(),
            sender: Actor {
                kind: ActorKind::Human,
                id: "ou_owner_1".into(),
                name: "Leo".into(),
            },
            text: "@SpindleWorker please run NEED_APPROVAL now".into(),
            mentions: vec![Mention {
                id: "bot_worker_001".into(),
                name: "SpindleWorker".into(),
                is_worker: true,
            }],
            attachments: Vec::new(),
        })
        .unwrap();

    let appr_ev = wait_for_event(&mut events_rx, &session_id, EventKind::ApprovalRequested).await;
    let approval_id = appr_ev.payload["approval_id"].as_str().unwrap().to_owned();
    assert_eq!(im_state.lock().await.approval_cards.len(), 1);

    // Resolve approval via MCP spindle_approve
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_approve",
        json!({
            "approval_id": approval_id,
            "option_id": "allow_once",
            "resolved_by": { "kind": "host_bot", "id": "dora", "name": "Dora" }
        }),
    )
    .await;

    let turn2 = wait_for_event(&mut events_rx, &session_id, EventKind::TurnCompleted).await;
    assert!(
        turn2.payload["final_text"]
            .as_str()
            .unwrap()
            .contains("Approved(allow_once)")
    );
    assert_eq!(im_state.lock().await.approval_resolutions.len(), 1);

    // 5. Host bot reads unified context ledger via MCP and sees ALL participants
    let ctx = mcp_call(
        &http,
        &base_url,
        "spindle_context",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    let entries = ctx.as_array().unwrap();
    let all_texts: Vec<&str> = entries
        .iter()
        .map(|e| e["text"].as_str().unwrap_or(""))
        .collect();
    assert!(all_texts.iter().any(|t| t.contains("Initial check")));
    assert!(
        all_texts
            .iter()
            .any(|t| t.contains("Do not touch v1 endpoints, only v2"))
    );
    assert!(all_texts.iter().any(|t| t.contains("NEED_APPROVAL")));
    assert!(all_texts.iter().any(|t| t.contains("Approved(allow_once)")));

    // 6. Query filtered events via MCP (only approval_requested & turn_completed)
    let filtered = mcp_call(
        &http,
        &base_url,
        "spindle_events",
        json!({
            "session_id": session_id.as_str(),
            "after_seq": 0,
            "kinds": ["approval_requested", "turn_completed"]
        }),
    )
    .await;
    let mut counts: HashMap<String, usize> = HashMap::new();
    for ev in filtered.as_array().unwrap() {
        *counts
            .entry(ev["kind"].as_str().unwrap().to_owned())
            .or_default() += 1;
    }
    assert_eq!(counts.get("approval_requested"), Some(&1));
    assert_eq!(counts.get("turn_completed"), Some(&2));

    // 7. Spawn a second session for same owner -> MUST reuse dedicated topic group
    let spawned2 = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Second task",
            "target": { "kind": "direct_user", "owner_open_id": "ou_owner_1" },
            "cwd": tmp.to_str().unwrap(),
            "command": "python3",
            "args": [script.to_str().unwrap()]
        }),
    )
    .await;
    assert_eq!(spawned2["thread"]["chat_id"].as_str().unwrap(), chat_id);
    assert_eq!(im_state.lock().await.dedicated_groups_created, 1);

    // 8. Close both sessions cleanly
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": spawned2["id"].as_str().unwrap() }),
    )
    .await;

    server.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn multi_im_unread_context_attachments_presets_interrupt_ask_user_and_reconcile_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-multi-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let acp_script = write_fake_acp_agent(&tmp);
    let sample_attachment = tmp.join("screenshot.png");
    std::fs::write(&sample_attachment, b"fake-png-bytes").unwrap();
    let outbound_file = tmp.join("report.txt");
    std::fs::write(&outbound_file, b"release notes").unwrap();

    let (feishu_im, feishu_state) =
        MockImTransport::for_platform(ImPlatform::Feishu, "bot_feishu_1", "worker");
    let (slack_im, slack_state) =
        MockImTransport::for_platform(ImPlatform::Slack, "U_SLACK_BOT", "worker");

    let mut agents = BTreeMap::new();
    agents.insert(
        "demo".into(),
        AgentPreset {
            runtime: "acp".into(),
            command: "python3".into(),
            args: vec![acp_script.to_string_lossy().into_owned()],
            env: BTreeMap::new(),
            model: None,
            hooks: false,
        },
    );

    let db_path = tmp.join("spindle.db");
    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let gateway = SpindleGateway::new_multi(
        store,
        vec![feishu_im.clone(), slack_im.clone()],
        Some(ImPlatform::Feishu),
        vec![Arc::new(AcpRuntime::new())],
        GatewayConfig {
            agents: agents.clone(),
            default_agent: Some("demo".into()),
            default_platform: Some(ImPlatform::Feishu),
            default_target: Some(ThreadTarget::Group {
                chat_id: "feishu_chat_1".into(),
            }),
            hook_base_url: Some(base_url.clone()),
            ..GatewayConfig::default()
        },
    )
    .expect("multi-im gateway");
    gateway.start().await.expect("start multi-im gateway");
    let mut events_rx = gateway.subscribe_events();
    let router = build_router(gateway.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();

    // 1. Verify spindle_agents exposes configured presets
    let listed = mcp_call(&http, &base_url, "spindle_agents", json!({})).await;
    assert_eq!(listed["default_agent"], json!("demo"));
    assert_eq!(listed["agents"]["demo"]["runtime"], json!("acp"));

    // 2. Spawn default (Feishu) session using ONLY preset + cwd
    let spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "agent": "demo",
            "cwd": tmp.to_str().unwrap(),
            "prompt": "WAIT_CANCEL hold open"
        }),
    )
    .await;
    let session_id = SessionId(spawned["id"].as_str().unwrap().to_owned());
    let root_msg_id = spawned["thread"]["root_message_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(spawned["thread"]["platform"], json!("feishu"));
    assert_eq!(spawned["thread"]["chat_id"], json!("feishu_chat_1"));

    let working = wait_for_event(&mut events_rx, &session_id, EventKind::StateChanged).await;
    assert_eq!(working.payload["state"], json!("working"));

    // 3. Interrupt active turn + send outbound attachment
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_post",
        json!({
            "session_id": session_id.as_str(),
            "text": "REDIRECTED-AFTER-INTERRUPT",
            "attachments": [outbound_file.to_str().unwrap()],
            "mention_worker": true,
            "interrupt": true
        }),
    )
    .await;
    wait_for_event(&mut events_rx, &session_id, EventKind::TurnCancelled).await;
    let completed = wait_for_event(&mut events_rx, &session_id, EventKind::TurnCompleted).await;
    assert!(
        completed.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("REDIRECTED-AFTER-INTERRUPT")
    );
    assert!(
        feishu_state
            .lock()
            .await
            .thread_posts
            .iter()
            .any(|(_, msg)| msg.attachments.iter().any(|a| a.filename == "report.txt")),
        "outbound attachment must reach IM transport"
    );

    // 4. Incremental Unread Thread Context Injection + Inbound Attachment!
    // Human chats WITHOUT @worker (with an attachment), then triggers @worker alone.
    let feishu_tx = feishu_state.lock().await.inbound_tx.clone().unwrap();
    feishu_tx
        .send(InboundImEvent::ThreadMessage {
            platform: ImPlatform::Feishu,
            chat_id: "feishu_chat_1".into(),
            root_message_id: root_msg_id.clone(),
            thread_id: None,
            message_id: "side_msg_1".into(),
            sender: Actor {
                kind: ActorKind::Human,
                id: "ou_leo".into(),
                name: "Leo".into(),
            },
            text: "Remember: keep zero unit tests and inspect the screenshot".into(),
            mentions: Vec::new(),
            attachments: vec![Attachment {
                filename: "screenshot.png".into(),
                mime_type: Some("image/png".into()),
                local_path: sample_attachment.to_string_lossy().into_owned(),
                size_bytes: Some(14),
                im_file_key: Some("img_key_1".into()),
            }],
        })
        .unwrap();
    wait_for_event(&mut events_rx, &session_id, EventKind::MessagePosted).await;

    feishu_tx
        .send(InboundImEvent::ThreadMessage {
            platform: ImPlatform::Feishu,
            chat_id: "feishu_chat_1".into(),
            root_message_id: root_msg_id.clone(),
            thread_id: None,
            message_id: "trigger_after_side".into(),
            sender: Actor {
                kind: ActorKind::Human,
                id: "ou_leo".into(),
                name: "Leo".into(),
            },
            text: "@worker go ahead".into(),
            mentions: vec![Mention {
                id: "bot_feishu_1".into(),
                name: "worker".into(),
                is_worker: true,
            }],
            attachments: Vec::new(),
        })
        .unwrap();
    let with_ctx = wait_for_event(&mut events_rx, &session_id, EventKind::TurnCompleted).await;
    let reply = with_ctx.payload["final_text"].as_str().unwrap_or("");
    assert!(
        reply.contains("Remember: keep zero unit tests"),
        "worker must receive missed side-discussion messages: {reply}"
    );
    assert!(
        reply.contains("screenshot.png"),
        "worker must receive inbound attachment path from missed discussion: {reply}"
    );

    // Follow-up @worker with NO side discussion must NOT re-inject the already-delivered message!
    feishu_tx
        .send(InboundImEvent::ThreadMessage {
            platform: ImPlatform::Feishu,
            chat_id: "feishu_chat_1".into(),
            root_message_id: root_msg_id.clone(),
            thread_id: None,
            message_id: "trigger_clean_followup".into(),
            sender: Actor {
                kind: ActorKind::Human,
                id: "ou_leo".into(),
                name: "Leo".into(),
            },
            text: "@worker clean followup".into(),
            mentions: vec![Mention {
                id: "bot_feishu_1".into(),
                name: "worker".into(),
                is_worker: true,
            }],
            attachments: Vec::new(),
        })
        .unwrap();
    let followup = wait_for_event(&mut events_rx, &session_id, EventKind::TurnCompleted).await;
    let followup_reply = followup.payload["final_text"].as_str().unwrap_or("");
    assert!(followup_reply.contains("clean followup"));
    assert!(
        !followup_reply.contains("Remember: keep zero unit tests"),
        "already-delivered thread messages must not be duplicated: {followup_reply}"
    );

    // 5. Multi-IM routing: spawn a second session explicitly on Slack in the SAME gateway!
    let slack_spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "platform": "slack",
            "agent": "demo",
            "target": { "kind": "group", "chat_id": "C_SLACK_1" },
            "cwd": tmp.to_str().unwrap(),
            "prompt": "Hello from Slack"
        }),
    )
    .await;
    let slack_sid = SessionId(slack_spawned["id"].as_str().unwrap().to_owned());
    assert_eq!(slack_spawned["thread"]["platform"], json!("slack"));
    assert_eq!(slack_spawned["thread"]["chat_id"], json!("C_SLACK_1"));
    let slack_turn = wait_for_event(&mut events_rx, &slack_sid, EventKind::TurnCompleted).await;
    assert!(
        slack_turn.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("Hello from Slack")
    );
    assert_eq!(slack_state.lock().await.stream_finishes.len(), 1);

    // 6. AskUserQuestion & Blocking Hook `/interact` routed to Slack session
    let http_ask = http.clone();
    let base_ask = base_url.clone();
    let sid_ask = slack_sid.as_str().to_owned();
    let ask_task = tokio::spawn(async move {
        mcp_call(
            &http_ask,
            &base_ask,
            "spindle_ask_user",
            json!({
                "session_id": sid_ask,
                "title": "Pick deploy target",
                "prompt": "Which environment?",
                "options": [
                    { "id": "staging", "label": "Staging" },
                    { "id": "prod", "label": "Production" }
                ],
                "allow_free_text": true,
                "timeout_secs": 15
            }),
        )
        .await
    });
    let q_ev = wait_for_event(&mut events_rx, &slack_sid, EventKind::QuestionAsked).await;
    let question_id = q_ev.payload["question_id"].as_str().unwrap().to_owned();
    assert_eq!(slack_state.lock().await.question_cards.len(), 1);
    slack_state
        .lock()
        .await
        .inbound_tx
        .clone()
        .unwrap()
        .send(InboundImEvent::QuestionAnswered {
            platform: ImPlatform::Slack,
            session_id: slack_sid.clone(),
            question_id: question_id.into(),
            selected_option_ids: vec!["staging".into()],
            free_text: Some("canary 10%".into()),
            cancelled: false,
            operator: Actor {
                kind: ActorKind::Human,
                id: "U_LEO".into(),
                name: "Leo".into(),
            },
        })
        .unwrap();
    let answer = ask_task.await.unwrap();
    assert_eq!(answer["selected_option_ids"], json!(["staging"]));
    assert_eq!(answer["free_text"], json!("canary 10%"));

    // Blocking Hook `/interact` approval routed to Slack
    let http_hook = http.clone();
    let base_hook = base_url.clone();
    let sid_hook = slack_sid.as_str().to_owned();
    let hook_task = tokio::spawn(async move {
        http_hook
            .post(format!(
                "{base_hook}/api/v1/internal/hooks/{sid_hook}/interact"
            ))
            .json(&json!({
                "type": "approval",
                "title": "Run migration",
                "summary": "Execute schema check",
                "details": "pnpm db:migrate --dry-run"
            }))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()
    });
    let appr_ev = wait_for_event(&mut events_rx, &slack_sid, EventKind::ApprovalRequested).await;
    let approval_id = appr_ev.payload["approval_id"].as_str().unwrap().to_owned();
    slack_state
        .lock()
        .await
        .inbound_tx
        .clone()
        .unwrap()
        .send(InboundImEvent::ApprovalAction {
            platform: ImPlatform::Slack,
            session_id: slack_sid.clone(),
            approval_id: approval_id.into(),
            option_id: "allow".into(),
            operator: Actor {
                kind: ActorKind::Human,
                id: "U_LEO".into(),
                name: "Leo".into(),
            },
        })
        .unwrap();
    let hook_resp = hook_task.await.unwrap();
    assert_eq!(hook_resp["decision"]["option_id"], json!("allow"));

    // 7. Daemon Restart Self-Healing: simulate daemon restart WITHOUT closing sessions!
    server.abort();
    drop(gateway);

    let store_restarted = Arc::new(SqliteStore::open(&db_path).expect("reopen sqlite"));
    let (feishu_im2, _) =
        MockImTransport::for_platform(ImPlatform::Feishu, "bot_feishu_1", "worker");
    let (slack_im2, _) = MockImTransport::for_platform(ImPlatform::Slack, "U_SLACK_BOT", "worker");
    let gateway2 = SpindleGateway::new_multi(
        store_restarted.clone(),
        vec![feishu_im2, slack_im2],
        Some(ImPlatform::Feishu),
        vec![Arc::new(AcpRuntime::new())],
        GatewayConfig {
            agents,
            ..GatewayConfig::default()
        },
    )
    .expect("restarted gateway");
    let report = gateway2.reconcile_on_startup().await.expect("reconcile");
    assert_eq!(report.reattached, 0);
    assert_eq!(
        report.closed, 2,
        "dead ACP sessions must be closed on daemon restart"
    );
    assert!(
        gateway2
            .list_sessions(false)
            .await
            .expect("list active")
            .is_empty()
    );

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn stdio_jsonrpc_custom_im_plugin_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-plugin-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).expect("create temp dir");
    let acp_script = write_fake_acp_agent(&tmp);
    let plugin_script = tmp.join("mock_telegram_plugin.py");
    std::fs::write(
        &plugin_script,
        r#"#!/usr/bin/env python3
import json, sys

seq = 0
def emit(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    method = req.get("method")
    params = req.get("params") or {}
    if method == "bot_identity":
        emit({"jsonrpc": "2.0", "id": rid, "result": {"platform": "telegram", "bot_id": "tg_bot_1", "bot_name": "worker"}})
    elif method == "start_inbound":
        emit({"jsonrpc": "2.0", "id": rid, "result": {}})
    elif method == "create_thread":
        seq += 1
        emit({"jsonrpc": "2.0", "id": rid, "result": {
            "platform": "telegram",
            "chat_id": "tg_chat_42",
            "thread_id": f"tg_thr_{seq}",
            "root_message_id": f"tg_root_{seq}",
            "thread_url": "https://t.me/c/42/1",
            "p2p_entry_message_id": None,
        }})
    elif method in ("post_in_thread", "start_stream_card", "post_approval_card", "post_question_card", "post_status_note"):
        seq += 1
        emit({"jsonrpc": "2.0", "id": rid, "result": {"message_id": f"tg_msg_{seq}"}})
    elif method in ("stream_update", "stream_finish", "update_approval_card", "update_question_card"):
        emit({"jsonrpc": "2.0", "id": rid, "result": {}})
        if method == "stream_finish" and "ping-plugin" in (params.get("markdown") or ""):
            emit({
                "jsonrpc": "2.0",
                "method": "inbound_event",
                "params": {
                    "type": "thread_message",
                    "platform": "telegram",
                    "chat_id": "tg_chat_42",
                    "root_message_id": "tg_root_1",
                    "thread_id": "tg_thr_1",
                    "message_id": "tg_user_1",
                    "sender": {"kind": "human", "id": "tg_u1", "name": "Leo"},
                    "text": "@worker followup-from-telegram",
                    "mentions": [{"id": "tg_bot_1", "name": "worker"}],
                    "attachments": [],
                },
            })
    else:
        emit({"jsonrpc": "2.0", "id": rid, "error": {"code": -32601, "message": "method not found"}})
"#,
    )
    .expect("write plugin script");

    let platform: ImPlatform = "telegram".parse().expect("parse custom platform");
    let plugin_im: Arc<dyn ImTransport> = Arc::new(
        PluginImTransport::new(ImPluginConfig {
            platform: platform.clone(),
            command: "python3".into(),
            args: vec![plugin_script.to_string_lossy().into_owned()],
            env: BTreeMap::new(),
        })
        .expect("init plugin transport"),
    );

    let store = Arc::new(SqliteStore::open(tmp.join("spindle.db")).expect("open sqlite"));
    let gateway = SpindleGateway::new_multi(
        store,
        vec![plugin_im],
        Some(platform.clone()),
        vec![Arc::new(AcpRuntime::new())],
        GatewayConfig {
            default_agent_command: "python3".into(),
            default_agent_args: vec![acp_script.to_string_lossy().into_owned()],
            ..GatewayConfig::default()
        },
    )
    .expect("init gateway");
    gateway.start().await.expect("start gateway");

    let mut events_rx = gateway.subscribe_events();
    let session = gateway
        .spawn_session(spindle_gateway::SpawnRequest {
            platform: Some(platform.clone()),
            node: None,
            agent: None,
            title: Some("Telegram Plugin E2E".into()),
            target: Some(ThreadTarget::Group {
                chat_id: "tg_chat_42".into(),
            }),
            cwd: tmp.to_string_lossy().into_owned(),
            runtime: Some("acp".into()),
            attach_ref: None,
            enable_hooks: None,
            command: None,
            args: None,
            extra_args: Vec::new(),
            env: BTreeMap::new(),
            model: None,
            prompt: Some("ping-plugin".into()),
            watch_events: Vec::new(),
            notify_mentions: Vec::new(),
            initiated_by: None,
            metadata: Value::Null,
        })
        .await
        .expect("spawn on custom plugin platform");
    assert_eq!(session.thread.platform, platform);

    // Wait for both the initial turn and the inbound follow-up turn triggered by the plugin.
    let mut turns_done = 0usize;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while turns_done < 2 {
        let ev = tokio::time::timeout_at(deadline, events_rx.recv())
            .await
            .expect("timed out waiting for plugin turns")
            .expect("event channel closed");
        if ev.session_id == session.id && ev.kind == EventKind::TurnCompleted {
            turns_done += 1;
        }
    }

    let entries = gateway
        .get_context(spindle_gateway::ContextQuery {
            session_id: session.id.clone(),
            after_entry_id: None,
            kinds: Vec::new(),
            limit: None,
        })
        .await
        .expect("read context");
    assert!(
        entries
            .iter()
            .any(|e| e.text.contains("followup-from-telegram")),
        "inbound plugin message should be recorded and processed"
    );

    gateway
        .close_session(spindle_gateway::CloseRequest {
            session_id: session.id.clone(),
            summary: Some("done".into()),
        })
        .await
        .expect("close session");
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn wait_notify_context_filter_reload_and_error_detail_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-ux-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).expect("create temp dir");
    let acp_script = write_fake_acp_agent(&tmp);

    let store = Arc::new(SqliteStore::open(tmp.join("spindle.db")).expect("open sqlite"));
    let (im, im_state) = MockImTransport::new();
    let gateway = SpindleGateway::new(
        store,
        im,
        vec![Arc::new(AcpRuntime::new())],
        GatewayConfig::default(),
    );

    let reloaded_cfg = GatewayConfig {
        agents: BTreeMap::from([(
            "hot-agent".into(),
            AgentPreset {
                runtime: "acp".into(),
                command: "python3".into(),
                args: vec![acp_script.to_string_lossy().into_owned()],
                env: BTreeMap::new(),
                model: None,
                hooks: false,
            },
        )]),
        default_agent: Some("hot-agent".into()),
        ..GatewayConfig::default()
    };
    gateway.set_config_reloader(Arc::new(move |force| {
        if force {
            Ok(Some(reloaded_cfg.clone()))
        } else {
            Ok(None)
        }
    }));
    gateway.start().await.expect("start gateway");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind test server");
    let addr = listener.local_addr().expect("local addr");
    let base_url = format!("http://{addr}");
    let router = build_router(gateway.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let client = reqwest::Client::new();

    // 1. Missing binary surfaces real error + code and creates zero orphan IM threads.
    let err_resp = client
        .post(format!("{base_url}/api/v1/sessions"))
        .json(&json!({
            "cwd": tmp.to_string_lossy(),
            "target": {"kind": "group", "chat_id": "oc_ux"},
            "runtime": "acp",
            "command": "spindle-definitely-missing-binary-xyz"
        }))
        .send()
        .await
        .expect("http spawn missing binary");
    assert_eq!(err_resp.status(), reqwest::StatusCode::BAD_GATEWAY);
    let err_body: Value = err_resp.json().await.expect("error json");
    assert_eq!(err_body["code"], "runtime_error");
    assert!(
        err_body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("spindle-definitely-missing-binary-xyz"),
        "expected command name in error, got: {err_body}"
    );
    assert_eq!(
        im_state.lock().await.threads_created,
        0,
        "runtime spawn failure must not leave orphan IM threads"
    );

    // 2. Hot reload adds `hot-agent` preset without restarting daemon.
    let reloaded: Value = client
        .post(format!("{base_url}/api/v1/reload"))
        .send()
        .await
        .expect("reload request")
        .json()
        .await
        .expect("reload json");
    assert_eq!(reloaded["default_agent"], "hot-agent");
    assert!(reloaded["agents"]["hot-agent"].is_object());

    // 3. Spawn using reloaded preset with notify_mentions + watch_events, then wait via HTTP & MCP.
    let spawned: Value = client
        .post(format!("{base_url}/api/v1/sessions"))
        .json(&json!({
            "agent": "hot-agent",
            "cwd": tmp.to_string_lossy(),
            "target": {"kind": "group", "chat_id": "oc_ux"},
            "prompt": "diagnose latency",
            "watch_events": ["turn_completed"],
            "notify_mentions": [{"id": "ou_host_dora", "name": "Dora"}]
        }))
        .send()
        .await
        .expect("spawn reloaded preset")
        .json()
        .await
        .expect("spawn json");
    let sid = spawned["id"].as_str().expect("session id").to_owned();

    let wait_http: Value = client
        .get(format!("{base_url}/api/v1/sessions/{sid}/wait"))
        .query(&[("after_seq", "0"), ("timeout_secs", "10")])
        .send()
        .await
        .expect("http wait")
        .json()
        .await
        .expect("wait json");
    assert_eq!(wait_http["timed_out"], false);
    assert_eq!(wait_http["event"]["kind"], "turn_completed");
    assert!(
        wait_http["last_worker_message"]
            .as_str()
            .unwrap_or_default()
            .contains("diagnose latency")
    );

    let wait_mcp = mcp_call(
        &client,
        &base_url,
        "spindle_wait",
        json!({"session_id": sid, "after_seq": 0, "timeout_secs": 5}),
    )
    .await;
    assert_eq!(wait_mcp["event"]["kind"], "turn_completed");

    // 4. Watcher mention was posted into the IM thread on TurnCompleted.
    {
        let guard = im_state.lock().await;
        assert!(
            guard
                .thread_posts
                .iter()
                .any(|(_, msg)| { msg.mentions.iter().any(|m| m.id == "ou_host_dora") }),
            "expected watcher @mention post on turn completion"
        );
    }

    // 5. Context filtering omits tool_call noise when kinds=message.
    let all_ctx: Vec<Value> = client
        .get(format!("{base_url}/api/v1/sessions/{sid}/context"))
        .send()
        .await
        .expect("all context")
        .json()
        .await
        .expect("all context json");
    assert!(all_ctx.iter().any(|e| e["kind"] == "tool_call"));

    let msg_ctx: Vec<Value> = client
        .get(format!("{base_url}/api/v1/sessions/{sid}/context"))
        .query(&[("kinds", "message")])
        .send()
        .await
        .expect("message context")
        .json()
        .await
        .expect("message context json");
    assert!(!msg_ctx.is_empty());
    assert!(msg_ctx.iter().all(|e| e["kind"] == "message"));

    let _ = std::fs::remove_dir_all(&tmp);
}
