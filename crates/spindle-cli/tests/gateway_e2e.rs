use async_trait::async_trait;
use serde_json::{Value, json};
use spindle_acp::AcpRuntime;
use spindle_core::{
    Actor, ActorKind, AgentPreset, ApprovalCardSpec, BotIdentity, CreateThreadRequest, EventKind,
    ImPlatform, ImPluginConfig, ImTransport, InboundImEvent, Mention, OutboundMessage, SessionId,
    SpindleEvent, SpindleResult, StreamCardHandle, ThreadRef, ThreadTarget,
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
    dedicated_groups_created: usize,
    p2p_entries: Vec<String>,
    thread_posts: Vec<(String, OutboundMessage)>,
    stream_updates: Vec<String>,
    stream_finishes: Vec<(String, String, String)>,
    approval_cards: Vec<(String, ApprovalCardSpec)>,
    approval_resolutions: Vec<(String, String)>,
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
        let state = Arc::new(Mutex::new(MockImState::default()));
        let transport = Arc::new(Self {
            bot: BotIdentity {
                platform: ImPlatform::Mock,
                bot_id: "bot_worker_001".into(),
                bot_name: "SpindleWorker".into(),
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

    async fn update_markdown(&self, markdown: &str) -> SpindleResult<()> {
        self.state
            .lock()
            .await
            .stream_updates
            .push(markdown.to_owned());
        Ok(())
    }

    async fn finish(&self, title: &str, markdown: &str, status_tag: &str) -> SpindleResult<()> {
        self.state.lock().await.stream_finishes.push((
            title.to_owned(),
            markdown.to_owned(),
            status_tag.to_owned(),
        ));
        Ok(())
    }
}

#[async_trait]
impl ImTransport for MockImTransport {
    fn platform(&self) -> ImPlatform {
        ImPlatform::Mock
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
        Ok(ThreadRef {
            platform: ImPlatform::Mock,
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
    let gateway = SpindleGateway::new(store, runtime, im, GatewayConfig::default());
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
async fn presets_interrupt_ask_user_hook_interact_and_js_plugin_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-plugin-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let acp_script = write_fake_acp_agent(&tmp);

    // Reserve a free loopback port for the example JS IM plugin HTTP harness.
    let plugin_port = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        probe.local_addr().unwrap().port()
    };
    let plugin_script =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../sdk/js/examples/http-im-plugin.mjs");
    let mut plugin_env = BTreeMap::new();
    plugin_env.insert("SPINDLE_PLUGIN_HTTP_PORT".into(), plugin_port.to_string());

    let im = Arc::new(
        PluginImTransport::new(ImPluginConfig {
            command: "node".into(),
            args: vec![plugin_script.to_string_lossy().into_owned()],
            env: plugin_env,
            platform: Some(ImPlatform::Plugin),
        })
        .expect("plugin transport"),
    );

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

    let store = Arc::new(SqliteStore::open(tmp.join("spindle.db")).expect("open sqlite"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let gateway = SpindleGateway::new(
        store,
        Arc::new(AcpRuntime::new()),
        im,
        GatewayConfig {
            agents,
            default_agent: Some("demo".into()),
            default_target: Some(ThreadTarget::Group {
                chat_id: "plugin_chat_1".into(),
            }),
            hook_base_url: Some(base_url.clone()),
            ..GatewayConfig::default()
        },
    );
    gateway.start().await.expect("start gateway with JS plugin");
    let mut events_rx = gateway.subscribe_events();
    let router = build_router(gateway.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let http = reqwest::Client::new();
    let plugin_base = format!("http://127.0.0.1:{plugin_port}");

    // 1. Verify spindle_agents exposes configured presets
    let listed = mcp_call(&http, &base_url, "spindle_agents", json!({})).await;
    assert_eq!(listed["default_agent"], json!("demo"));
    assert_eq!(listed["agents"]["demo"]["runtime"], json!("acp"));

    // 2. Spawn using ONLY preset name + cwd (title & target auto-resolved!)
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
    assert_eq!(spawned["thread"]["chat_id"], json!("plugin_chat_1"));
    assert!(!spawned["title"].as_str().unwrap_or("").is_empty());

    // Wait until turn enters Working state
    let working = wait_for_event(&mut events_rx, &session_id, EventKind::StateChanged).await;
    assert_eq!(working.payload["state"], json!("working"));

    // 3. Interrupt the running turn with a new prompt (`interrupt: true`)
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_post",
        json!({
            "session_id": session_id.as_str(),
            "text": "REDIRECTED-AFTER-INTERRUPT",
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

    // 4. AskUserQuestion via MCP -> JS IM plugin renders question -> inbound answer unblocks MCP!
    let http_ask = http.clone();
    let base_ask = base_url.clone();
    let sid_ask = session_id.as_str().to_owned();
    let ask_task = tokio::spawn(async move {
        mcp_call(
            &http_ask,
            &base_ask,
            "spindle_ask_user",
            json!({
                "session_id": sid_ask,
                "title": "Pick deploy target",
                "prompt": "Which environment should we deploy to?",
                "options": [
                    { "id": "staging", "label": "Staging", "description": "Safe pre-prod" },
                    { "id": "prod", "label": "Production" }
                ],
                "allow_free_text": true,
                "timeout_secs": 15
            }),
        )
        .await
    });

    let q_ev = wait_for_event(&mut events_rx, &session_id, EventKind::QuestionAsked).await;
    let question_id = q_ev.payload["question_id"].as_str().unwrap().to_owned();

    // Push QuestionAnswered inbound event into the real Node JS IM plugin!
    let inbound_resp = http
        .post(format!("{plugin_base}/inbound"))
        .json(&json!({
            "type": "question_answered",
            "platform": "plugin",
            "session_id": session_id.as_str(),
            "question_id": question_id,
            "selected_option_ids": ["staging"],
            "free_text": "canary 10%",
            "cancelled": false,
            "operator": { "kind": "human", "id": "u_plugin_1", "name": "Leo" }
        }))
        .send()
        .await
        .expect("plugin inbound question answer");
    assert_eq!(inbound_resp.status().as_u16(), 202);

    let answer = ask_task.await.expect("ask task join");
    assert_eq!(answer["selected_option_ids"], json!(["staging"]));
    assert_eq!(answer["free_text"], json!("canary 10%"));
    assert_eq!(answer["cancelled"], json!(false));

    // 5. Bidirectional blocking Hook `/api/v1/internal/hooks/{id}/interact` (Approval)
    let http_hook = http.clone();
    let base_hook = base_url.clone();
    let sid_hook = session_id.as_str().to_owned();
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
            .expect("interact hook request")
            .json::<Value>()
            .await
            .expect("interact hook json")
    });

    let appr_ev = wait_for_event(&mut events_rx, &session_id, EventKind::ApprovalRequested).await;
    let approval_id = appr_ev.payload["approval_id"].as_str().unwrap().to_owned();

    let inbound_appr = http
        .post(format!("{plugin_base}/inbound"))
        .json(&json!({
            "type": "approval_action",
            "platform": "plugin",
            "session_id": session_id.as_str(),
            "approval_id": approval_id,
            "option_id": "allow",
            "operator": { "kind": "human", "id": "u_plugin_1", "name": "Leo" }
        }))
        .send()
        .await
        .expect("plugin inbound approval");
    assert_eq!(inbound_appr.status().as_u16(), 202);

    let hook_resp = hook_task.await.expect("hook interact join");
    assert_eq!(hook_resp["type"], json!("approval"));
    assert_eq!(hook_resp["decision"]["option_id"], json!("allow"));
    assert_eq!(hook_resp["decision"]["cancelled"], json!(false));

    // Verify JS plugin recorded threads, question card update, and structured approval card details
    let plugin_state: Value = http
        .get(format!("{plugin_base}/state"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(plugin_state["threads"].as_array().unwrap().len(), 1);
    assert_eq!(plugin_state["questions"].as_array().unwrap().len(), 1);
    assert_eq!(
        plugin_state["approvals"][0]["spec"]["details"],
        json!("pnpm db:migrate --dry-run")
    );

    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    server.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}
