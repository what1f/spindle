use async_trait::async_trait;
use serde_json::{Value, json};
use spindle_core::{
    ActorKind, AgentRuntime, ApprovalCardSpec, BotIdentity, ContextEntryKind, CreateThreadRequest,
    EventKind, ImPlatform, ImTransport, InboundImEvent, OutboundMessage, SessionId, SpindleEvent,
    SpindleResult, StreamCardHandle, StreamTurn, ThreadRef, ThreadTarget,
};
use spindle_gateway::{GatewayConfig, SpindleGateway, build_router};
use spindle_herdr::HerdrRuntime;
use spindle_rex::RexRuntime;
use spindle_store::SqliteStore;
use std::collections::HashMap;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, mpsc};
use uuid::Uuid;

#[derive(Default)]
struct FakeImState {
    next_id: u64,
    approval_cards: Vec<(String, ApprovalCardSpec)>,
    stream_finishes: Vec<(String, String, String)>,
}

impl FakeImState {
    fn next_id(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        format!("{prefix}_{}", self.next_id)
    }
}

struct FakeIm {
    state: Arc<Mutex<FakeImState>>,
}

impl FakeIm {
    fn new() -> (Arc<Self>, Arc<Mutex<FakeImState>>) {
        let state = Arc::new(Mutex::new(FakeImState::default()));
        (
            Arc::new(Self {
                state: state.clone(),
            }),
            state,
        )
    }
}

struct FakeCard {
    id: String,
    state: Arc<Mutex<FakeImState>>,
}

#[async_trait]
impl StreamCardHandle for FakeCard {
    fn message_id(&self) -> &str {
        &self.id
    }

    async fn update(&self, _turn: &StreamTurn) -> SpindleResult<()> {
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
impl ImTransport for FakeIm {
    fn platform(&self) -> ImPlatform {
        ImPlatform::Mock
    }

    async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        Ok(BotIdentity {
            platform: ImPlatform::Mock,
            bot_id: "bot_worker".into(),
            bot_name: "SpindleWorker".into(),
        })
    }

    async fn start_inbound(&self, _tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()> {
        Ok(())
    }

    async fn create_thread(&self, req: CreateThreadRequest) -> SpindleResult<ThreadRef> {
        let mut s = self.state.lock().await;
        let chat_id = match req.target {
            ThreadTarget::Group { chat_id } => chat_id,
            ThreadTarget::DirectUser { owner_open_id, .. } => format!("topic_{owner_open_id}"),
        };
        let root_message_id = s.next_id("root");
        Ok(ThreadRef {
            platform: ImPlatform::Mock,
            chat_id,
            thread_id: format!("thr_{root_message_id}"),
            root_message_id,
            thread_url: None,
            p2p_entry_message_id: None,
        })
    }

    async fn post_in_thread(
        &self,
        _thread: &ThreadRef,
        _msg: OutboundMessage,
    ) -> SpindleResult<String> {
        Ok(self.state.lock().await.next_id("post"))
    }

    async fn start_stream_card(
        &self,
        _thread: &ThreadRef,
        _title: &str,
        _initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>> {
        let id = self.state.lock().await.next_id("card");
        Ok(Box::new(FakeCard {
            id,
            state: self.state.clone(),
        }))
    }

    async fn post_approval_card(
        &self,
        _thread: &ThreadRef,
        spec: ApprovalCardSpec,
    ) -> SpindleResult<String> {
        let mut s = self.state.lock().await;
        let id = s.next_id("approval");
        s.approval_cards.push((id.clone(), spec));
        Ok(id)
    }

    async fn update_approval_card(
        &self,
        _thread: &ThreadRef,
        _message_id: &str,
        _title: &str,
        _resolved_markdown: &str,
    ) -> SpindleResult<()> {
        Ok(())
    }

    async fn post_status_note(
        &self,
        _thread: &ThreadRef,
        _title: &str,
        _body: &str,
    ) -> SpindleResult<String> {
        Ok(self.state.lock().await.next_id("note"))
    }
}

fn write_osc_agent_script(dir: &Path) -> std::path::PathBuf {
    let script = dir.join("osc_agent.py");
    let body = r#"import base64, json, os, sys, urllib.request

def osc(payload):
    sys.stdout.write(f"\x1b]7501;{payload}\x07")
    sys.stdout.flush()

def post_hook(event):
    url = os.environ.get("SPINDLE_HOOK_URL")
    if not url:
        return
    req = urllib.request.Request(
        url,
        data=json.dumps(event).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=3):
        pass

print("OSC-AGENT-READY", flush=True)
osc("state=idle")

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    if line == "EXIT":
        break
    osc("state=working")
    if "APPROVE" in line:
        msg_b64 = base64.b64encode(b"Allow write to /tmp/test?").decode("ascii")
        print("Waiting for approval (y/n):", flush=True)
        osc(f"state=blocked:kind=permission:msg={msg_b64}")
        ans = sys.stdin.readline().strip().lower()
        osc("state=working")
        if ans == "y":
            print("APPROVED-RESULT-OK", flush=True)
        else:
            print(f"DENIED-RESULT:{ans}", flush=True)
        osc("state=done")
    elif "HOOK_DEMO" in line:
        post_hook({
            "type": "session_bound",
            "agent_kind": "demo",
            "agent_session_id": "demo-1",
            "transcript_path": None,
        })
        post_hook({
            "type": "tool_call",
            "tool_call_id": "tc_hook_1",
            "title": "Read Cargo.toml",
            "status": "completed",
            "summary": "Read workspace manifest",
        })
        post_hook({
            "type": "assistant_message",
            "text": "HOOK-ENRICHED-FINAL-REPLY",
        })
        print("NOISY-RAW-SCREEN-TEXT", flush=True)
        osc("state=done")
    else:
        print(f"ECHO-OK:{line}", flush=True)
        osc("state=done")
"#;
    std::fs::write(&script, body).expect("write osc_agent.py");
    script
}

async fn mcp_call(http: &reqwest::Client, base_url: &str, name: &str, arguments: Value) -> Value {
    let resp: Value = http
        .post(format!("{base_url}/mcp"))
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": name, "arguments": arguments }
        }))
        .send()
        .await
        .expect("mcp request")
        .json()
        .await
        .expect("mcp json");
    assert!(resp.get("error").is_none(), "MCP error: {resp}");
    let result = &resp["result"];
    assert_eq!(result["isError"], Value::Bool(false), "tool error: {resp}");
    let text = result["content"][0]["text"].as_str().expect("tool text");
    serde_json::from_str(text).expect("tool json")
}

async fn wait_event<F>(
    rx: &mut tokio::sync::broadcast::Receiver<SpindleEvent>,
    timeout_secs: u64,
    label: &str,
    mut pred: F,
) -> SpindleEvent
where
    F: FnMut(&SpindleEvent) -> bool,
{
    tokio::time::timeout(Duration::from_secs(timeout_secs), async {
        loop {
            let ev = rx.recv().await.expect("broadcast open");
            if pred(&ev) {
                return ev;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
}

async fn start_gateway(
    db_path: &Path,
    default_runtime: &str,
    runtimes: HashMap<String, Arc<dyn AgentRuntime>>,
) -> (
    Arc<SpindleGateway>,
    Arc<Mutex<FakeImState>>,
    String,
    tokio::task::JoinHandle<()>,
) {
    let store = Arc::new(SqliteStore::open(db_path).expect("open sqlite"));
    let (im, im_state) = FakeIm::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let gateway = SpindleGateway::with_runtimes(
        store,
        default_runtime,
        runtimes,
        im,
        GatewayConfig {
            hook_base_url: Some(base_url.clone()),
            ..GatewayConfig::default()
        },
    );
    gateway.start().await.expect("start gateway");
    let router = build_router(gateway.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (gateway, im_state, base_url, server)
}

#[tokio::test]
#[ignore = "requires local hc (herdr-core) server running"]
async fn herdr_zero_hook_osc_approval_and_attach_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-herdr-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let script = write_osc_agent_script(&tmp);

    let mut runtimes: HashMap<String, Arc<dyn AgentRuntime>> = HashMap::new();
    runtimes.insert("herdr".into(), Arc::new(HerdrRuntime::new()));

    let (gateway, im_state, base_url, server) =
        start_gateway(&tmp.join("db.sqlite"), "herdr", runtimes).await;
    let mut events = gateway.subscribe_events();
    let http = reqwest::Client::new();

    // 1. Spawn owned herdr session with ZERO hooks (enable_hooks: false)
    let spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Herdr Zero-Hook E2E",
            "target": { "kind": "group", "chat_id": "oc_herdr_e2e" },
            "cwd": tmp.to_str().unwrap(),
            "runtime": "herdr",
            "enable_hooks": false,
            "command": "python3",
            "args": ["-u", script.to_str().unwrap()],
            "prompt": "APPROVE please"
        }),
    )
    .await;
    let session_id = SessionId(spawned["id"].as_str().unwrap().to_owned());
    let hc_addr = spawned["metadata"]["address"]
        .as_str()
        .expect("herdr metadata.address")
        .to_owned();
    assert_eq!(spawned["metadata"]["hooks_enabled"], Value::Bool(false));
    assert_eq!(spawned["metadata"]["attached"], Value::Bool(false));

    // Wait for OSC 7501 blocked -> ApprovalRequested
    let approval_ev = wait_event(&mut events, 20, "herdr approval_requested", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::ApprovalRequested
    })
    .await;
    let approval_id = approval_ev.payload["approval_id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(!im_state.lock().await.approval_cards.is_empty());

    // Resolve approval via MCP using clean semantic option ("allow" auto-maps to y+enter for y/n prompt)
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_approve",
        json!({
            "session_id": session_id.as_str(),
            "approval_id": approval_id,
            "option_id": "allow"
        }),
    )
    .await;

    let turn1 = wait_event(&mut events, 20, "herdr turn 1 completed", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    let t1_text = turn1.payload["final_text"].as_str().unwrap_or("");
    assert!(
        t1_text.contains("APPROVED-RESULT-OK"),
        "expected APPROVED-RESULT-OK, got: {t1_text}"
    );

    // 2. Multi-turn follow-up via spindle_post
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_post",
        json!({
            "session_id": session_id.as_str(),
            "text": "SECOND-TURN-HERDR",
            "mention_worker": true
        }),
    )
    .await;
    let turn2 = wait_event(&mut events, 20, "herdr turn 2 completed", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    assert!(
        turn2.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("ECHO-OK:SECOND-TURN-HERDR")
    );

    // Close owned session -> terminal must be removed
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    let still_there = Command::new("hc")
        .args(["get", "--json", "--", &hc_addr])
        .output()
        .expect("hc get");
    assert!(
        !still_there.status.success(),
        "owned hc terminal {hc_addr} should be removed on close"
    );

    // 3. Attach to an independently started hc terminal -> close must NOT kill it
    let pre = Command::new("hc")
        .args([
            "run",
            "--bg",
            "--json",
            "--no-parent",
            "--no-notify",
            "--cwd",
            tmp.to_str().unwrap(),
            "--",
            "python3",
            "-u",
            script.to_str().unwrap(),
        ])
        .output()
        .expect("hc run external");
    assert!(pre.status.success(), "hc run failed");
    let pre_json: Value = serde_json::from_slice(&pre.stdout).unwrap();
    let ext_addr = pre_json["address"].as_str().unwrap().to_owned();

    let attached = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Herdr Attach E2E",
            "target": { "kind": "group", "chat_id": "oc_herdr_attach" },
            "cwd": tmp.to_str().unwrap(),
            "runtime": "herdr",
            "attach_ref": ext_addr,
            "prompt": "ATTACHED-TURN-HERDR"
        }),
    )
    .await;
    let attach_sid = SessionId(attached["id"].as_str().unwrap().to_owned());
    assert_eq!(attached["metadata"]["attached"], Value::Bool(true));

    let attach_turn = wait_event(&mut events, 20, "herdr attached turn", |ev| {
        ev.session_id == attach_sid && ev.kind == EventKind::TurnCompleted
    })
    .await;
    assert!(
        attach_turn.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("ECHO-OK:ATTACHED-TURN-HERDR")
    );

    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": attach_sid.as_str() }),
    )
    .await;

    // External terminal must still be live after detach/close
    let after = Command::new("hc")
        .args(["get", "--json", "--", &ext_addr])
        .output()
        .expect("hc get attached");
    assert!(
        after.status.success(),
        "attached hc terminal must remain live after close"
    );
    let after_json: Value = serde_json::from_slice(&after.stdout).unwrap();
    assert_eq!(after_json["state"], "live");

    // Clean up external test terminal
    let _ = Command::new("hc").args(["kill", "--", &ext_addr]).output();
    let _ = Command::new("hc").args(["rm", "--", &ext_addr]).output();

    server.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
#[ignore = "requires local rex server running"]
async fn rex_zero_hook_osc_approval_and_attach_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-rex-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let script = write_osc_agent_script(&tmp);
    let rex_session_name = format!("spindle-e2e-{}", &Uuid::new_v4().simple().to_string()[..8]);

    // Create isolated temporary rex session so user's REX_SESSION is untouched
    let created = Command::new("rex")
        .args([
            "new",
            &rex_session_name,
            "-c",
            tmp.to_str().unwrap(),
            "--window",
            "shell",
            "--json",
        ])
        .output()
        .expect("rex new");
    assert!(created.status.success(), "rex new failed");
    let created_json: Value = serde_json::from_slice(&created.stdout).unwrap();
    let rex_session_id = created_json["session_id"].as_str().unwrap().to_owned();

    let mut runtimes: HashMap<String, Arc<dyn AgentRuntime>> = HashMap::new();
    runtimes.insert(
        "rex".into(),
        Arc::new(RexRuntime::new().with_default_session(&rex_session_id)),
    );

    let (gateway, _im_state, base_url, server) =
        start_gateway(&tmp.join("db.sqlite"), "rex", runtimes).await;
    let mut events = gateway.subscribe_events();
    let http = reqwest::Client::new();

    // 1. Spawn owned rex session with ZERO hooks
    let spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Rex Zero-Hook E2E",
            "target": { "kind": "group", "chat_id": "oc_rex_e2e" },
            "cwd": tmp.to_str().unwrap(),
            "runtime": "rex",
            "enable_hooks": false,
            "command": "python3",
            "args": ["-u", script.to_str().unwrap()],
            "prompt": "APPROVE please"
        }),
    )
    .await;
    let session_id = SessionId(spawned["id"].as_str().unwrap().to_owned());
    let block_id = spawned["metadata"]["block_id"]
        .as_str()
        .expect("rex metadata.block_id")
        .to_owned();
    assert_eq!(spawned["metadata"]["hooks_enabled"], Value::Bool(false));
    assert_eq!(spawned["metadata"]["attached"], Value::Bool(false));

    let approval_ev = wait_event(&mut events, 20, "rex approval_requested", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::ApprovalRequested
    })
    .await;
    let approval_id = approval_ev.payload["approval_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_approve",
        json!({
            "session_id": session_id.as_str(),
            "approval_id": approval_id,
            "option_id": "allow"
        }),
    )
    .await;

    let turn1 = wait_event(&mut events, 20, "rex turn 1 completed", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    let t1_text = turn1.payload["final_text"].as_str().unwrap_or("");
    assert!(
        t1_text.contains("APPROVED-RESULT-OK"),
        "expected APPROVED-RESULT-OK, got: {t1_text}"
    );

    // 2. Follow-up turn via spindle_post
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_post",
        json!({
            "session_id": session_id.as_str(),
            "text": "SECOND-TURN-REX",
            "mention_worker": true
        }),
    )
    .await;
    let turn2 = wait_event(&mut events, 20, "rex turn 2 completed", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    assert!(
        turn2.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("ECHO-OK:SECOND-TURN-REX")
    );

    // Close owned rex session -> block must be closed
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    let inspect_owned = Command::new("rex")
        .args([
            "block",
            "inspect",
            "-s",
            &rex_session_id,
            &block_id,
            "--json",
        ])
        .output()
        .expect("rex inspect owned");
    assert!(
        !inspect_owned.status.success(),
        "owned rex block should be closed"
    );

    // 3. Attach to an independently opened rex block -> close must NOT kill it
    let win = Command::new("rex")
        .args([
            "window",
            "new",
            "-s",
            &rex_session_id,
            "external-agent",
            "-c",
            tmp.to_str().unwrap(),
            "--focus=false",
            "--json",
            "--",
            "python3",
            "-u",
            script.to_str().unwrap(),
        ])
        .output()
        .expect("rex window new");
    assert!(win.status.success(), "rex window new failed");
    let win_json: Value = serde_json::from_slice(&win.stdout).unwrap();
    let ext_block = win_json["block_ids"][0].as_str().unwrap().to_owned();
    let attach_ref = format!("{rex_session_id}|{ext_block}");

    let attached = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Rex Attach E2E",
            "target": { "kind": "group", "chat_id": "oc_rex_attach" },
            "cwd": tmp.to_str().unwrap(),
            "runtime": "rex",
            "attach_ref": attach_ref,
            "prompt": "ATTACHED-TURN-REX"
        }),
    )
    .await;
    let attach_sid = SessionId(attached["id"].as_str().unwrap().to_owned());
    assert_eq!(attached["metadata"]["attached"], Value::Bool(true));

    let attach_turn = wait_event(&mut events, 20, "rex attached turn", |ev| {
        ev.session_id == attach_sid && ev.kind == EventKind::TurnCompleted
    })
    .await;
    assert!(
        attach_turn.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("ECHO-OK:ATTACHED-TURN-REX")
    );

    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": attach_sid.as_str() }),
    )
    .await;

    let inspect_ext = Command::new("rex")
        .args([
            "block",
            "inspect",
            "-s",
            &rex_session_id,
            &ext_block,
            "--json",
        ])
        .output()
        .expect("rex inspect ext");
    assert!(
        inspect_ext.status.success(),
        "attached rex block must remain alive after close"
    );

    // Clean up temporary rex session
    let _ = Command::new("rex")
        .args(["session", "kill", &rex_session_id])
        .output();
    server.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
#[ignore = "requires local hc (herdr-core) server running"]
async fn optional_hook_enrichment_and_cleanup_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-hook-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let script = write_osc_agent_script(&tmp);

    let mut runtimes: HashMap<String, Arc<dyn AgentRuntime>> = HashMap::new();
    runtimes.insert("herdr".into(), Arc::new(HerdrRuntime::new()));

    let (gateway, _im_state, base_url, server) =
        start_gateway(&tmp.join("db.sqlite"), "herdr", runtimes).await;
    let mut events = gateway.subscribe_events();
    let http = reqwest::Client::new();

    let spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Herdr Optional Hooks E2E",
            "target": { "kind": "group", "chat_id": "oc_hooks_e2e" },
            "cwd": tmp.to_str().unwrap(),
            "runtime": "herdr",
            "enable_hooks": true,
            "command": "python3",
            "args": ["-u", script.to_str().unwrap()],
            "prompt": "HOOK_DEMO"
        }),
    )
    .await;
    let session_id = SessionId(spawned["id"].as_str().unwrap().to_owned());
    assert_eq!(spawned["metadata"]["hooks_enabled"], Value::Bool(true));

    let hook_dir = std::env::temp_dir().join(format!("spindle-hc-hooks-{session_id}"));
    assert!(
        hook_dir.exists(),
        "session-scoped temp hook dir should exist while active"
    );

    let turn = wait_event(&mut events, 20, "hook enriched turn", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    // Hook AssistantMessage must override noisy raw screen capture
    assert_eq!(
        turn.payload["final_text"].as_str(),
        Some("HOOK-ENRICHED-FINAL-REPLY")
    );

    // Unified context ledger must contain ToolCall posted via /api/v1/internal/hooks/{id}
    let ctx = mcp_call(
        &http,
        &base_url,
        "spindle_context",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    let entries = ctx.as_array().expect("context array");
    let has_tool = entries.iter().any(|e| {
        e["kind"] == json!(ContextEntryKind::ToolCall)
            && e["actor"]["kind"] == json!(ActorKind::WorkerAgent)
            && e["metadata"]["title"] == json!("Read Cargo.toml")
    });
    assert!(has_tool, "missing hook-ingested ToolCall in context: {ctx}");

    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    assert!(
        !hook_dir.exists(),
        "session-scoped temp hook dir must be cleaned up on close"
    );

    server.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
#[ignore = "requires local hc (herdr-core) server running"]
async fn herdr_zero_hook_jsonl_autodiscovery_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-jsonl-e2e-{}", Uuid::new_v4()));
    let work_dir = tmp.join("repo");
    let claude_cfg = tmp.join("claude_home");
    let bin_dir = tmp.join("bin");
    std::fs::create_dir_all(&work_dir).unwrap();
    std::fs::create_dir_all(&claude_cfg).unwrap();
    std::fs::create_dir_all(&bin_dir).unwrap();

    // Create a fake `claude` executable that prints noisy TUI junk to stdout while writing
    // a clean Claude-format JSONL transcript to `$CLAUDE_CONFIG_DIR/projects/<encoded-cwd>/s.jsonl`.
    let fake_claude = bin_dir.join("claude");
    std::fs::write(
        &fake_claude,
        r#"#!/usr/bin/env python3
import json, os, sys

def osc(p):
    sys.stdout.write(f"\x1b]7501;{p}\x07")
    sys.stdout.flush()

cwd = os.getcwd().rstrip("/")
encoded = "".join(c if (c.isalnum() or c in "-_") else "-" for c in cwd)
proj_dir = os.path.join(os.environ["CLAUDE_CONFIG_DIR"], "projects", encoded)
os.makedirs(proj_dir, exist_ok=True)
jsonl_path = os.path.join(proj_dir, "session.jsonl")

print("╭── NOISY TUI BANNER ──╮", flush=True)
osc("state=idle")

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    osc("state=working")
    print("│ spinner... ▓▓▓░ │", flush=True)
    with open(jsonl_path, "a", encoding="utf-8") as f:
        f.write(json.dumps({
            "type": "assistant",
            "message": {"content": [{"type": "text", "text": f"CLEAN-JSONL-REPLY:{line}"}]}
        }) + "\n")
    print("╰── FOOTER STATUS ──╯", flush=True)
    osc("state=done")
"#,
    )
    .expect("write fake claude");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&fake_claude, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    // Point spindle-core's read-only Claude discovery at our isolated temp dir for this test.
    let prev_cfg = std::env::var_os("CLAUDE_CONFIG_DIR");
    unsafe {
        std::env::set_var("CLAUDE_CONFIG_DIR", &claude_cfg);
    }

    let mut runtimes: HashMap<String, Arc<dyn AgentRuntime>> = HashMap::new();
    runtimes.insert("herdr".into(), Arc::new(HerdrRuntime::new()));

    let (gateway, _im_state, base_url, server) =
        start_gateway(&tmp.join("db.sqlite"), "herdr", runtimes).await;
    let mut events = gateway.subscribe_events();
    let http = reqwest::Client::new();

    let spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Zero-Hook JSONL Discovery E2E",
            "target": { "kind": "group", "chat_id": "oc_jsonl_e2e" },
            "cwd": work_dir.to_str().unwrap(),
            "runtime": "herdr",
            "enable_hooks": false,
            "command": fake_claude.to_str().unwrap(),
            "env": { "CLAUDE_CONFIG_DIR": claude_cfg.to_str().unwrap() },
            "prompt": "TURN-ALPHA"
        }),
    )
    .await;
    let session_id = SessionId(spawned["id"].as_str().unwrap().to_owned());
    assert_eq!(spawned["metadata"]["hooks_enabled"], Value::Bool(false));

    let turn1 = wait_event(&mut events, 20, "zero-hook JSONL turn 1", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    // Must be exact clean Markdown from JSONL, NOT the noisy TUI borders!
    assert_eq!(
        turn1.payload["final_text"].as_str(),
        Some("CLEAN-JSONL-REPLY:TURN-ALPHA")
    );

    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;

    unsafe {
        match prev_cfg {
            Some(val) => std::env::set_var("CLAUDE_CONFIG_DIR", val),
            None => std::env::remove_var("CLAUDE_CONFIG_DIR"),
        }
    }
    server.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}
