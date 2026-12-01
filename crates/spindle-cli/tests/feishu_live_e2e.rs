use serde_json::{Value, json};
use spindle_acp::AcpRuntime;
use spindle_core::{
    ActorKind, AgentPreset, AgentRuntime, EventKind, ImPlatform, SessionId, SpindleEvent,
    SpindleStore, ThreadTarget,
};
use spindle_gateway::{GatewayConfig, SpindleGateway, build_router};
use spindle_herdr::HerdrRuntime;
use spindle_im_feishu::{FeishuConfig, FeishuTransport};
use spindle_rex::RexRuntime;
use spindle_store::SqliteStore;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

fn load_dev_env() -> HashMap<String, String> {
    let path = PathBuf::from(std::env::var("HOME").expect("HOME"))
        .join(".config")
        .join("spindle")
        .join("dev.env");
    let raw = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
    let mut map = HashMap::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=') {
            map.insert(k.trim().to_owned(), v.trim().to_owned());
        }
    }
    map
}

async fn get_tenant_token(http: &reqwest::Client, app_id: &str, app_secret: &str) -> String {
    let resp: Value = http
        .post("https://open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal")
        .json(&json!({"app_id": app_id, "app_secret": app_secret}))
        .send()
        .await
        .expect("tenant token request")
        .json()
        .await
        .expect("tenant token json");
    assert_eq!(
        resp["code"], 0,
        "tenant token failed: code={}",
        resp["code"]
    );
    resp["tenant_access_token"]
        .as_str()
        .expect("tenant_access_token")
        .to_owned()
}

async fn refresh_user_token(
    http: &reqwest::Client,
    client_id: &str,
    client_secret: &str,
    refresh_token: &str,
) -> Option<String> {
    let resp: Value = http
        .post("https://open.feishu.cn/open-apis/authen/v2/oauth/token")
        .json(&json!({
            "grant_type": "refresh_token",
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token
        }))
        .send()
        .await
        .ok()?
        .json()
        .await
        .ok()?;
    resp["access_token"].as_str().map(str::to_owned)
}

async fn feishu_reply_text_raw(
    http: &reqwest::Client,
    bearer: &str,
    root_message_id: &str,
    text: &str,
) -> Value {
    http.post(format!(
        "https://open.feishu.cn/open-apis/im/v1/messages/{root_message_id}/reply"
    ))
    .bearer_auth(bearer)
    .json(&json!({
        "msg_type": "text",
        "content": json!({"text": text}).to_string(),
        "reply_in_thread": true
    }))
    .send()
    .await
    .expect("feishu reply request")
    .json()
    .await
    .expect("feishu reply json")
}

async fn feishu_reply_text(
    http: &reqwest::Client,
    bearer: &str,
    root_message_id: &str,
    text: &str,
) -> String {
    let resp = feishu_reply_text_raw(http, bearer, root_message_id, text).await;
    assert_eq!(
        resp["code"], 0,
        "feishu reply failed: code={} msg={}",
        resp["code"], resp["msg"]
    );
    resp["data"]["message_id"]
        .as_str()
        .expect("reply message_id")
        .to_owned()
}

async fn feishu_user_reply_text(
    http: &reqwest::Client,
    user_token: &mut String,
    refresh_token: Option<&str>,
    app_id: &str,
    app_secret: &str,
    root_message_id: &str,
    text: &str,
) -> String {
    let mut resp = feishu_reply_text_raw(http, user_token, root_message_id, text).await;
    if resp["code"] != 0
        && let Some(rt) = refresh_token
        && let Some(fresh) = refresh_user_token(http, app_id, app_secret, rt).await
    {
        *user_token = fresh;
        resp = feishu_reply_text_raw(http, user_token, root_message_id, text).await;
    }
    assert_eq!(
        resp["code"], 0,
        "feishu user reply failed: code={} msg={}",
        resp["code"], resp["msg"]
    );
    resp["data"]["message_id"]
        .as_str()
        .expect("user reply message_id")
        .to_owned()
}

async fn mcp_call(client: &reqwest::Client, base_url: &str, name: &str, arguments: Value) -> Value {
    let resp: Value = client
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

async fn wait_event_matching<F>(
    rx: &mut tokio::sync::broadcast::Receiver<SpindleEvent>,
    timeout_secs: u64,
    label: &str,
    mut predicate: F,
) -> SpindleEvent
where
    F: FnMut(&SpindleEvent) -> bool,
{
    tokio::time::timeout(Duration::from_secs(timeout_secs), async {
        loop {
            let ev = rx.recv().await.expect("broadcast open");
            eprintln!(
                "[live-event] seq={} kind={:?} payload={}",
                ev.seq, ev.kind, ev.payload
            );
            if predicate(&ev) {
                return ev;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {label}"))
}

#[tokio::test]
#[ignore = "live E2E against real Feishu WS/CardKit + real user + real jimu acp + real hc herdr"]
async fn live_feishu_three_party_and_herdr_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            "spindle=info,spindle_im_feishu=debug,spindle_acp=debug,spindle_herdr=debug,spindle_gateway=debug",
        )
        .try_init();

    let env = load_dev_env();
    let worker_app_id = env["SPINDLE_WORKER_APP_ID"].clone();
    let worker_app_secret = env["SPINDLE_WORKER_APP_SECRET"].clone();
    let host_app_id = env["SPINDLE_HOST_APP_ID"].clone();
    let host_app_secret = env["SPINDLE_HOST_APP_SECRET"].clone();
    let owner_open_id = env["SPINDLE_WORKER_OWNER_OPEN_ID"].clone();
    let existing_group = env.get("SPINDLE_TEST_TOPIC_GROUP_ID").cloned();
    let mut user_token = env["SPINDLE_USER_ACCESS_TOKEN"].clone();
    let user_refresh_token = env.get("SPINDLE_USER_REFRESH_TOKEN").cloned();

    let http = reqwest::Client::new();
    let host_tat = get_tenant_token(&http, &host_app_id, &host_app_secret).await;

    let tmp = std::env::temp_dir().join(format!("spindle-live-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let db_path = tmp.join("spindle-live.db");

    let store = Arc::new(SqliteStore::open(&db_path).expect("open sqlite"));
    if let Some(chat_id) = existing_group {
        store
            .set_dedicated_group(ImPlatform::Feishu, &owner_open_id, &chat_id)
            .await
            .expect("seed dedicated group");
    }

    let mut runtimes: HashMap<String, Arc<dyn AgentRuntime>> = HashMap::new();
    runtimes.insert("acp".into(), Arc::new(AcpRuntime::new()));
    runtimes.insert("herdr".into(), Arc::new(HerdrRuntime::new()));
    runtimes.insert("rex".into(), Arc::new(RexRuntime::new()));

    let im = Arc::new(
        FeishuTransport::new(FeishuConfig::new(
            worker_app_id.clone(),
            worker_app_secret.clone(),
        ))
        .expect("feishu transport"),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");

    let osc_script = tmp.join("feishu_herdr_agent.py");
    std::fs::write(
        &osc_script,
        r#"import base64, sys
def osc(p):
    sys.stdout.write(f"\x1b]7501;{p}\x07")
    sys.stdout.flush()
print("HERDR-FEISHU-READY", flush=True)
osc("state=idle")
for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    osc("state=working")
    msg_b64 = base64.b64encode(b"Allow running deploy check?").decode("ascii")
    print("Need permission (y/n):", flush=True)
    osc(f"state=blocked:kind=permission:msg={msg_b64}")
    ans = sys.stdin.readline().strip().lower()
    osc("state=working")
    print(f"HERDR-LIVE-FEISHU-OK:{ans}", flush=True)
    osc("state=done")
"#,
    )
    .expect("write osc script");

    let mut agents = BTreeMap::new();
    agents.insert(
        "herdr-demo".into(),
        AgentPreset {
            runtime: "herdr".into(),
            command: "python3".into(),
            args: vec!["-u".into(), osc_script.to_string_lossy().into_owned()],
            env: BTreeMap::new(),
            model: None,
            hooks: false,
        },
    );

    let gateway = SpindleGateway::with_runtimes(
        store,
        "acp",
        runtimes,
        im,
        GatewayConfig {
            agents,
            default_target: Some(ThreadTarget::DirectUser {
                owner_open_id: owner_open_id.clone(),
                collaborator_open_ids: vec![host_app_id.clone()],
                p2p_chat_id: None,
            }),
            default_agent_command: "jimu".into(),
            default_agent_args: vec![
                "acp".into(),
                "--provider".into(),
                "openai-codex".into(),
                "--model".into(),
                "gpt-6-luna".into(),
                "--no-session".into(),
            ],
            default_model: Some("gpt-6-luna".into()),
            hook_base_url: Some(base_url.clone()),
            ..GatewayConfig::default()
        },
    );
    gateway.start().await.expect("start gateway & Feishu WS");

    let mut events_rx = gateway.subscribe_events();
    let router = build_router(gateway.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // === Part A: Real 3-party Feishu Thread (Human + Host Bot + jimu ACP Worker) ===
    let spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Spindle Live 3-Party E2E (ACP)",
            "target": {
                "kind": "direct_user",
                "owner_open_id": owner_open_id,
                "collaborator_open_ids": [host_app_id]
            },
            "cwd": tmp.to_str().unwrap(),
            "prompt": "Reply in one short sentence: Spindle ACP worker ready.",
            "watch_events": ["turn_completed", "approval_requested", "mentioned"]
        }),
    )
    .await;

    let session_id = SessionId(spawned["id"].as_str().unwrap().to_owned());
    let root_msg_id = spawned["thread"]["root_message_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let worker_bot_id = spawned["worker_bot_id"].as_str().unwrap().to_owned();
    let worker_bot_name = spawned["worker_bot_name"].as_str().unwrap().to_owned();
    assert!(spawned["thread"]["p2p_entry_message_id"].as_str().is_some());

    let turn1 = wait_event_matching(&mut events_rx, 90, "ACP turn 1 completed", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    assert!(
        !turn1.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .trim()
            .is_empty()
    );

    // 1. Real Human (user OAuth with im:message.send_as_user) posts a side comment WITHOUT @worker:
    // Must arrive as ActorKind::Human, record in ledger, and NOT trigger worker!
    let human_side_id = feishu_user_reply_text(
        &http,
        &mut user_token,
        user_refresh_token.as_deref(),
        &worker_app_id,
        &worker_app_secret,
        &root_msg_id,
        "Human side note (no @worker): codename is VEGA-99.",
    )
    .await;
    wait_event_matching(
        &mut events_rx,
        30,
        "human side MessagePosted via Feishu WS",
        |ev| {
            ev.session_id == session_id
                && ev.kind == EventKind::MessagePosted
                && ev.payload["im_message_id"].as_str() == Some(human_side_id.as_str())
        },
    )
    .await;

    // 2. Host Bot posts a side note WITHOUT @worker
    let host_side_id = feishu_reply_text(
        &http,
        &host_tat,
        &root_msg_id,
        "Host Bot side note (no @worker): confirmed v2 target.",
    )
    .await;
    wait_event_matching(
        &mut events_rx,
        30,
        "host side MessagePosted via Feishu WS",
        |ev| {
            ev.session_id == session_id
                && ev.kind == EventKind::MessagePosted
                && ev.payload["im_message_id"].as_str() == Some(host_side_id.as_str())
        },
    )
    .await;

    // 3. Real Human posts WITH @worker -> must trigger real jimu acp Turn 2!
    let human_at_text = format!(
        "<at user_id=\"{worker_bot_id}\">{worker_bot_name}</at> Reply with exactly: HUMAN-AT-ACK"
    );
    let _ = feishu_user_reply_text(
        &http,
        &mut user_token,
        user_refresh_token.as_deref(),
        &worker_app_id,
        &worker_app_secret,
        &root_msg_id,
        &human_at_text,
    )
    .await;

    let turn2 = wait_event_matching(&mut events_rx, 90, "ACP turn 2 from real human @", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    assert!(
        turn2.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("HUMAN-AT-ACK")
    );

    // 4. Host Bot triggers Turn 3 via MCP spindle_post (zero echo loop!)
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_post",
        json!({
            "session_id": session_id.as_str(),
            "text": "Reply with exactly: MCP-HOST-ACK",
            "mention_worker": true,
            "sender": { "kind": "host_bot", "id": host_app_id, "name": "HostBot" }
        }),
    )
    .await;
    let turn3 = wait_event_matching(&mut events_rx, 90, "ACP turn 3 from MCP post", |ev| {
        ev.session_id == session_id && ev.kind == EventKind::TurnCompleted
    })
    .await;
    assert!(
        turn3.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("MCP-HOST-ACK")
    );

    // Verify unified context ledger has Human + HostBot + WorkerAgent (exactly 3 worker replies)
    let ctx = mcp_call(
        &http,
        &base_url,
        "spindle_context",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    let entries = ctx.as_array().expect("context entries");
    assert!(
        entries.iter().any(|e| {
            e["actor"]["kind"] == json!(ActorKind::Human)
                && e["text"].as_str().unwrap_or("").contains("VEGA-99")
        }),
        "missing real Human side note in ledger: {ctx}"
    );
    assert!(
        entries.iter().any(|e| {
            e["actor"]["kind"] == json!(ActorKind::HostBot)
                && e["text"].as_str().unwrap_or("").contains("v2 target")
        }),
        "missing HostBot side note in ledger: {ctx}"
    );
    let worker_replies = entries
        .iter()
        .filter(|e| e["actor"]["kind"] == json!(ActorKind::WorkerAgent))
        .count();
    assert_eq!(
        worker_replies, 3,
        "expected exactly 3 worker replies (side notes must not trigger, no echo loops): {ctx}"
    );

    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({
            "session_id": session_id.as_str(),
            "summary": "ACP 3-party live verification complete (Human + Host Bot + Worker)."
        }),
    )
    .await;

    // === Part B: Real Feishu Thread via Preset + Structured Approval Card + AskUserQuestion Form Card ===
    let herdr_spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "agent": "herdr-demo",
            "cwd": tmp.to_str().unwrap(),
            "prompt": "Run deploy check"
        }),
    )
    .await;
    let herdr_sid = SessionId(herdr_spawned["id"].as_str().unwrap().to_owned());

    let approval = wait_event_matching(&mut events_rx, 30, "Herdr live approval card", |ev| {
        ev.session_id == herdr_sid && ev.kind == EventKind::ApprovalRequested
    })
    .await;
    let approval_id = approval.payload["approval_id"].as_str().unwrap().to_owned();
    assert!(approval.payload["im_message_id"].as_str().is_some());

    // Approve using clean semantic option ("allow" auto-maps to y+enter)
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_approve",
        json!({
            "session_id": herdr_sid.as_str(),
            "approval_id": approval_id,
            "option_id": "allow"
        }),
    )
    .await;

    let herdr_turn = wait_event_matching(&mut events_rx, 30, "Herdr live turn completed", |ev| {
        ev.session_id == herdr_sid && ev.kind == EventKind::TurnCompleted
    })
    .await;
    assert!(
        herdr_turn.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("HERDR-LIVE-FEISHU-OK:y")
    );

    // Verify native Feishu AskUserQuestion interactive form card posts and updates cleanly!
    let http_ask = http.clone();
    let base_ask = base_url.clone();
    let sid_ask = herdr_sid.as_str().to_owned();
    let ask_task = tokio::spawn(async move {
        mcp_call(
            &http_ask,
            &base_ask,
            "spindle_ask_user",
            json!({
                "session_id": sid_ask,
                "title": "Confirm rollout strategy",
                "prompt": "Select the target environment and add any notes:",
                "options": [
                    { "id": "staging", "label": "Staging", "description": "Canary verification first" },
                    { "id": "prod", "label": "Production", "description": "Full rollout" }
                ],
                "allow_free_text": true,
                "placeholder": "Optional notes",
                "timeout_secs": 30
            }),
        )
        .await
    });

    let asked = wait_event_matching(
        &mut events_rx,
        30,
        "Feishu AskUserQuestion card posted",
        |ev| ev.session_id == herdr_sid && ev.kind == EventKind::QuestionAsked,
    )
    .await;
    let question_id = asked.payload["question_id"].as_str().unwrap().to_owned();
    assert!(
        asked.payload["im_message_id"].as_str().is_some(),
        "Feishu AskUserQuestion card must return a real message_id: {}",
        asked.payload
    );

    let answer_resp = http
        .post(format!("{base_url}/api/v1/sessions/{herdr_sid}/answer"))
        .json(&json!({
            "question_id": question_id,
            "selected_option_ids": ["staging"],
            "free_text": "Verified live form card",
            "cancelled": false
        }))
        .send()
        .await
        .expect("answer question request");
    assert!(answer_resp.status().is_success());
    let answer = ask_task.await.expect("ask task join");
    assert_eq!(answer["selected_option_ids"], json!(["staging"]));

    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({
            "session_id": herdr_sid.as_str(),
            "summary": "Live verification complete: preset spawn, structured approval card, AskUserQuestion form card, and CardKit reply."
        }),
    )
    .await;

    server.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}
