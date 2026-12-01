use serde_json::{Value, json};
use spindle_acp::AcpRuntime;
use spindle_core::{ActorKind, EventKind, ImPlatform, SessionId, SpindleEvent, SpindleStore};
use spindle_gateway::{GatewayConfig, SpindleGateway, build_router};
use spindle_im_feishu::{FeishuConfig, FeishuTransport};
use spindle_store::SqliteStore;
use std::collections::HashMap;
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

async fn feishu_reply_text(
    http: &reqwest::Client,
    bearer: &str,
    root_message_id: &str,
    text: &str,
) -> String {
    let resp: Value = http
        .post(format!(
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
        .expect("feishu reply json");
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
#[ignore = "live E2E against real Feishu WS/CardKit + real jimu acp (gpt-6-luna)"]
async fn live_feishu_three_party_jimu_acp_collaboration() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            "spindle=info,spindle_im_feishu=debug,spindle_acp=debug,spindle_gateway=debug",
        )
        .try_init();

    let env = load_dev_env();
    let worker_app_id = env["SPINDLE_WORKER_APP_ID"].clone();
    let worker_app_secret = env["SPINDLE_WORKER_APP_SECRET"].clone();
    let host_app_id = env["SPINDLE_HOST_APP_ID"].clone();
    let host_app_secret = env["SPINDLE_HOST_APP_SECRET"].clone();
    let owner_open_id = env["SPINDLE_WORKER_OWNER_OPEN_ID"].clone();
    let existing_group = env.get("SPINDLE_TEST_TOPIC_GROUP_ID").cloned();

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

    let runtime = Arc::new(AcpRuntime::new());
    let im = Arc::new(
        FeishuTransport::new(FeishuConfig::new(worker_app_id, worker_app_secret))
            .expect("feishu transport"),
    );
    let gateway = SpindleGateway::new(
        store,
        runtime,
        im,
        GatewayConfig {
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
            hook_base_url: None,
        },
    );
    gateway.start().await.expect("start gateway & Feishu WS");

    let mut events_rx = gateway.subscribe_events();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let router = build_router(gateway.clone());
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    // 1. Spawn session via MCP targeting DirectUser:
    // reuses/creates dedicated topic group, sends P2P entry card to owner, opens thread,
    // starts real jimu acp (gpt-6-luna) and streams CardKit 2.0 updates into Feishu thread.
    let spawned = mcp_call(
        &http,
        &base_url,
        "spindle_spawn",
        json!({
            "title": "Spindle Live E2E Verification",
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
    let chat_id = spawned["thread"]["chat_id"].as_str().unwrap().to_owned();
    let root_msg_id = spawned["thread"]["root_message_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let worker_bot_id = spawned["worker_bot_id"].as_str().unwrap().to_owned();
    let worker_bot_name = spawned["worker_bot_name"].as_str().unwrap().to_owned();
    eprintln!(
        "[live] spawned session={} chat_id={} root_msg_id={} thread_id={} worker={}({}) p2p_entry={:?}",
        session_id,
        chat_id,
        root_msg_id,
        spawned["thread"]["thread_id"],
        worker_bot_name,
        worker_bot_id,
        spawned["thread"]["p2p_entry_message_id"]
    );
    assert!(spawned["thread"]["p2p_entry_message_id"].as_str().is_some());

    // Wait for Turn 1 completion from real jimu acp (gpt-6-luna)
    let turn1 = wait_event_matching(&mut events_rx, 90, "turn 1 completed", |ev| {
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

    // 2. Host Bot posts a real Feishu thread message WITHOUT @worker:
    // Must arrive over real Feishu WS, record in ledger, and NOT trigger worker!
    let side_msg_id = feishu_reply_text(
        &http,
        &host_tat,
        &root_msg_id,
        "Side discussion (no @worker): codename is ORION-42, only modify v2.",
    )
    .await;
    eprintln!("[live] host side comment posted in Feishu: {side_msg_id}");

    wait_event_matching(
        &mut events_rx,
        30,
        "side MessagePosted via Feishu WS",
        |ev| {
            ev.session_id == session_id
                && ev.kind == EventKind::MessagePosted
                && ev.payload["im_message_id"].as_str() == Some(side_msg_id.as_str())
        },
    )
    .await;

    // 3. Host Bot posts a real Feishu thread message WITH @worker:
    // Must arrive over real Feishu WS with is_worker=true and trigger real jimu acp Turn 2!
    let at_worker_text = format!(
        "<at user_id=\"{worker_bot_id}\">{worker_bot_name}</at> Reply with exactly: FEISHU-WS-AT-ACK"
    );
    let ws_trigger_id = feishu_reply_text(&http, &host_tat, &root_msg_id, &at_worker_text).await;
    eprintln!("[live] host @worker posted in Feishu: {ws_trigger_id}");

    let turn2 = wait_event_matching(
        &mut events_rx,
        90,
        "turn 2 completed (from real Feishu WS @worker)",
        |ev| ev.session_id == session_id && ev.kind == EventKind::TurnCompleted,
    )
    .await;
    eprintln!("[live] turn 2 final_text: {}", turn2.payload["final_text"]);
    assert!(
        turn2.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("FEISHU-WS-AT-ACK")
    );

    // 4. Host Bot triggers Turn 3 via MCP spindle_post (mention_worker: true):
    // Mirrors into Feishu thread (echo suppressed!) and drives real jimu acp Turn 3!
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_post",
        json!({
            "session_id": session_id.as_str(),
            "text": "Reply with exactly: MCP-POST-ACK",
            "mention_worker": true,
            "sender": { "kind": "host_bot", "id": host_app_id, "name": "HostBot" }
        }),
    )
    .await;

    let turn3 = wait_event_matching(
        &mut events_rx,
        90,
        "turn 3 completed (from MCP spindle_post)",
        |ev| ev.session_id == session_id && ev.kind == EventKind::TurnCompleted,
    )
    .await;
    eprintln!("[live] turn 3 final_text: {}", turn3.payload["final_text"]);
    assert!(
        turn3.payload["final_text"]
            .as_str()
            .unwrap_or("")
            .contains("MCP-POST-ACK")
    );

    // 5. Verify unified context ledger via MCP contains ALL turns + side discussion + zero echo loops
    let ctx = mcp_call(
        &http,
        &base_url,
        "spindle_context",
        json!({ "session_id": session_id.as_str() }),
    )
    .await;
    let entries = ctx.as_array().expect("context entries array");
    eprintln!("[live] unified context entries count = {}", entries.len());

    let has_side = entries
        .iter()
        .any(|e| e["text"].as_str().unwrap_or("").contains("ORION-42"));
    let has_ws_at = entries.iter().any(|e| {
        e["text"]
            .as_str()
            .unwrap_or("")
            .contains("FEISHU-WS-AT-ACK")
    });
    let has_mcp_post = entries
        .iter()
        .any(|e| e["text"].as_str().unwrap_or("").contains("MCP-POST-ACK"));
    let worker_reply_count = entries
        .iter()
        .filter(|e| e["actor"]["kind"] == json!(ActorKind::WorkerAgent))
        .count();

    assert!(has_side, "missing side comment in ledger: {ctx}");
    assert!(has_ws_at, "missing Feishu WS @worker in ledger: {ctx}");
    assert!(has_mcp_post, "missing MCP post in ledger: {ctx}");
    assert_eq!(
        worker_reply_count, 3,
        "expected exactly 3 worker replies (side comment must NOT trigger worker, no echo loops): {ctx}"
    );

    // 6. Verify filtered events query via MCP
    let filtered = mcp_call(
        &http,
        &base_url,
        "spindle_events",
        json!({
            "session_id": session_id.as_str(),
            "after_seq": 0,
            "kinds": ["turn_completed"]
        }),
    )
    .await;
    assert_eq!(filtered.as_array().unwrap().len(), 3);

    // 7. Close cleanly via MCP (leaves a crisp archive summary in the Feishu thread)
    let _ = mcp_call(
        &http,
        &base_url,
        "spindle_close",
        json!({
            "session_id": session_id.as_str(),
            "summary": "Live E2E complete. Dedicated topic group, P2P entry card, CardKit streaming, side-note ledger capture, Feishu WS @worker trigger, and MCP post/context/events all verified."
        }),
    )
    .await;

    server.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}
