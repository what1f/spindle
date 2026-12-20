use axum::{
    Json, Router,
    extract::{Path as AxumPath, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, patch, post},
};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use spindle_acp::AcpRuntime;
use spindle_core::{
    Actor, ActorKind, EventKind, ImPlatform, QuestionOption, SessionId, SpindleEvent, ThreadTarget,
};
use spindle_gateway::{AskUserRequest, GatewayConfig, PostRequest, SpawnRequest, SpindleGateway};
use spindle_im_discord::{DiscordConfig, DiscordTransport};
use spindle_im_slack::{SlackConfig, SlackTransport};
use spindle_store::SqliteStore;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{Mutex, broadcast, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use uuid::Uuid;

fn write_echo_acp_agent(dir: &Path) -> PathBuf {
    let script = dir.join("echo_acp.py");
    let code = r#"#!/usr/bin/env python3
import json, sys

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    if not line.strip():
        continue
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}
    if method == "initialize":
        send({"jsonrpc":"2.0","id":req_id,"result":{"protocolVersion":1,"agentCapabilities":{},"agentInfo":{"name":"echo","version":"1"}}})
    elif method == "session/new":
        send({"jsonrpc":"2.0","id":req_id,"result":{"sessionId":"s1"}})
    elif method == "session/prompt":
        text = " ".join(p.get("text","") for p in (params.get("prompt") or []) if p.get("type") == "text")
        send({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":f"ECHO: {text}"}}}})
        send({"jsonrpc":"2.0","id":req_id,"result":{"stopReason":"end_turn"}})
"#;
    std::fs::write(&script, code).unwrap();
    script
}

async fn wait_for_event(
    rx: &mut broadcast::Receiver<SpindleEvent>,
    session_id: &SessionId,
    kind: EventKind,
) -> SpindleEvent {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let ev = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {kind:?}"))
            .expect("event bus closed");
        if &ev.session_id == session_id && ev.kind == kind {
            return ev;
        }
    }
}

// ---------- Native Slack E2E (Mock HTTP + Socket Mode WS) ----------

#[derive(Default)]
struct MockSlackState {
    ws_url: String,
    http_base: String,
    seq: u64,
    posts: Vec<Value>,
    updates: Vec<Value>,
    uploaded_files: Vec<String>,
}

async fn start_mock_ws_server(
    on_connect: impl Fn(mpsc::UnboundedSender<String>, mpsc::UnboundedReceiver<String>)
    + Send
    + Sync
    + 'static,
) -> (
    String,
    mpsc::UnboundedSender<String>,
    Arc<Mutex<Vec<String>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (push_tx, push_rx) = mpsc::unbounded_channel::<String>();
    let push_rx = Arc::new(Mutex::new(Some(push_rx)));
    let received = Arc::new(Mutex::new(Vec::<String>::new()));
    let received_bg = received.clone();
    let on_connect = Arc::new(on_connect);

    let handle = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let (mut sink, mut source) = ws.split();
        let (in_tx, in_rx) = mpsc::unbounded_channel();
        let mut out_rx = push_rx.lock().await.take().unwrap();
        let (hook_tx, mut hook_rx) = mpsc::unbounded_channel::<String>();
        on_connect(hook_tx, in_rx);

        loop {
            tokio::select! {
                Some(txt) = out_rx.recv() => {
                    if sink.send(WsMessage::Text(txt.into())).await.is_err() { break; }
                }
                Some(txt) = hook_rx.recv() => {
                    if sink.send(WsMessage::Text(txt.into())).await.is_err() { break; }
                }
                msg = source.next() => {
                    match msg {
                        Some(Ok(WsMessage::Text(t))) => {
                            let s = t.to_string();
                            received_bg.lock().await.push(s.clone());
                            let _ = in_tx.send(s);
                        }
                        Some(Ok(WsMessage::Ping(p))) => {
                            let _ = sink.send(WsMessage::Pong(p)).await;
                        }
                        _ => break,
                    }
                }
            }
        }
    });
    (format!("ws://{addr}"), push_tx, received, handle)
}

#[tokio::test]
async fn native_slack_socket_mode_and_gateway_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-slack-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let script = write_echo_acp_agent(&tmp);
    let out_file = tmp.join("patch.diff");
    std::fs::write(&out_file, b"diff --git a/x b/x").unwrap();

    let (ack_tx, mut ack_rx) = mpsc::unbounded_channel::<String>();
    let (ws_url, ws_push, _ws_received, ws_task) =
        start_mock_ws_server(move |_out, mut incoming| {
            let ack_tx = ack_tx.clone();
            tokio::spawn(async move {
                while let Some(raw) = incoming.recv().await {
                    if let Ok(v) = serde_json::from_str::<Value>(&raw)
                        && let Some(env_id) = v["envelope_id"].as_str()
                    {
                        let _ = ack_tx.send(env_id.to_owned());
                    }
                }
            });
        })
        .await;

    let state = Arc::new(Mutex::new(MockSlackState {
        ws_url,
        ..Default::default()
    }));

    let api_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_addr = api_listener.local_addr().unwrap();
    let http_base = format!("http://{api_addr}");
    state.lock().await.http_base = http_base.clone();

    let app = Router::new()
        .route(
            "/auth.test",
            post(|| async {
                Json(json!({
                    "ok": true,
                    "user_id": "U01SLACKBOT",
                    "bot_id": "B01SLACKBOT",
                    "user": "worker"
                }))
            }),
        )
        .route(
            "/apps.connections.open",
            post(|State(st): State<Arc<Mutex<MockSlackState>>>| async move {
                let url = st.lock().await.ws_url.clone();
                Json(json!({ "ok": true, "url": url }))
            }),
        )
        .route(
            "/users.info",
            get(|| async {
                Json(json!({
                    "ok": true,
                    "user": { "id": "U_LEO", "profile": { "display_name": "Leo" } }
                }))
            }),
        )
        .route(
            "/chat.postMessage",
            post(
                |State(st): State<Arc<Mutex<MockSlackState>>>, Json(body): Json<Value>| async move {
                    let mut g = st.lock().await;
                    g.seq += 1;
                    let ts = format!("1700000000.{:06}", g.seq);
                    g.posts.push(body);
                    Json(json!({ "ok": true, "ts": ts }))
                },
            ),
        )
        .route(
            "/chat.update",
            post(
                |State(st): State<Arc<Mutex<MockSlackState>>>, Json(body): Json<Value>| async move {
                    let mut g = st.lock().await;
                    let ts = body["ts"]
                        .as_str()
                        .unwrap_or("1700000000.000001")
                        .to_owned();
                    g.updates.push(body);
                    Json(json!({ "ok": true, "ts": ts }))
                },
            ),
        )
        .route(
            "/files.getUploadURLExternal",
            post(|State(st): State<Arc<Mutex<MockSlackState>>>| async move {
                let base = st.lock().await.http_base.clone();
                Json(json!({
                    "ok": true,
                    "upload_url": format!("{base}/upload_target"),
                    "file_id": "F_OUT_1"
                }))
            }),
        )
        .route(
            "/upload_target",
            post(
                |State(st): State<Arc<Mutex<MockSlackState>>>, body: axum::body::Bytes| async move {
                    st.lock()
                        .await
                        .uploaded_files
                        .push(String::from_utf8_lossy(&body).into_owned());
                    StatusCode::OK
                },
            ),
        )
        .route(
            "/files.completeUploadExternal",
            post(|| async { Json(json!({ "ok": true, "files": [{ "id": "F_OUT_1" }] })) }),
        )
        .route(
            "/files/in.png",
            get(|| async { b"mock-slack-png".to_vec() }),
        )
        .with_state(state.clone());

    let http_task = tokio::spawn(async move {
        let _ = axum::serve(api_listener, app).await;
    });

    let slack = Arc::new(
        SlackTransport::new(SlackConfig {
            bot_token: "xoxb-test".into(),
            app_token: "xapp-test".into(),
            api_base_url: Some(http_base.clone()),
            attachment_dir: Some(tmp.join("attachments")),
            default_channel_id: Some("C_ENG".into()),
            copy: Default::default(),
        })
        .expect("slack transport"),
    );

    let store = Arc::new(SqliteStore::open_in_memory().unwrap());
    let gateway = SpindleGateway::new(
        store,
        slack,
        vec![Arc::new(AcpRuntime::new())],
        GatewayConfig::default(),
    );
    gateway.start().await.expect("start slack gateway");
    let mut events_rx = gateway.subscribe_events();

    // 1. Spawn session in Slack channel
    let session = gateway
        .spawn_session(SpawnRequest {
            platform: Some(ImPlatform::Slack),
            node: None,
            agent: None,
            title: Some("Slack Task".into()),
            target: Some(ThreadTarget::Group {
                chat_id: "C_ENG".into(),
            }),
            cwd: tmp.to_string_lossy().into_owned(),
            runtime: Some("acp".into()),
            attach_ref: None,
            enable_hooks: Some(false),
            command: Some("python3".into()),
            args: Some(vec![script.to_string_lossy().into_owned()]),
            extra_args: Vec::new(),
            model: None,
            env: Default::default(),
            prompt: Some("Start Slack check".into()),
            watch_events: Vec::new(),
            notify_mentions: Vec::new(),
            initiated_by: None,
            metadata: Value::Null,
        })
        .await
        .expect("spawn slack session");
    let root_ts = session.thread.thread_id.clone();
    let t1 = wait_for_event(&mut events_rx, &session.id, EventKind::TurnCompleted).await;
    assert!(
        t1.payload["final_text"]
            .as_str()
            .unwrap()
            .contains("Start Slack check")
    );

    // 2. Push inbound side discussion WITH file attachment via Socket Mode -> must ACK + download
    ws_push
        .send(
            json!({
                "envelope_id": "env_side_1",
                "type": "events_api",
                "payload": {
                    "event": {
                        "type": "message",
                        "channel": "C_ENG",
                        "ts": "1700000001.000100",
                        "thread_ts": root_ts,
                        "user": "U_LEO",
                        "text": "Check this diagram first",
                        "files": [{
                            "id": "F_IN_1",
                            "name": "arch.png",
                            "mimetype": "image/png",
                            "size": 14,
                            "url_private_download": format!("{http_base}/files/in.png")
                        }]
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
    let ack1 = tokio::time::timeout(std::time::Duration::from_secs(5), ack_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ack1, "env_side_1");
    wait_for_event(&mut events_rx, &session.id, EventKind::MessagePosted).await;

    // 3. Push @worker trigger via Socket Mode -> worker receives side message + downloaded arch.png!
    ws_push
        .send(
            json!({
                "envelope_id": "env_trig_2",
                "type": "events_api",
                "payload": {
                    "event": {
                        "type": "app_mention",
                        "channel": "C_ENG",
                        "ts": "1700000002.000200",
                        "thread_ts": root_ts,
                        "user": "U01LEO",
                        "text": "<@U01SLACKBOT> proceed"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
    let t2 = wait_for_event(&mut events_rx, &session.id, EventKind::TurnCompleted).await;
    let reply = t2.payload["final_text"].as_str().unwrap();
    assert!(
        reply.contains("Check this diagram first"),
        "missed side context: {reply}"
    );
    assert!(
        reply.contains("arch.png"),
        "missed inbound attachment: {reply}"
    );

    // 4. Outbound file upload via post_message
    gateway
        .post_message(PostRequest {
            session_id: session.id.clone(),
            text: "Uploading patch".into(),
            attachments: vec![spindle_core::Attachment {
                filename: "patch.diff".into(),
                mime_type: Some("text/plain".into()),
                local_path: out_file.to_string_lossy().into_owned(),
                size_bytes: Some(18),
                im_file_key: None,
            }],
            sender: Some(Actor {
                kind: ActorKind::HostBot,
                id: "host".into(),
                name: "Host".into(),
            }),
            mentions: Vec::new(),
            mention_worker: false,
            interrupt: false,
        })
        .await
        .expect("post with attachment");
    assert_eq!(state.lock().await.uploaded_files.len(), 1);

    // 5. AskUserQuestion Block Kit card + Socket Mode interactive click
    let gw_ask = gateway.clone();
    let sid_ask = session.id.clone();
    let ask_task = tokio::spawn(async move {
        gw_ask
            .ask_user(AskUserRequest {
                session_id: sid_ask,
                title: Some("Deploy target".into()),
                prompt: "Pick cluster".into(),
                options: vec![
                    QuestionOption {
                        id: "us".into(),
                        label: "US-East".into(),
                        description: None,
                    },
                    QuestionOption {
                        id: "eu".into(),
                        label: "EU-West".into(),
                        description: None,
                    },
                ],
                multi_select: false,
                allow_free_text: false,
                placeholder: None,
                timeout_secs: Some(10),
            })
            .await
            .expect("ask_user resolved")
    });
    wait_for_event(&mut events_rx, &session.id, EventKind::QuestionAsked).await;

    // Extract exact button action_id & value from the last posted Block Kit card
    let (action_id, value) = {
        let g = state.lock().await;
        let card = g.posts.last().unwrap();
        let btn = card["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["type"] == "actions")
            .unwrap()["elements"][0]
            .clone();
        (
            btn["action_id"].as_str().unwrap().to_owned(),
            btn["value"].as_str().unwrap().to_owned(),
        )
    };

    ws_push
        .send(
            json!({
                "envelope_id": "env_btn_3",
                "type": "interactive",
                "payload": {
                    "type": "block_actions",
                    "user": { "id": "U_LEO", "name": "Leo" },
                    "actions": [{ "action_id": action_id, "value": value }]
                }
            })
            .to_string(),
        )
        .unwrap();
    let ans = ask_task.await.unwrap();
    assert_eq!(ans.selected_option_ids, vec!["us".to_owned()]);
    assert!(!state.lock().await.updates.is_empty());

    http_task.abort();
    ws_task.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}

// ---------- Native Discord E2E (Mock REST v10 + Gateway v10 WS) ----------

#[derive(Default)]
struct MockDiscordState {
    seq: u64,
    posted_messages: Vec<Value>,
    multipart_uploads: Vec<String>,
    patched_messages: Vec<Value>,
    interaction_callbacks: Vec<Value>,
}

#[tokio::test]
async fn native_discord_gateway_v10_and_gateway_e2e() {
    let tmp = std::env::temp_dir().join(format!("spindle-discord-e2e-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let script = write_echo_acp_agent(&tmp);
    let out_file = tmp.join("trace.log");
    std::fs::write(&out_file, b"stack trace line 1").unwrap();

    let (ready_tx, ready_rx) = oneshot::channel::<()>();
    let ready_tx = Arc::new(Mutex::new(Some(ready_tx)));
    let (ws_url, ws_push, _ws_received, ws_task) = start_mock_ws_server(move |out, mut incoming| {
        let ready_tx = ready_tx.clone();
        let _ = out.send(json!({ "op": 10, "d": { "heartbeat_interval": 30000 } }).to_string());
        tokio::spawn(async move {
            while let Some(raw) = incoming.recv().await {
                if let Ok(v) = serde_json::from_str::<Value>(&raw)
                    && v["op"] == 2
                {
                    let _ = out.send(
                        json!({
                            "op": 0,
                            "s": 1,
                            "t": "READY",
                            "d": { "session_id": "disc_sess_1", "user": { "id": "D_BOT_1", "username": "worker" } }
                        })
                        .to_string(),
                    );
                    if let Some(tx) = ready_tx.lock().await.take() {
                        let _ = tx.send(());
                    }
                }
            }
        });
    })
    .await;

    let state = Arc::new(Mutex::new(MockDiscordState::default()));
    let api_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_addr = api_listener.local_addr().unwrap();
    let http_base = format!("http://{api_addr}");

    let app = Router::new()
        .route(
            "/users/@me",
            get(|| async { Json(json!({ "id": "D_BOT_1", "username": "worker" })) }),
        )
        .route(
            "/channels/{channel_id}/messages",
            post(
                |State(st): State<Arc<Mutex<MockDiscordState>>>,
                 AxumPath(_cid): AxumPath<String>,
                 headers: axum::http::HeaderMap,
                 body: axum::body::Bytes| async move {
                    let mut g = st.lock().await;
                    g.seq += 1;
                    let id = format!("dm_{}", g.seq);
                    let ct = headers
                        .get(axum::http::header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if ct.starts_with("multipart/form-data") {
                        g.multipart_uploads
                            .push(String::from_utf8_lossy(&body).into_owned());
                    } else if let Ok(v) = serde_json::from_slice::<Value>(&body) {
                        g.posted_messages.push(v);
                    }
                    Json(json!({ "id": id }))
                },
            ),
        )
        .route(
            "/channels/{channel_id}/messages/{msg_id}/threads",
            post(|| async { Json(json!({ "id": "D_THREAD_1" })) }),
        )
        .route(
            "/channels/{channel_id}/messages/{msg_id}",
            patch(
                |State(st): State<Arc<Mutex<MockDiscordState>>>, Json(body): Json<Value>| async move {
                    st.lock().await.patched_messages.push(body);
                    Json(json!({ "id": "patched" }))
                },
            ),
        )
        .route(
            "/interactions/{id}/{token}/callback",
            post(
                |State(st): State<Arc<Mutex<MockDiscordState>>>, Json(body): Json<Value>| async move {
                    st.lock().await.interaction_callbacks.push(body);
                    StatusCode::NO_CONTENT.into_response()
                },
            ),
        )
        .route("/cdn/spec.txt", get(|| async { b"discord spec content".to_vec() }))
        .with_state(state.clone());

    let http_task = tokio::spawn(async move {
        let _ = axum::serve(api_listener, app).await;
    });

    let discord = Arc::new(
        DiscordTransport::new(DiscordConfig {
            bot_token: "discord-bot-secret".into(),
            api_base_url: Some(http_base.clone()),
            gateway_url: Some(ws_url),
            attachment_dir: Some(tmp.join("attachments")),
            default_channel_id: Some("D_CHAN_1".into()),
            copy: Default::default(),
        })
        .expect("discord transport"),
    );

    let store = Arc::new(SqliteStore::open_in_memory().unwrap());
    let gateway = SpindleGateway::new(
        store,
        discord,
        vec![Arc::new(AcpRuntime::new())],
        GatewayConfig::default(),
    );
    gateway.start().await.expect("start discord gateway");
    tokio::time::timeout(std::time::Duration::from_secs(5), ready_rx)
        .await
        .expect("discord gateway identify timeout")
        .unwrap();
    let mut events_rx = gateway.subscribe_events();

    // 1. Spawn session -> creates Discord Thread D_THREAD_1
    let session = gateway
        .spawn_session(SpawnRequest {
            platform: Some(ImPlatform::Discord),
            node: None,
            agent: None,
            title: Some("Discord Task".into()),
            target: Some(ThreadTarget::Group {
                chat_id: "D_CHAN_1".into(),
            }),
            cwd: tmp.to_string_lossy().into_owned(),
            runtime: Some("acp".into()),
            attach_ref: None,
            enable_hooks: Some(false),
            command: Some("python3".into()),
            args: Some(vec![script.to_string_lossy().into_owned()]),
            extra_args: Vec::new(),
            model: None,
            env: Default::default(),
            prompt: Some("Start Discord check".into()),
            watch_events: Vec::new(),
            notify_mentions: Vec::new(),
            initiated_by: None,
            metadata: Value::Null,
        })
        .await
        .expect("spawn discord session");
    assert_eq!(session.thread.chat_id, "D_THREAD_1");
    wait_for_event(&mut events_rx, &session.id, EventKind::TurnCompleted).await;

    // 2. Push side discussion with attachment + @worker trigger over Gateway v10 DISPATCH
    ws_push
        .send(
            json!({
                "op": 0,
                "s": 2,
                "t": "MESSAGE_CREATE",
                "d": {
                    "id": "m_side_1",
                    "channel_id": "D_THREAD_1",
                    "content": "Focus on crate boundaries",
                    "author": { "id": "D_USER_LEO", "username": "Leo", "bot": false },
                    "mentions": [],
                    "attachments": [{
                        "id": "att_1",
                        "filename": "spec.txt",
                        "content_type": "text/plain",
                        "size": 20,
                        "url": format!("{http_base}/cdn/spec.txt")
                    }]
                }
            })
            .to_string(),
        )
        .unwrap();
    wait_for_event(&mut events_rx, &session.id, EventKind::MessagePosted).await;

    ws_push
        .send(
            json!({
                "op": 0,
                "s": 3,
                "t": "MESSAGE_CREATE",
                "d": {
                    "id": "m_trig_2",
                    "channel_id": "D_THREAD_1",
                    "content": "<@D_BOT_1> go",
                    "author": { "id": "D_USER_LEO", "username": "Leo", "bot": false },
                    "mentions": [{ "id": "D_BOT_1", "username": "worker" }],
                    "attachments": []
                }
            })
            .to_string(),
        )
        .unwrap();
    let t2 = wait_for_event(&mut events_rx, &session.id, EventKind::TurnCompleted).await;
    let reply = t2.payload["final_text"].as_str().unwrap();
    assert!(
        reply.contains("Focus on crate boundaries"),
        "missed side context: {reply}"
    );
    assert!(
        reply.contains("spec.txt"),
        "missed discord attachment: {reply}"
    );

    // 3. Outbound multipart attachment upload
    gateway
        .post_message(PostRequest {
            session_id: session.id.clone(),
            text: "Attached log".into(),
            attachments: vec![spindle_core::Attachment {
                filename: "trace.log".into(),
                mime_type: Some("text/plain".into()),
                local_path: out_file.to_string_lossy().into_owned(),
                size_bytes: Some(18),
                im_file_key: None,
            }],
            sender: None,
            mentions: Vec::new(),
            mention_worker: false,
            interrupt: false,
        })
        .await
        .expect("discord outbound attachment");
    assert_eq!(state.lock().await.multipart_uploads.len(), 1);
    assert!(state.lock().await.multipart_uploads[0].contains("stack trace line 1"));

    // 4. AskUserQuestion Component buttons + INTERACTION_CREATE callback
    let gw_ask = gateway.clone();
    let sid_ask = session.id.clone();
    let ask_task = tokio::spawn(async move {
        gw_ask
            .ask_user(AskUserRequest {
                session_id: sid_ask,
                title: Some("Release channel".into()),
                prompt: "Choose track".into(),
                options: vec![
                    QuestionOption {
                        id: "beta".into(),
                        label: "Beta".into(),
                        description: None,
                    },
                    QuestionOption {
                        id: "stable".into(),
                        label: "Stable".into(),
                        description: None,
                    },
                ],
                multi_select: false,
                allow_free_text: false,
                placeholder: None,
                timeout_secs: Some(10),
            })
            .await
            .expect("discord ask_user resolved")
    });
    wait_for_event(&mut events_rx, &session.id, EventKind::QuestionAsked).await;

    let custom_id = {
        let g = state.lock().await;
        let msg = g.posted_messages.last().unwrap();
        msg["components"][0]["components"][0]["custom_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };

    ws_push
        .send(
            json!({
                "op": 0,
                "s": 4,
                "t": "INTERACTION_CREATE",
                "d": {
                    "id": "inter_1",
                    "token": "tok_1",
                    "type": 3,
                    "channel_id": "D_THREAD_1",
                    "member": { "user": { "id": "D_USER_LEO", "username": "Leo" } },
                    "data": { "custom_id": custom_id, "component_type": 2 }
                }
            })
            .to_string(),
        )
        .unwrap();
    let ans = ask_task.await.unwrap();
    assert_eq!(ans.selected_option_ids, vec!["beta".to_owned()]);
    assert!(!state.lock().await.interaction_callbacks.is_empty());

    http_task.abort();
    ws_task.abort();
    let _ = std::fs::remove_dir_all(&tmp);
}
