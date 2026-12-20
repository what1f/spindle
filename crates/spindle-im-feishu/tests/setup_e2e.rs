use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::json;
use spindle_im_feishu::setup::{
    FeishuDomain, FeishuRegistrar, FeishuRegistrationPoll, REQUIRED_EVENTS, REQUIRED_TENANT_SCOPES,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use url::Url;

async fn read_request(stream: &mut TcpStream) -> (String, String, String) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 2048];
    let header_end = loop {
        let n = stream.read(&mut chunk).await.expect("read request");
        assert!(n > 0, "unexpected EOF while reading headers");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = head.lines();
    let request_line = lines.next().expect("request line");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let target = parts.next().unwrap_or_default().to_owned();
    let content_length = lines
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_length {
        let n = stream.read(&mut chunk).await.expect("read body");
        assert!(n > 0, "unexpected EOF while reading body");
        buf.extend_from_slice(&chunk[..n]);
    }
    let body = String::from_utf8_lossy(&buf[header_end..header_end + content_length]).into_owned();
    (method, target, body)
}

async fn write_json(stream: &mut TcpStream, status: &str, body: serde_json::Value) {
    let payload = body.to_string();
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream
        .write_all(response.as_bytes())
        .await
        .expect("write response");
}

#[tokio::test]
async fn feishu_registration_and_verification_flow() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
    let base = format!("http://{}", listener.local_addr().expect("local addr"));
    let poll_step = Arc::new(AtomicUsize::new(0));
    let version_step = Arc::new(AtomicUsize::new(0));
    let secret = "super-secret-value";

    let server_poll = poll_step.clone();
    let server_version = version_step.clone();
    let server = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let poll_step = server_poll.clone();
            let version_step = server_version.clone();
            tokio::spawn(async move {
                let (method, target, body) = read_request(&mut stream).await;
                let path = target.split('?').next().unwrap_or(&target);
                match (method.as_str(), path) {
                    ("POST", "/oauth/v1/app/registration") => {
                        let params: std::collections::HashMap<String, String> =
                            url::form_urlencoded::parse(body.as_bytes())
                                .into_owned()
                                .collect();
                        match params.get("action").map(String::as_str) {
                            Some("begin") => {
                                assert_eq!(
                                    params.get("archetype").map(String::as_str),
                                    Some("PersonalAgent")
                                );
                                assert_eq!(
                                    params.get("auth_method").map(String::as_str),
                                    Some("client_secret")
                                );
                                assert_eq!(
                                    params.get("request_user_info").map(String::as_str),
                                    Some("open_id tenant_brand")
                                );
                                write_json(
                                    &mut stream,
                                    "200 OK",
                                    json!({
                                        "device_code": "dev_123",
                                        "user_code": "ABCD-1234",
                                        "interval": 1,
                                        "expires_in": 300
                                    }),
                                )
                                .await;
                            }
                            Some("poll") => {
                                assert_eq!(
                                    params.get("device_code").map(String::as_str),
                                    Some("dev_123")
                                );
                                match poll_step.fetch_add(1, Ordering::SeqCst) {
                                    0 => {
                                        write_json(
                                            &mut stream,
                                            "400 Bad Request",
                                            json!({ "error": "authorization_pending" }),
                                        )
                                        .await;
                                    }
                                    1 => {
                                        write_json(
                                            &mut stream,
                                            "400 Bad Request",
                                            json!({ "error": "slow_down" }),
                                        )
                                        .await;
                                    }
                                    _ => {
                                        write_json(
                                            &mut stream,
                                            "200 OK",
                                            json!({
                                                "client_id": "cli_test_app",
                                                "client_secret": secret,
                                                "user_info": {
                                                    "open_id": "ou_creator",
                                                    "tenant_brand": "lark"
                                                }
                                            }),
                                        )
                                        .await;
                                    }
                                }
                            }
                            other => panic!("unexpected registration action: {other:?}"),
                        }
                    }
                    ("POST", "/open-apis/auth/v3/tenant_access_token/internal") => {
                        let req: serde_json::Value =
                            serde_json::from_str(&body).expect("token json");
                        assert_eq!(req["app_id"], "cli_test_app");
                        assert_eq!(req["app_secret"], secret);
                        write_json(
                            &mut stream,
                            "200 OK",
                            json!({
                                "code": 0,
                                "tenant_access_token": "t-mock-token",
                                "expire": 7200
                            }),
                        )
                        .await;
                    }
                    ("GET", "/open-apis/application/v6/applications/cli_test_app/app_versions") => {
                        let item = if version_step.fetch_add(1, Ordering::SeqCst) == 0 {
                            json!({
                                "version": "1.0.0",
                                "status": 1,
                                "publish_time": "1700000000",
                                "scopes": [
                                    { "scope": "im:message:send_as_bot", "token_types": ["tenant"] }
                                ],
                                "event_infos": [
                                    { "event_type": "im.message.receive_v1" }
                                ]
                            })
                        } else {
                            let scopes: Vec<_> = REQUIRED_TENANT_SCOPES
                                .iter()
                                .map(|s| json!({ "scope": s, "token_types": ["tenant"] }))
                                .collect();
                            let events: Vec<_> = REQUIRED_EVENTS
                                .iter()
                                .map(|e| json!({ "event_type": e }))
                                .collect();
                            json!({
                                "version": "1.0.1",
                                "status": 1,
                                "publish_time": "1700000100",
                                "scopes": scopes,
                                "event_infos": events
                            })
                        };
                        write_json(
                            &mut stream,
                            "200 OK",
                            json!({ "code": 0, "data": { "items": [item] } }),
                        )
                        .await;
                    }
                    ("GET", "/open-apis/bot/v3/info") => {
                        write_json(
                            &mut stream,
                            "200 OK",
                            json!({
                                "code": 0,
                                "bot": {
                                    "open_id": "ou_bot_42",
                                    "app_name": "Spindle Worker"
                                }
                            }),
                        )
                        .await;
                    }
                    other => panic!("unexpected request: {other:?}"),
                }
            });
        }
    });

    let domain = FeishuDomain::custom(&base, &base);
    let registrar = FeishuRegistrar::new(domain).expect("build registrar");

    // 1. Start device registration flow
    let reg = registrar.start().await.expect("start registration");
    assert_eq!(reg.device_code, "dev_123");
    assert_eq!(reg.user_code, "ABCD-1234");
    assert_eq!(
        reg.verification_uri,
        format!("{base}/page/cli?user_code=ABCD-1234")
    );

    // 2. Poll pending -> slow_down -> complete
    assert!(matches!(
        registrar.poll(&reg.device_code).await.expect("poll 1"),
        FeishuRegistrationPoll::Pending { slow_down: false }
    ));
    assert!(matches!(
        registrar.poll(&reg.device_code).await.expect("poll 2"),
        FeishuRegistrationPoll::Pending { slow_down: true }
    ));
    let credential = match registrar.poll(&reg.device_code).await.expect("poll 3") {
        FeishuRegistrationPoll::Complete(cred) => cred,
        other => panic!("expected complete credential, got {other:?}"),
    };
    assert_eq!(credential.app_id, "cli_test_app");
    assert_eq!(credential.creator_open_id, "ou_creator");
    assert_eq!(credential.tenant_brand.as_deref(), Some("lark"));
    assert_eq!(credential.app_secret(), secret);
    assert!(!format!("{credential:?}").contains(secret));

    // Public domain switching honors tenant_brand while Custom stays pinned to mock.
    assert_eq!(
        FeishuDomain::Feishu.resolve_tenant_brand(credential.tenant_brand.as_deref()),
        FeishuDomain::Lark
    );
    assert_eq!(
        registrar
            .domain()
            .resolve_tenant_brand(credential.tenant_brand.as_deref()),
        *registrar.domain()
    );

    // 3. Check capabilities (first incomplete with launcher URL, then complete)
    let incomplete = registrar
        .check_capabilities(&credential.app_id, credential.app_secret())
        .await
        .expect("check incomplete capabilities");
    assert!(!incomplete.is_complete());
    assert!(
        incomplete
            .missing_scopes
            .contains(&"cardkit:card:write".to_owned())
    );
    assert!(
        incomplete
            .missing_events
            .contains(&"card.action.trigger".to_owned())
    );
    let launcher = Url::parse(
        incomplete
            .authorization_url
            .as_deref()
            .expect("missing authorization_url"),
    )
    .expect("valid launcher url");
    assert_eq!(launcher.path(), "/page/launcher");
    let addons = launcher
        .query_pairs()
        .find_map(|(k, v)| (k == "addons").then(|| v.into_owned()))
        .expect("addons query");
    let gz = URL_SAFE_NO_PAD
        .decode(addons)
        .expect("valid base64url addons");
    assert_eq!(&gz[..3], &[0x1f, 0x8b, 0x08], "addons must be gzip encoded");

    let complete = registrar
        .check_capabilities(&credential.app_id, credential.app_secret())
        .await
        .expect("check complete capabilities");
    assert!(complete.is_complete());
    assert!(complete.authorization_url.is_none());

    // 4. Verify bot credentials and identity
    let bot = registrar
        .verify_bot(&credential.app_id, credential.app_secret())
        .await
        .expect("verify bot");
    assert_eq!(bot.bot_id, "ou_bot_42");
    assert_eq!(bot.bot_name, "Spindle Worker");

    server.abort();
}
