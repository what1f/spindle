use crate::engine::*;
use crate::mcp::{self, SessionsQuery};
use axum::{
    Json, Router,
    extract::{Path, Query, Request, State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode, Uri, header},
    middleware::{self, Next},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{get, post},
};
use futures::stream;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use spindle_core::*;
use std::{collections::VecDeque, sync::Arc};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};

type Gateway = State<Arc<SpindleGateway>>;
type ApiResult<T> = Result<T, ApiError>;

pub fn build_router(gateway: Arc<SpindleGateway>) -> Router {
    build_router_with_options(gateway, None, None)
}

pub fn build_router_with_options(
    gateway: Arc<SpindleGateway>,
    auth_token: Option<String>,
    extra_routes: Option<Router>,
) -> Router {
    let mut router = Router::new()
        .route("/api/v1/health", get(health))
        .route("/api/v1/reload", post(reload))
        .route("/mcp", post(mcp_endpoint))
        .route("/api/v1/nodes", get(nodes))
        .route("/api/v1/agents", get(agents))
        .route("/api/v1/sessions", post(spawn).get(sessions))
        .route("/api/v1/sessions/{id}", get(session))
        .route("/api/v1/sessions/{id}/post", post(post_message))
        .route("/api/v1/sessions/{id}/cancel", post(cancel))
        .route("/api/v1/sessions/{id}/ask", post(ask_user))
        .route("/api/v1/sessions/{id}/answer", post(answer_question))
        .route("/api/v1/sessions/{id}/approve", post(approve))
        .route("/api/v1/sessions/{id}/context", get(context))
        .route("/api/v1/sessions/{id}/wait", get(wait_session))
        .route("/api/v1/sessions/{id}/close", post(close))
        .route("/api/v1/internal/hooks/{id}", post(ingest_hook))
        .route("/api/v1/internal/hooks/{id}/interact", post(interact))
        .route("/api/v1/events", get(events))
        .with_state(gateway);
    if let Some(extra) = extra_routes {
        router = router.merge(extra);
    }
    if let Some(token) = auth_token.filter(|t| !t.trim().is_empty()) {
        let expected = Arc::new(token);
        router = router.layer(middleware::from_fn(move |req: Request, next: Next| {
            let expected = expected.clone();
            async move { enforce_bearer_auth(req, next, &expected).await }
        }));
    }
    router
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn enforce_bearer_auth(req: Request, next: Next, expected: &str) -> Response {
    if req.uri().path() == "/api/v1/health" {
        return next.run(req).await;
    }
    let authorized = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            raw.strip_prefix("Bearer ")
                .or_else(|| raw.strip_prefix("bearer "))
        })
        .map(str::trim)
        .is_some_and(|presented| constant_time_eq(presented.as_bytes(), expected.as_bytes()));
    if authorized {
        next.run(req).await
    } else {
        (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error": "Unauthorized", "code": "unauthorized"})),
        )
            .into_response()
    }
}

async fn health(State(gateway): Gateway) -> Json<Value> {
    let nodes = gateway.list_nodes().await;
    Json(json!({
        "ok": true,
        "service": "spindle",
        "runtimes": gateway.runtime_kinds(),
        "nodes": nodes.len(),
    }))
}

async fn nodes(State(gateway): Gateway) -> Json<Vec<NodeInfo>> {
    Json(gateway.list_nodes().await)
}

async fn agents(State(gateway): Gateway) -> Json<Value> {
    Json(gateway.list_agents_with_nodes().await)
}

async fn reload(State(gateway): Gateway) -> ApiResult<Json<Value>> {
    Ok(Json(gateway.reload_config()?))
}

async fn cancel(State(gateway): Gateway, Path(id): Path<SessionId>) -> ApiResult<Json<()>> {
    gateway.cancel_turn(&id).await?;
    Ok(Json(()))
}

async fn ask_user(
    State(gateway): Gateway,
    Path(id): Path<SessionId>,
    Json(body): Json<Value>,
) -> ApiResult<Json<QuestionAnswer>> {
    Ok(Json(gateway.ask_user(scoped(id, body)?).await?))
}

async fn answer_question(
    State(gateway): Gateway,
    Path(id): Path<SessionId>,
    Json(body): Json<Value>,
) -> ApiResult<Json<QuestionAnswer>> {
    Ok(Json(
        gateway
            .answer_question(&id, scoped(id.clone(), body)?)
            .await?,
    ))
}

async fn interact(
    State(gateway): Gateway,
    Path(id): Path<SessionId>,
    Json(req): Json<RuntimeInteractRequest>,
) -> ApiResult<Json<RuntimeInteractResponse>> {
    Ok(Json(gateway.handle_hook_interact(&id, req).await?))
}

async fn ingest_hook(
    State(gateway): Gateway,
    Path(id): Path<SessionId>,
    Json(event): Json<RuntimeHookEvent>,
) -> ApiResult<Json<Value>> {
    gateway.ingest_hook_event(&id, event).await?;
    Ok(Json(json!({"ok":true})))
}

pub(crate) fn public_message(error: &SpindleError) -> &str {
    match error {
        SpindleError::InvalidInput(msg)
        | SpindleError::Conflict(msg)
        | SpindleError::NotFound(msg)
        | SpindleError::Im(msg)
        | SpindleError::Runtime(msg)
        | SpindleError::Protocol(msg) => msg,
        _ => "The request could not be completed",
    }
}

pub(crate) fn error_code(error: &SpindleError) -> &'static str {
    match error {
        SpindleError::InvalidInput(_) => "invalid_input",
        SpindleError::NotFound(_) => "not_found",
        SpindleError::Conflict(_) => "conflict",
        SpindleError::Im(_) => "im_error",
        SpindleError::Runtime(_) => "runtime_error",
        SpindleError::Protocol(_) => "protocol_error",
        SpindleError::Store(_) => "store_error",
        SpindleError::Internal(_) => "internal_error",
    }
}

struct ApiError(SpindleError);

impl From<SpindleError> for ApiError {
    fn from(error: SpindleError) -> Self {
        Self(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match self.0 {
            SpindleError::InvalidInput(_) => StatusCode::BAD_REQUEST,
            SpindleError::NotFound(_) => StatusCode::NOT_FOUND,
            SpindleError::Conflict(_) => StatusCode::CONFLICT,
            SpindleError::Im(_) | SpindleError::Runtime(_) | SpindleError::Protocol(_) => {
                StatusCode::BAD_GATEWAY
            }
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        (
            status,
            Json(json!({
                "error": public_message(&self.0),
                "code": error_code(&self.0),
            })),
        )
            .into_response()
    }
}

async fn mcp_endpoint(
    State(gateway): Gateway,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    if let Some(origin) = headers.get(header::ORIGIN) {
        // Browser clients must originate from the local daemon itself.
        let uri = origin.to_str().ok().and_then(|s| s.parse::<Uri>().ok());
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok());
        if !uri.is_some_and(|uri| {
            matches!(uri.scheme_str(), Some("http" | "https"))
                && matches!(uri.host(), Some("localhost" | "127.0.0.1" | "[::1]"))
                && uri.authority().map(|a| a.as_str()) == host
        }) {
            return StatusCode::FORBIDDEN.into_response();
        }
    }
    let body = match body {
        Ok(Json(value)) => value,
        Err(rejection) => {
            return (
                rejection.status(),
                Json(mcp::error(Value::Null, -32700, "Invalid JSON")),
            )
                .into_response();
        }
    };
    let reply = mcp::handle_mcp_request(gateway, body).await;
    if reply.is_null() {
        StatusCode::ACCEPTED.into_response()
    } else {
        Json(reply).into_response()
    }
}

async fn spawn(
    State(gateway): Gateway,
    Json(req): Json<SpawnRequest>,
) -> ApiResult<Json<SessionRecord>> {
    Ok(Json(gateway.spawn_session(req).await?))
}

async fn sessions(
    State(gateway): Gateway,
    Query(q): Query<SessionsQuery>,
) -> ApiResult<Json<Vec<SessionRecord>>> {
    Ok(Json(gateway.list_sessions(q.include_closed).await?))
}

async fn session(
    State(gateway): Gateway,
    Path(id): Path<SessionId>,
) -> ApiResult<Json<SessionRecord>> {
    Ok(Json(gateway.get_session(&id).await?.ok_or_else(|| {
        SpindleError::NotFound("Session not found".into())
    })?))
}

// Session-scoped routes get their identity from the path. A conflicting body ID is an input error.
fn scoped<T: DeserializeOwned>(id: SessionId, mut body: Value) -> ApiResult<T> {
    let fields = body
        .as_object_mut()
        .ok_or_else(|| SpindleError::InvalidInput("Expected an object".into()))?;
    if fields
        .get("session_id")
        .is_some_and(|v| v.as_str() != Some(id.as_str()))
    {
        return Err(SpindleError::InvalidInput("Session IDs do not match".into()).into());
    }
    fields.insert("session_id".into(), json!(id));
    serde_json::from_value(body).map_err(|e| SpindleError::InvalidInput(e.to_string()).into())
}

async fn post_message(
    State(gateway): Gateway,
    Path(id): Path<SessionId>,
    Json(body): Json<Value>,
) -> ApiResult<Json<ContextEntry>> {
    let input: PostInput = scoped(id, body)?;
    let cfg = gateway.config();
    let req = input
        .into_request(cfg.copy.locale.as_deref(), cfg.attachment_dir.as_deref())
        .await?;
    Ok(Json(gateway.post_message(req).await?))
}

async fn approve(
    State(gateway): Gateway,
    Path(id): Path<SessionId>,
    Json(body): Json<Value>,
) -> ApiResult<Json<()>> {
    gateway.approve_for(&id, scoped(id.clone(), body)?).await?;
    Ok(Json(()))
}

#[derive(Deserialize)]
struct Page {
    after_entry_id: Option<EntryId>,
    kinds: Option<String>,
    limit: Option<usize>,
}

async fn context(
    State(gateway): Gateway,
    Path(session_id): Path<SessionId>,
    Query(q): Query<Page>,
) -> ApiResult<Json<Vec<ContextEntry>>> {
    let kinds = parse_csv_enum(q.kinds.as_deref(), "Unknown context entry kind")?;
    Ok(Json(
        gateway
            .get_context(ContextQuery {
                session_id,
                after_entry_id: q.after_entry_id,
                kinds,
                limit: q.limit,
            })
            .await?,
    ))
}

#[derive(Deserialize)]
struct WaitParams {
    after_seq: Option<EventSeq>,
    kinds: Option<String>,
    timeout_secs: Option<u64>,
}

async fn wait_session(
    State(gateway): Gateway,
    Path(session_id): Path<SessionId>,
    Query(q): Query<WaitParams>,
) -> ApiResult<Json<WaitResult>> {
    let kinds = parse_csv_enum(q.kinds.as_deref(), "Unknown event kind")?;
    Ok(Json(
        gateway
            .wait_for_event(WaitRequest {
                session_id,
                after_seq: q.after_seq.unwrap_or(0),
                kinds,
                timeout_secs: q.timeout_secs,
            })
            .await?,
    ))
}

fn parse_csv_enum<T: DeserializeOwned>(
    raw: Option<&str>,
    err_message: &str,
) -> SpindleResult<Vec<T>> {
    raw.unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|item| {
            serde_json::from_value(json!(item))
                .map_err(|_| SpindleError::InvalidInput(format!("{err_message}: '{item}'")))
        })
        .collect()
}

async fn close(
    State(gateway): Gateway,
    Path(id): Path<SessionId>,
    body: Option<Json<Value>>,
) -> ApiResult<Json<()>> {
    gateway
        .close_session(scoped(
            id,
            body.map(|Json(v)| v).unwrap_or_else(|| json!({})),
        )?)
        .await?;
    Ok(Json(()))
}

#[derive(Deserialize)]
struct EventParams {
    session_id: Option<SessionId>,
    after_seq: Option<EventSeq>,
    kinds: Option<String>,
    limit: Option<usize>,
    stream: Option<String>,
}

async fn events(
    State(gateway): Gateway,
    headers: HeaderMap,
    Query(q): Query<EventParams>,
) -> ApiResult<Response> {
    let kinds = q
        .kinds
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|kind| {
            serde_json::from_value(json!(kind))
                .map_err(|_| SpindleError::InvalidInput("Unknown event kind".into()))
        })
        .collect::<SpindleResult<_>>()?;
    let wants_stream = match q.stream.as_deref() {
        Some("true" | "1") => true,
        Some("false" | "0") | None => false,
        _ => return Err(SpindleError::InvalidInput("Invalid stream flag".into()).into()),
    } || headers
        .get_all(header::ACCEPT)
        .iter()
        .any(|v| v.to_str().is_ok_and(|s| s.contains("text/event-stream")));
    let mut query = EventQuery {
        session_id: q.session_id,
        after_seq: q.after_seq.unwrap_or(0),
        kinds,
        limit: q.limit,
    };
    if !wants_stream {
        return Ok(Json(gateway.query_events(query).await?).into_response());
    }
    if let Some(last_id) = headers.get("last-event-id") {
        let seq = last_id
            .to_str()
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or_else(|| SpindleError::InvalidInput("Invalid event ID".into()))?;
        query.after_seq = query.after_seq.max(seq);
    }
    let receiver = BroadcastStream::new(gateway.subscribe_events());
    let mut feed = EventFeed {
        gateway,
        receiver,
        remaining: query.limit,
        query,
        replay: true,
        page: VecDeque::new(),
    };
    feed.read_page().await?;
    let stream = stream::try_unfold(feed, |mut feed| async move {
        let Some(event) = feed.next().await? else {
            return Ok::<_, SpindleError>(None);
        };
        let kind = serde_json::to_value(event.kind).expect("event kind");
        let frame = Event::default()
            .event(kind.as_str().expect("event kind name"))
            .id(event.seq.to_string())
            .json_data(event)
            .map_err(|e| SpindleError::Internal(e.to_string()))?;
        Ok(Some((frame, feed)))
    });
    Ok(Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response())
}

struct EventFeed {
    gateway: Arc<SpindleGateway>,
    receiver: BroadcastStream<SpindleEvent>,
    query: EventQuery,
    remaining: Option<usize>,
    replay: bool,
    page: VecDeque<SpindleEvent>,
}

impl EventFeed {
    async fn read_page(&mut self) -> SpindleResult<()> {
        let limit = self.remaining.unwrap_or(256).min(256);
        if limit == 0 {
            self.replay = false;
            return Ok(());
        }
        self.page = self
            .gateway
            .query_events(EventQuery {
                limit: Some(limit),
                ..self.query.clone()
            })
            .await?
            .into();
        if let Some(n) = &mut self.remaining {
            *n = n.saturating_sub(self.page.len());
        }
        self.replay = !self.page.is_empty() && self.remaining != Some(0);
        Ok(())
    }

    async fn next(&mut self) -> SpindleResult<Option<SpindleEvent>> {
        loop {
            let event = if let Some(event) = self.page.pop_front() {
                event
            } else if self.replay {
                self.read_page().await?;
                continue;
            } else {
                match self.receiver.next().await {
                    Some(Ok(event)) => event,
                    None => return Ok(None),
                    Some(Err(_lagged)) => {
                        // Recover the missing interval from the same durable, filtered event log.
                        self.replay = true;
                        self.remaining = None;
                        continue;
                    }
                }
            };
            if event.seq > self.query.after_seq
                && self
                    .query
                    .session_id
                    .as_ref()
                    .is_none_or(|id| id == &event.session_id)
                && (self.query.kinds.is_empty() || self.query.kinds.contains(&event.kind))
            {
                self.query.after_seq = event.seq;
                return Ok(Some(event));
            }
        }
    }
}
