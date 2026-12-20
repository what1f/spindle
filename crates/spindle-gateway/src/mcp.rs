//! Stateless Streamable HTTP MCP, protocol version 2025-03-26.

use crate::engine::*;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use spindle_core::{ContextEntryKind, EventKind, EventQuery, SpindleError};
use std::sync::Arc;

#[derive(Default, Deserialize)]
pub(crate) struct SessionsQuery {
    #[serde(default)]
    pub include_closed: bool,
}

pub async fn handle_mcp_request(gateway: Arc<SpindleGateway>, body: Value) -> Value {
    match body {
        Value::Array(items) if !items.is_empty() => {
            let mut replies = Vec::new();
            for item in items {
                let reply = request(&gateway, item).await;
                if !reply.is_null() {
                    replies.push(reply);
                }
            }
            if replies.is_empty() {
                Value::Null
            } else {
                Value::Array(replies)
            }
        }
        value => request(&gateway, value).await,
    }
}

pub(crate) fn error(id: Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

async fn request(gateway: &Arc<SpindleGateway>, body: Value) -> Value {
    let method = body.get("method").and_then(Value::as_str);
    let id = body.get("id");
    if body["jsonrpc"] != "2.0"
        || method.is_none()
        || id.is_some_and(|v| !(v.is_string() || v.is_i64() || v.is_u64()))
    {
        return error(Value::Null, -32600, "Invalid request");
    }
    let Some(id) = id else { return Value::Null };
    let result = match method.unwrap() {
        "initialize" => json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{}},
            "serverInfo":{"name":"spindle","version":env!("CARGO_PKG_VERSION")}}),
        "notifications/initialized" => Value::Null,
        "ping" => json!({}),
        "tools/list" => json!({"tools": tool_schemas()}),
        "tools/call" => {
            let params = &body["params"];
            let Some(name) = params["name"].as_str() else {
                return error(id.clone(), -32602, "Missing tool name");
            };
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !args.is_object() {
                return error(id.clone(), -32602, "Expected an arguments object");
            }
            match call(gateway, name, args).await {
                Ok(value) => tool_result(value, false),
                Err(CallError::Params(message)) => return error(id.clone(), -32602, &message),
                Err(CallError::Domain(err)) => tool_result(
                    json!({
                        "error": crate::http::public_message(&err),
                        "code": crate::http::error_code(&err),
                    }),
                    true,
                ),
            }
        }
        _ => return error(id.clone(), -32601, "Method not found"),
    };
    json!({"jsonrpc":"2.0","id":id,"result":result})
}

fn tool_result(value: Value, is_error: bool) -> Value {
    json!({"content":[{"type":"text","text":serde_json::to_string_pretty(&value).expect("JSON value")}],"isError":is_error})
}

enum CallError {
    Params(String),
    Domain(SpindleError),
}

impl From<SpindleError> for CallError {
    fn from(err: SpindleError) -> Self {
        Self::Domain(err)
    }
}

fn args<T: DeserializeOwned>(value: Value) -> Result<T, CallError> {
    serde_json::from_value(value).map_err(|e| CallError::Params(e.to_string()))
}

fn output<T: Serialize>(result: T) -> Result<Value, CallError> {
    serde_json::to_value(result)
        .map_err(|e| CallError::Domain(SpindleError::Internal(e.to_string())))
}

async fn call(gateway: &Arc<SpindleGateway>, name: &str, input: Value) -> Result<Value, CallError> {
    match name {
        "spindle_nodes" => output(gateway.list_nodes().await),
        "spindle_agents" => Ok(gateway.list_agents_with_nodes().await),
        "spindle_cancel" => {
            #[derive(Deserialize)]
            struct CancelRequest {
                session_id: spindle_core::SessionId,
            }
            output(
                gateway
                    .cancel_turn(&args::<CancelRequest>(input)?.session_id)
                    .await?,
            )
        }
        "spindle_ask_user" => output(gateway.ask_user(args(input)?).await?),
        "spindle_spawn" => output(gateway.spawn_session(args(input)?).await?),
        "spindle_post" => {
            let post: PostInput = args(input)?;
            let cfg = gateway.config();
            let req = post
                .into_request(cfg.copy.locale.as_deref(), cfg.attachment_dir.as_deref())
                .await?;
            output(gateway.post_message(req).await?)
        }
        "spindle_approve" => output(gateway.approve(args(input)?).await?),
        "spindle_context" => output(gateway.get_context(args(input)?).await?),
        "spindle_events" => output(gateway.query_events(args::<EventQuery>(input)?).await?),
        "spindle_wait" => output(gateway.wait_for_event(args(input)?).await?),
        "spindle_sessions" => output(
            gateway
                .list_sessions(args::<SessionsQuery>(input)?.include_closed)
                .await?,
        ),
        "spindle_close" => output(gateway.close_session(args(input)?).await?),
        _ => Err(CallError::Params("Unknown tool".into())),
    }
}

fn tool_schemas() -> Value {
    let string = json!({"type":"string"});
    let boolean = json!({"type":"boolean"});
    let limit = json!({"type":"integer","minimum":0});
    let strings = json!({"type":"array","items":string});
    let kinds = json!({"type":"array","items":{"type":"string","enum":[EventKind::SessionCreated,
        EventKind::StateChanged, EventKind::MessagePosted, EventKind::Mentioned, EventKind::ApprovalRequested,
        EventKind::ApprovalResolved, EventKind::QuestionAsked, EventKind::QuestionAnswered, EventKind::TurnCancelled, EventKind::TurnCompleted, EventKind::SessionFailed, EventKind::SessionClosed]}});
    let context_kinds = json!({"type":"array","items":{"type":"string","enum":[
        ContextEntryKind::Message, ContextEntryKind::ToolCall, ContextEntryKind::ApprovalRequest,
        ContextEntryKind::ApprovalResolution, ContextEntryKind::Question,
        ContextEntryKind::QuestionAnswer, ContextEntryKind::SystemNote]}});
    let actor = json!({"type":"object","properties":{"kind":{"enum":["human","host_bot","worker_agent","system"]},
        "id":string,"name":string},"required":["kind","id","name"]});
    let mention = json!({"type":"object","properties":{"id":string,"name":string,"is_worker":boolean},"required":["id","name"]});
    let attachments = json!({"type":"array","items":{"oneOf":[string,{"type":"object",
        "properties":{"filename":string,"local_path":string,"mime_type":{"type":["string","null"]},
        "size_bytes":{"type":["integer","null"],"minimum":0},"im_file_key":{"type":["string","null"]}},
        "required":["filename","local_path"]}]}});
    let target = json!({"oneOf":[
        {"type":"object","properties":{"kind":{"const":"group"},"chat_id":string},"required":["kind","chat_id"]},
        {"type":"object","properties":{"kind":{"const":"direct_user"},"owner_open_id":string,
        "collaborator_open_ids":strings,"p2p_chat_id":string},"required":["kind","owner_open_id"]}]});
    let tool = |name: &str, description: &str, properties: Value, required: &[&str]| json!({"name":name,"description":description,"inputSchema":{"type":"object","properties":properties,"required":required}});
    let question_option = json!({"type":"object","properties":{"id":string,"label":string,"description":string},"required":["id","label"]});
    json!([
        tool(
            "spindle_nodes",
            "List online execution nodes (local and connected remote nodes) and their agents.",
            json!({}),
            &[]
        ),
        tool(
            "spindle_agents",
            "List configured agent presets across local and connected nodes.",
            json!({}),
            &[]
        ),
        tool(
            "spindle_cancel",
            "Cancel the current turn.",
            json!({"session_id":string}),
            &["session_id"]
        ),
        tool(
            "spindle_ask_user",
            "Ask a question and wait for an answer.",
            json!({"session_id":string,"title":string,"prompt":string,
                   "options":{"type":"array","items":question_option},"multi_select":boolean,
                   "allow_free_text":boolean,"placeholder":string,"timeout_secs":limit}),
            &["session_id", "prompt"]
        ),
        tool(
            "spindle_spawn",
            "Start or attach a worker session (acp, herdr, or rex) in a new thread.",
            json!({"node":string,"agent":string,"title":string,"target":target,"platform":{"enum":["feishu","slack","discord","mock"]},
            "cwd":string,"runtime":{"type":"string","enum":["acp","herdr","rex"]},
            "attach_ref":string,"enable_hooks":boolean,
            "command":string,"args":strings,"extra_args":strings,"model":string,"env":{"type":"object","additionalProperties":string},
            "prompt":string,"watch_events":kinds,"notify_mentions":{"type":"array","items":mention},
            "initiated_by":actor,"metadata":{}}),
            &["cwd"]
        ),
        tool(
            "spindle_post",
            "Post to a thread. Mention the worker to start a turn.",
            json!({"session_id":string,"text":string,
            "attachments":attachments,"sender":actor,"mentions":{"type":"array","items":mention},"mention_worker":boolean,"interrupt":boolean}),
            &["session_id", "text"]
        ),
        tool(
            "spindle_approve",
            "Resolve a pending approval.",
            json!({"approval_id":string,"option_id":string,
            "cancelled":boolean,"resolved_by":actor}),
            &["approval_id", "option_id"]
        ),
        tool(
            "spindle_context",
            "Read a session's context in order. Pass kinds=[\"message\"] to omit tool call noise.",
            json!({"session_id":string,"after_entry_id":{"type":"integer"},"kinds":context_kinds,"limit":limit}),
            &["session_id"]
        ),
        tool(
            "spindle_events",
            "Read events after a sequence number.",
            json!({"session_id":string,"after_seq":limit,
            "kinds":kinds,"limit":limit}),
            &[]
        ),
        tool(
            "spindle_wait",
            "Wait until a session emits a matching event (defaults to turn_completed, approval_requested, question_asked, session_failed, session_closed) and return the event, current session state, and latest worker reply.",
            json!({"session_id":string,"after_seq":limit,"kinds":kinds,"timeout_secs":limit}),
            &["session_id"]
        ),
        tool(
            "spindle_sessions",
            "List sessions.",
            json!({"include_closed":boolean}),
            &[]
        ),
        tool(
            "spindle_close",
            "Close a worker session.",
            json!({"session_id":string,"summary":string}),
            &["session_id"]
        )
    ])
}
