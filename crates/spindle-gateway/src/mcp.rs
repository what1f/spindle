//! Streamable HTTP MCP JSON-RPC 2.0 handler (`/mcp`).

use crate::engine::SpindleGateway;
use serde_json::{Value, json};
use std::sync::Arc;

pub async fn handle_mcp_request(_gateway: Arc<SpindleGateway>, _body: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": Value::Null,
        "error": { "code": -32601, "message": "MCP endpoint not implemented yet" }
    })
}
