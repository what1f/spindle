use crate::engine::SpindleGateway;
use axum::{Json, Router, routing::get};
use serde_json::{Value, json};
use std::sync::Arc;

pub fn build_router(gateway: Arc<SpindleGateway>) -> Router {
    Router::new()
        .route("/api/v1/health", get(health))
        .with_state(gateway)
}

async fn health() -> Json<Value> {
    Json(json!({ "ok": true, "service": "spindle" }))
}
