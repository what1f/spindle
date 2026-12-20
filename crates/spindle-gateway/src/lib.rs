//! Spindle unified gateway engine, event bus, Streamable HTTP MCP server, and HTTP/SSE API.
//!
//! Architectural invariant: `spindle-gateway` depends ONLY on `spindle-core` traits and never
//! imports concrete store, runtime, or IM adapter crates.

mod copy;

pub mod engine;
pub mod http;
pub mod mcp;

pub use engine::{
    AnswerQuestionRequest, ApproveRequest, AskUserRequest, CloseRequest, ConfigReloader,
    ContextQuery, GatewayConfig, PostRequest, ReconcileReport, SpawnRequest, SpindleGateway,
    WaitRequest, WaitResult,
};
pub use http::{build_router, build_router_with_options};
