pub mod error;
pub mod ids;
pub mod im;
pub mod model;
pub mod runtime;
pub mod store;
pub mod terminal;

pub use error::{SpindleError, SpindleResult};
pub use ids::{ApprovalId, EntryId, EventSeq, ImPlatform, SessionId};
pub use im::{
    ApprovalCardSpec, BotIdentity, CreateThreadRequest, ImTransport, InboundImEvent,
    OutboundMessage, StreamCardHandle,
};
pub use model::{
    Actor, ActorKind, ApprovalDecision, ApprovalOption, ApprovalRecord, ApprovalStatus,
    ContextEntry, ContextEntryKind, EventKind, EventQuery, Mention, NewContextEntry, SessionRecord,
    SessionState, SpindleEvent, ThreadRef, ThreadTarget,
};
pub use runtime::{AgentEvent, AgentRuntime, AgentSessionHandle, RuntimeHookEvent, SpawnAgentSpec};
pub use store::SpindleStore;
