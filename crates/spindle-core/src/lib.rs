pub mod error;
pub mod ids;
pub mod im;
pub mod model;
pub mod node;
pub mod runtime;
pub mod store;
pub mod terminal;
pub mod transcript;

pub use error::{SpindleError, SpindleResult};
pub use ids::{ApprovalId, EntryId, EventSeq, ImPlatform, QuestionId, SessionId};
pub use im::{
    ApprovalCardSpec, AskUserQuestionSpec, BotIdentity, CreateThreadRequest, ImPluginConfig,
    ImTransport, InboundImEvent, OutboundMessage, StreamCardHandle, StreamSegment, StreamToolStep,
    StreamTurn, ToolStepStatus,
};
pub use model::{
    Actor, ActorKind, AgentPreset, ApprovalDecision, ApprovalOption, ApprovalRecord,
    ApprovalStatus, Attachment, ContextEntry, ContextEntryKind, CopyOverrides, EventKind,
    EventQuery, Mention, NewContextEntry, QuestionAnswer, QuestionOption, SessionRecord,
    SessionState, SpindleEvent, ThreadRef, ThreadTarget,
};
pub use node::{LOCAL_NODE_ID, NodeInfo, NodeRegistry, NodeStatus, default_local_node_id};
pub use runtime::{
    AgentEvent, AgentRuntime, AgentSessionHandle, RuntimeHookEvent, RuntimeInteractRequest,
    RuntimeInteractResponse, SpawnAgentSpec,
};
pub use store::SpindleStore;
