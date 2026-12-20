use crate::error::SpindleResult;
use crate::ids::{ApprovalId, ImPlatform, QuestionId, SessionId};
use crate::model::{
    Actor, ApprovalOption, Attachment, Mention, QuestionOption, ThreadRef, ThreadTarget,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tokio::sync::mpsc;

/// Configuration for an external IM platform bridged over stdio JSON-RPC 2.0.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImPluginConfig {
    pub platform: ImPlatform,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotIdentity {
    pub platform: ImPlatform,
    pub bot_id: String,
    pub bot_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateThreadRequest {
    pub session_id: SessionId,
    pub target: ThreadTarget,
    /// Reusable dedicated topic group chat_id looked up from SpindleStore for `DirectUser` targets.
    #[serde(default)]
    pub existing_topic_group_id: Option<String>,
    pub title: String,
    pub subtitle: Option<String>,
    pub initial_prompt: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboundMessage {
    pub text: String,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    /// Optional author badge when mirroring a host bot message into the thread.
    #[serde(default)]
    pub author_label: Option<String>,
    /// Optional local file/image attachments to upload into the thread.
    #[serde(default)]
    pub attachments: Vec<Attachment>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApprovalCardSpec {
    pub session_id: SessionId,
    pub approval_id: ApprovalId,
    pub title: String,
    pub summary: String,
    #[serde(default)]
    pub details: Option<String>,
    pub options: Vec<ApprovalOption>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AskUserQuestionSpec {
    pub session_id: SessionId,
    pub question_id: QuestionId,
    pub title: String,
    pub prompt: String,
    #[serde(default)]
    pub options: Vec<QuestionOption>,
    #[serde(default)]
    pub multi_select: bool,
    #[serde(default)]
    pub allow_free_text: bool,
    #[serde(default)]
    pub placeholder: Option<String>,
}

/// Events delivered from the IM platform (via WebSocket / Socket Mode / Gateway) into the Gateway.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InboundImEvent {
    ThreadMessage {
        platform: ImPlatform,
        chat_id: String,
        /// Root message ID or platform thread ID used to locate the bound session.
        root_message_id: String,
        thread_id: Option<String>,
        message_id: String,
        sender: Actor,
        text: String,
        mentions: Vec<Mention>,
        #[serde(default)]
        attachments: Vec<Attachment>,
    },
    ApprovalAction {
        platform: ImPlatform,
        session_id: SessionId,
        approval_id: ApprovalId,
        option_id: String,
        operator: Actor,
    },
    QuestionAnswered {
        platform: ImPlatform,
        session_id: SessionId,
        question_id: QuestionId,
        #[serde(default)]
        selected_option_ids: Vec<String>,
        #[serde(default)]
        free_text: Option<String>,
        #[serde(default)]
        cancelled: bool,
        operator: Actor,
    },
}

/// Lifecycle status of a single tool invocation inside a streaming turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolStepStatus {
    Running,
    Completed,
    Failed,
}

/// A single tool call rendered inside a streaming turn's tool group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamToolStep {
    pub id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub status: ToolStepStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
}

/// Ordered timeline segment within an agent turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StreamSegment {
    Thinking {
        id: String,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        elapsed_ms: Option<u64>,
        #[serde(default)]
        done: bool,
    },
    Tools {
        id: String,
        steps: Vec<StreamToolStep>,
    },
    Markdown {
        id: String,
        text: String,
    },
}

/// Structured snapshot of a streaming or finalized agent turn.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamTurn {
    #[serde(default)]
    pub segments: Vec<StreamSegment>,
}

impl StreamTurn {
    /// Construct a turn containing a single markdown segment.
    pub fn from_markdown(text: impl Into<String>) -> Self {
        let text = text.into();
        if text.is_empty() {
            return Self::default();
        }
        Self {
            segments: vec![StreamSegment::Markdown {
                id: "seg_m_1".into(),
                text,
            }],
        }
    }

    /// Join all assistant markdown segments into a single document.
    pub fn answer_markdown(&self) -> String {
        self.segments
            .iter()
            .filter_map(|seg| match seg {
                StreamSegment::Markdown { text, .. } if !text.is_empty() => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    /// Plain-text preview (no Markdown punctuation) for chat list summaries.
    pub fn plain_summary(&self, max_chars: usize) -> String {
        let answer = self.answer_markdown();
        let source = if !answer.trim().is_empty() {
            answer
        } else {
            self.segments
                .iter()
                .rev()
                .find_map(|seg| match seg {
                    StreamSegment::Thinking { text, .. } if !text.trim().is_empty() => {
                        Some(text.clone())
                    }
                    StreamSegment::Tools { steps, .. } => {
                        steps.last().map(|step| step.title.clone())
                    }
                    _ => None,
                })
                .unwrap_or_default()
        };
        let cleaned: String = source
            .chars()
            .filter(|c| !matches!(c, '*' | '_' | '`' | '#' | '>' | '[' | ']' | '~'))
            .map(|c| if c.is_whitespace() { ' ' } else { c })
            .collect();
        let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
        if collapsed.chars().count() <= max_chars {
            collapsed
        } else {
            collapsed.chars().take(max_chars).collect()
        }
    }

    /// Compact flat markdown for IM platforms without collapsible panels.
    pub fn to_flat_markdown(&self, include_tools: bool) -> String {
        let mut parts = Vec::new();
        for seg in &self.segments {
            match seg {
                StreamSegment::Thinking { .. } => {}
                StreamSegment::Tools { steps, .. } if include_tools => {
                    let lines: Vec<String> = steps
                        .iter()
                        .map(|step| {
                            let mark = match step.status {
                                ToolStepStatus::Running => "…",
                                ToolStepStatus::Completed => "✓",
                                ToolStepStatus::Failed => "✗",
                            };
                            format!("{mark} {}", step.title)
                        })
                        .collect();
                    if !lines.is_empty() {
                        parts.push(lines.join("\n"));
                    }
                }
                StreamSegment::Tools { .. } => {}
                StreamSegment::Markdown { text, .. } if !text.is_empty() => {
                    parts.push(text.clone());
                }
                StreamSegment::Markdown { .. } => {}
            }
        }
        parts.join("\n\n")
    }
}

/// Handle for updating a single streaming progress card inside a thread.
#[async_trait]
pub trait StreamCardHandle: Send + Sync {
    fn message_id(&self) -> &str;

    /// Update structured turn timeline while the agent is streaming.
    async fn update(&self, turn: &StreamTurn) -> SpindleResult<()>;

    /// Finalize the card when a turn finishes, fails, or is cancelled.
    async fn finish(&self, title: &str, turn: &StreamTurn, status_tag: &str) -> SpindleResult<()>;
}

#[async_trait]
pub trait ImTransport: Send + Sync {
    fn platform(&self) -> ImPlatform;

    /// Return the Worker Bot identity (resolved on startup).
    async fn bot_identity(&self) -> SpindleResult<BotIdentity>;

    /// Start background inbound listener (e.g. Feishu WebSocket) pushing normalized events.
    async fn start_inbound(&self, tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()>;

    /// Create a new thread (reusing/creating dedicated topic group if `target` is `DirectUser`).
    async fn create_thread(&self, req: CreateThreadRequest) -> SpindleResult<ThreadRef>;

    /// Post a normal message inside an existing thread; returns platform message ID.
    async fn post_in_thread(
        &self,
        thread: &ThreadRef,
        msg: OutboundMessage,
    ) -> SpindleResult<String>;

    /// Open a streaming progress card inside the thread for an active turn.
    async fn start_stream_card(
        &self,
        thread: &ThreadRef,
        title: &str,
        initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>>;

    /// Post an interactive approval card in the thread; returns platform message ID.
    async fn post_approval_card(
        &self,
        thread: &ThreadRef,
        spec: ApprovalCardSpec,
    ) -> SpindleResult<String>;

    /// Update an approval card after it is resolved.
    async fn update_approval_card(
        &self,
        thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()>;

    /// Post an interactive AskUserQuestion card in the thread; returns platform message ID.
    async fn post_question_card(
        &self,
        thread: &ThreadRef,
        spec: AskUserQuestionSpec,
    ) -> SpindleResult<String> {
        let mut lines = vec![format!("**{}**", spec.title), spec.prompt];
        for opt in &spec.options {
            lines.push(format!("- {}", opt.label));
        }
        self.post_in_thread(
            thread,
            OutboundMessage {
                text: lines.join("\n"),
                mentions: Vec::new(),
                author_label: None,
                attachments: Vec::new(),
            },
        )
        .await
    }

    /// Update a question card after it is answered or cancelled.
    async fn update_question_card(
        &self,
        _thread: &ThreadRef,
        _message_id: &str,
        _title: &str,
        _resolution_markdown: &str,
    ) -> SpindleResult<()> {
        Ok(())
    }

    /// Optionally update the P2P entry card or thread status on close.
    async fn post_status_note(
        &self,
        thread: &ThreadRef,
        title: &str,
        body: &str,
    ) -> SpindleResult<String> {
        self.post_in_thread(
            thread,
            OutboundMessage {
                text: format!("**{title}**\n{body}"),
                mentions: Vec::new(),
                author_label: None,
                attachments: Vec::new(),
            },
        )
        .await
    }
}
