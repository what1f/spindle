use serde::{Deserialize, Serialize};
use serde_json::Value;
use spindle_core::{
    Actor, AgentPreset, ApprovalId, Attachment, ContextEntryKind, CopyOverrides, EntryId,
    EventKind, EventSeq, ImPlatform, Mention, QuestionId, QuestionOption, SessionId, SessionRecord,
    SpindleEvent, ThreadTarget,
};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub agents: BTreeMap<String, AgentPreset>,
    pub default_agent: Option<String>,
    pub default_platform: Option<ImPlatform>,
    pub default_target: Option<ThreadTarget>,
    pub copy: CopyOverrides,
    pub default_agent_command: String,
    pub default_agent_args: Vec<String>,
    pub default_model: Option<String>,
    /// Optional local HTTP base URL (e.g. `http://127.0.0.1:7841`) used to build
    /// per-session hook callback URLs when `enable_hooks` is requested.
    pub hook_base_url: Option<String>,
    /// Optional Bearer token injected as `SPINDLE_HOOK_TOKEN` for local hook callbacks.
    pub hook_token: Option<String>,
    /// Optional local directory where inline uploaded attachments are persisted.
    pub attachment_dir: Option<std::path::PathBuf>,
    /// Logical ID of the local execution node (defaults to `"local"`).
    pub local_node_id: String,
    /// Whether this server instance also executes agents locally (`false` for `--hub-only`).
    pub local_node_enabled: bool,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            agents: BTreeMap::new(),
            default_agent: None,
            default_platform: None,
            default_target: None,
            copy: CopyOverrides::default(),
            default_agent_command: "jimu".into(),
            default_agent_args: vec!["acp".into()],
            default_model: None,
            hook_base_url: None,
            hook_token: None,
            attachment_dir: None,
            local_node_id: spindle_core::LOCAL_NODE_ID.into(),
            local_node_enabled: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpawnRequest {
    #[serde(default)]
    pub platform: Option<ImPlatform>,
    /// Optional target execution node (`local` or remote node ID).
    #[serde(default)]
    pub node: Option<String>,
    pub agent: Option<String>,
    pub title: Option<String>,
    pub target: Option<ThreadTarget>,
    pub cwd: String,
    /// Optional runtime selector (`acp`, `herdr`, `rex`). Defaults to gateway default runtime.
    #[serde(default)]
    pub runtime: Option<String>,
    /// Optional existing terminal/block reference to attach instead of spawning a new process.
    #[serde(default)]
    pub attach_ref: Option<String>,
    /// Opt-in temporary session-scoped hook enhancement (defaults to false).
    #[serde(default)]
    pub enable_hooks: Option<bool>,
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Option<Vec<String>>,
    #[serde(default)]
    pub extra_args: Vec<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub prompt: Option<String>,
    #[serde(default)]
    pub watch_events: Vec<EventKind>,
    #[serde(default)]
    pub notify_mentions: Vec<Mention>,
    #[serde(default)]
    pub initiated_by: Option<Actor>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostRequest {
    pub session_id: SessionId,
    pub text: String,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default)]
    pub sender: Option<Actor>,
    #[serde(default)]
    pub mentions: Vec<Mention>,
    /// If true, explicitly @-mentions the attached Worker Bot so it naturally triggers a turn.
    #[serde(default)]
    pub mention_worker: bool,
    #[serde(default)]
    pub interrupt: bool,
}

/// HTTP and MCP also accept local paths in the attachment array.
#[derive(Deserialize)]
pub(crate) struct PostInput {
    #[serde(default)]
    attachments: Vec<AttachmentInput>,
    #[serde(flatten)]
    request: PostRequest,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AttachmentInput {
    Path(std::path::PathBuf),
    Inline {
        filename: String,
        content_base64: String,
        #[serde(default)]
        mime_type: Option<String>,
    },
    File(Attachment),
}

impl PostInput {
    pub(crate) async fn into_request(
        self,
        locale: Option<&str>,
        attachment_dir: Option<&std::path::Path>,
    ) -> spindle_core::SpindleResult<PostRequest> {
        let mut request = self.request;
        let invalid = || {
            spindle_core::SpindleError::InvalidInput(
                crate::copy::text(locale).invalid_attachment.into(),
            )
        };
        for input in self.attachments {
            let attachment = match input {
                AttachmentInput::File(file) => file,
                AttachmentInput::Inline {
                    filename,
                    content_base64,
                    mime_type,
                } => {
                    use base64::Engine as _;
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(content_base64.trim())
                        .map_err(|_| invalid())?;
                    let safe_name: String = std::path::Path::new(&filename)
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("attachment")
                        .chars()
                        .map(|c| {
                            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                                c
                            } else {
                                '_'
                            }
                        })
                        .collect();
                    let safe_name = if safe_name.is_empty() || safe_name == "." || safe_name == ".."
                    {
                        "attachment".to_owned()
                    } else {
                        safe_name
                    };
                    let dir = attachment_dir
                        .map(std::path::Path::to_path_buf)
                        .unwrap_or_else(|| std::env::temp_dir().join("spindle-attachments"))
                        .join("uploads");
                    tokio::fs::create_dir_all(&dir)
                        .await
                        .map_err(|_| invalid())?;
                    let path = dir.join(format!("{}_{}", uuid::Uuid::new_v4().simple(), safe_name));
                    tokio::fs::write(&path, &bytes)
                        .await
                        .map_err(|_| invalid())?;
                    Attachment {
                        filename: safe_name,
                        local_path: path.into_os_string().into_string().map_err(|_| invalid())?,
                        mime_type,
                        size_bytes: Some(bytes.len() as u64),
                        im_file_key: None,
                    }
                }
                AttachmentInput::Path(path) => {
                    let filename = path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .ok_or_else(invalid)?
                        .to_owned();
                    let path = tokio::fs::canonicalize(path).await.map_err(|_| invalid())?;
                    let metadata = tokio::fs::metadata(&path).await.map_err(|_| invalid())?;
                    if !metadata.is_file() {
                        return Err(invalid());
                    }
                    Attachment {
                        filename,
                        local_path: path.into_os_string().into_string().map_err(|_| invalid())?,
                        mime_type: None,
                        size_bytes: Some(metadata.len()),
                        im_file_key: None,
                    }
                }
            };
            request.attachments.push(attachment);
        }
        Ok(request)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApproveRequest {
    pub approval_id: ApprovalId,
    pub option_id: String,
    #[serde(default)]
    pub cancelled: bool,
    #[serde(default)]
    pub resolved_by: Option<Actor>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ContextQuery {
    pub session_id: SessionId,
    #[serde(default)]
    pub after_entry_id: Option<EntryId>,
    #[serde(default)]
    pub kinds: Vec<ContextEntryKind>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct WaitRequest {
    pub session_id: SessionId,
    #[serde(default)]
    pub after_seq: EventSeq,
    #[serde(default)]
    pub kinds: Vec<EventKind>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WaitResult {
    pub timed_out: bool,
    pub event: Option<SpindleEvent>,
    pub session: SessionRecord,
    #[serde(default)]
    pub last_worker_message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloseRequest {
    pub session_id: SessionId,
    #[serde(default)]
    pub summary: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AskUserRequest {
    pub session_id: SessionId,
    pub title: Option<String>,
    pub prompt: String,
    #[serde(default)]
    pub options: Vec<QuestionOption>,
    #[serde(default)]
    pub multi_select: bool,
    #[serde(default)]
    pub allow_free_text: bool,
    pub placeholder: Option<String>,
    pub timeout_secs: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnswerQuestionRequest {
    pub question_id: QuestionId,
    #[serde(default)]
    pub selected_option_ids: Vec<String>,
    pub free_text: Option<String>,
    #[serde(default)]
    pub cancelled: bool,
    pub answered_by: Option<Actor>,
}
