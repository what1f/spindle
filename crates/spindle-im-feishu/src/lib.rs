//! Feishu worker bot transport.
mod cardkit;
mod client;
mod inbound;
pub mod setup;
mod ws;

pub use setup::{
    CapabilityStatus, FeishuDomain, FeishuRegistrar, FeishuRegistration,
    FeishuRegistrationCredential, FeishuRegistrationPoll, REQUIRED_EVENTS, REQUIRED_TENANT_SCOPES,
    capability_gaps,
};

use std::{path::PathBuf, sync::Arc};

use async_trait::async_trait;
use client::{Client, field, required};
use serde_json::json;
use spindle_core::{
    ApprovalCardSpec, AskUserQuestionSpec, BotIdentity, CopyOverrides, CreateThreadRequest,
    ImPlatform, ImTransport, InboundImEvent, OutboundMessage, SpindleError, SpindleResult,
    StreamCardHandle, ThreadRef, ThreadTarget,
};
use tokio::sync::{Mutex, mpsc};

#[derive(Clone, serde::Deserialize)]
pub struct FeishuConfig {
    pub app_id: String,
    pub app_secret: String,
    /// Defaults to https://open.feishu.cn.
    #[serde(default = "default_base_url")]
    pub base_url: String,
    #[serde(default)]
    pub copy: CopyOverrides,
    #[serde(default)]
    pub attachment_dir: Option<PathBuf>,
}

impl std::fmt::Debug for FeishuConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeishuConfig")
            .field("app_id", &self.app_id)
            .finish_non_exhaustive()
    }
}

fn default_base_url() -> String {
    "https://open.feishu.cn".into()
}

impl Default for FeishuConfig {
    fn default() -> Self {
        Self::new("", "")
    }
}

impl FeishuConfig {
    pub fn new(app_id: impl Into<String>, app_secret: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            app_secret: app_secret.into(),
            base_url: default_base_url(),
            copy: CopyOverrides::default(),
            attachment_dir: None,
        }
    }

    pub fn with_copy(mut self, copy: CopyOverrides) -> Self {
        self.copy = copy;
        self
    }
}

pub struct FeishuTransport {
    client: Arc<Client>,
    listener: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl FeishuTransport {
    pub fn new(config: FeishuConfig) -> SpindleResult<Self> {
        Ok(Self {
            client: Arc::new(Client::new(config)?),
            listener: Mutex::default(),
        })
    }
}

impl Drop for FeishuTransport {
    fn drop(&mut self) {
        if let Some(listener) = self.listener.get_mut().take() {
            listener.abort();
        }
    }
}

#[async_trait]
impl ImTransport for FeishuTransport {
    fn platform(&self) -> ImPlatform {
        ImPlatform::Feishu
    }

    async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        self.client.bot_identity().await
    }

    async fn start_inbound(&self, tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()> {
        let mut listener = self.listener.lock().await;
        if listener.as_ref().is_some_and(|task| !task.is_finished()) {
            return Err(SpindleError::Conflict(
                "Feishu listener is already running".into(),
            ));
        }
        *listener = Some(ws::start(self.client.clone(), self.bot_identity().await?, tx).await?);
        Ok(())
    }

    async fn create_thread(&self, req: CreateThreadRequest) -> SpindleResult<ThreadRef> {
        let (chat_id, recipient) = match &req.target {
            ThreadTarget::Group { chat_id } => (chat_id.clone(), None),
            ThreadTarget::DirectUser {
                owner_open_id,
                collaborator_open_ids,
                p2p_chat_id,
            } => {
                let chat_id = match &req.existing_topic_group_id {
                    Some(id) => id.clone(),
                    None => {
                        self.client
                            .create_group(owner_open_id, collaborator_open_ids, &req.session_id)
                            .await?
                    }
                };
                let recipient = match p2p_chat_id {
                    Some(id) => ("chat_id", id),
                    None => ("open_id", owner_open_id),
                };
                (chat_id, Some(recipient))
            }
        };
        let root = self
            .client
            .send_card(
                "chat_id",
                &chat_id,
                cardkit::root(&req),
                req.session_id.as_str(),
            )
            .await
            .map_err(|err| match err {
                SpindleError::Im(msg) if msg.contains("not a member of the target chat") => {
                    SpindleError::Im(format!(
                        "{msg} (chat_id={chat_id}, worker_app_id={})",
                        self.client.app_id()
                    ))
                }
                other => other,
            })?;
        let root_message_id = required(&root, "message_id")?;
        let thread_id = field(&root, "thread_id")
            .unwrap_or(&root_message_id)
            .to_owned();
        let url = url::Url::parse_with_params(
            "https://applink.feishu.cn/client/chat/open",
            [("openChatId", &chat_id)],
        )
        .expect("valid Feishu applink")
        .to_string();
        let p2p_entry_message_id = if let Some((kind, id)) = recipient {
            let entry = self
                .client
                .send_card(
                    kind,
                    id,
                    cardkit::entry(&req.title, &url, self.client.copy()),
                    &format!("{}-entry", req.session_id),
                )
                .await?;
            Some(required(&entry, "message_id")?)
        } else {
            None
        };
        Ok(ThreadRef {
            platform: self.platform(),
            chat_id,
            root_message_id,
            thread_id,
            thread_url: Some(url),
            p2p_entry_message_id,
        })
    }

    async fn post_in_thread(
        &self,
        thread: &ThreadRef,
        msg: OutboundMessage,
    ) -> SpindleResult<String> {
        let mut last_attachment = None;
        for attachment in &msg.attachments {
            last_attachment = Some(
                self.client
                    .reply_attachment(&thread.root_message_id, attachment)
                    .await?,
            );
        }
        if msg.text.is_empty()
            && let Some(id) = last_attachment
        {
            return Ok(id);
        }

        let mut lines = Vec::new();
        if let Some(label) = msg.author_label.filter(|s| !s.trim().is_empty()) {
            lines.push(format!("[{label}]"));
        }
        if !msg.mentions.is_empty() {
            fn escape(value: &str) -> String {
                value
                    .replace('&', "&amp;")
                    .replace('"', "&quot;")
                    .replace('<', "&lt;")
                    .replace('>', "&gt;")
            }
            lines.push(
                msg.mentions
                    .iter()
                    .map(|m| format!("<at user_id=\"{}\">{}</at>", escape(&m.id), escape(&m.name)))
                    .collect::<Vec<_>>()
                    .join(" "),
            );
        }
        if !msg.text.is_empty() {
            lines.push(msg.text);
        }
        self.client
            .reply(
                &thread.root_message_id,
                "text",
                json!({"text":lines.join("\n")}),
            )
            .await
    }

    async fn start_stream_card(
        &self,
        thread: &ThreadRef,
        title: &str,
        initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>> {
        cardkit::start(
            self.client.clone(),
            &thread.root_message_id,
            title,
            initial_markdown,
        )
        .await
    }

    async fn post_approval_card(
        &self,
        thread: &ThreadRef,
        spec: ApprovalCardSpec,
    ) -> SpindleResult<String> {
        self.client
            .reply(
                &thread.root_message_id,
                "interactive",
                cardkit::approval(&spec, self.client.copy()),
            )
            .await
    }

    async fn update_approval_card(
        &self,
        _thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.client
            .patch_card(message_id, cardkit::resolved(title, resolution_markdown))
            .await
    }

    async fn post_question_card(
        &self,
        thread: &ThreadRef,
        spec: AskUserQuestionSpec,
    ) -> SpindleResult<String> {
        self.client
            .reply(
                &thread.root_message_id,
                "interactive",
                cardkit::question(&spec, self.client.copy()),
            )
            .await
    }

    async fn update_question_card(
        &self,
        _thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.client
            .patch_card(message_id, cardkit::resolved(title, resolution_markdown))
            .await
    }
}
