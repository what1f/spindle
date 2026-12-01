mod blocks;
mod client;
mod copy;
mod files;
mod inbound;
mod stream;
mod ws;

use async_trait::async_trait;
use blocks::{Card, title_or};
use client::SlackClient;
use copy::Copy;
use serde::{Deserialize, Serialize};
use serde_json::json;
use spindle_core::{
    ApprovalCardSpec, AskUserQuestionSpec, BotIdentity, CopyOverrides, CreateThreadRequest,
    ImPlatform, ImTransport, InboundImEvent, OutboundMessage, SpindleError, SpindleResult,
    StreamCardHandle, ThreadRef, ThreadTarget,
};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SlackConfig {
    /// Bot User OAuth Token (`xoxb-...`).
    pub bot_token: String,
    /// App-Level Token (`xapp-...`) with `connections:write` for Socket Mode.
    pub app_token: String,
    /// Optional Slack Web API base URL override (defaults to `https://slack.com/api`).
    #[serde(default)]
    pub api_base_url: Option<String>,
    /// Optional directory for downloaded inbound attachments.
    #[serde(default)]
    pub attachment_dir: Option<PathBuf>,
    /// Optional default channel ID when targeting a channel or fallback.
    #[serde(default)]
    pub default_channel_id: Option<String>,
    #[serde(default)]
    pub copy: CopyOverrides,
}

pub struct SlackTransport {
    client: Arc<SlackClient>,
}

impl SlackTransport {
    pub fn new(config: SlackConfig) -> SpindleResult<Self> {
        Ok(Self {
            client: Arc::new(SlackClient::new(config)?),
        })
    }

    fn copy(&self) -> Copy<'_> {
        Copy::new(&self.client.config.copy)
    }
}

#[async_trait]
impl ImTransport for SlackTransport {
    fn platform(&self) -> ImPlatform {
        ImPlatform::Slack
    }

    async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        Ok(self.client.identity().await?.bot.clone())
    }

    async fn start_inbound(&self, tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()> {
        ws::start(self.client.clone(), tx).await
    }

    async fn create_thread(&self, req: CreateThreadRequest) -> SpindleResult<ThreadRef> {
        let chat_id = match req.target {
            ThreadTarget::Group { chat_id } => chat_id,
            ThreadTarget::DirectUser { owner_open_id, .. } => {
                self.client.direct_channel(&owner_open_id).await?
            }
        };
        let body = [req.subtitle, req.initial_prompt]
            .into_iter()
            .flatten()
            .filter(|s| !s.trim().is_empty())
            .collect::<Vec<_>>()
            .join("\n\n");
        let ts = self
            .client
            .message(&chat_id, None, Card::new(&req.title, &body).payload())
            .await?;
        Ok(ThreadRef {
            platform: self.platform(),
            chat_id,
            root_message_id: ts.clone(),
            thread_id: ts,
            thread_url: None,
            p2p_entry_message_id: None,
        })
    }

    async fn post_in_thread(
        &self,
        thread: &ThreadRef,
        msg: OutboundMessage,
    ) -> SpindleResult<String> {
        let uploaded = self.client.upload_files(&msg.attachments, thread).await?;
        let mut tags = Vec::new();
        for mention in msg.mentions {
            let tag = format!("<@{}>", mention.id);
            if !msg.text.contains(&tag) && !tags.contains(&tag) {
                tags.push(tag);
            }
        }
        if !msg.text.trim().is_empty() {
            tags.push(msg.text);
        }
        if tags.is_empty() {
            return uploaded
                .ok_or_else(|| SpindleError::InvalidInput("Empty Slack message".into()));
        }
        let mut text = tags.join(" ");
        if let Some(label) = msg.author_label.filter(|s| !s.trim().is_empty()) {
            text = format!("*{label}*\n{text}");
        }
        self.client
            .message(
                &thread.chat_id,
                Some(&thread.thread_id),
                json!({"text":text}),
            )
            .await
    }

    async fn start_stream_card(
        &self,
        thread: &ThreadRef,
        title: &str,
        initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>> {
        Ok(Box::new(
            stream::Stream::start(self.client.clone(), thread, title, initial_markdown).await?,
        ))
    }

    async fn post_approval_card(
        &self,
        thread: &ThreadRef,
        spec: ApprovalCardSpec,
    ) -> SpindleResult<String> {
        self.client
            .reply(thread, blocks::approval(&spec, &self.copy()))
            .await
    }

    async fn update_approval_card(
        &self,
        thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.client
            .update(
                &thread.chat_id,
                message_id,
                Card::new(title_or(title, self.copy().approval), resolution_markdown),
            )
            .await
    }

    async fn post_question_card(
        &self,
        thread: &ThreadRef,
        spec: AskUserQuestionSpec,
    ) -> SpindleResult<String> {
        self.client
            .reply(thread, blocks::question(&spec, &self.copy()))
            .await
    }

    async fn update_question_card(
        &self,
        thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.client
            .update(
                &thread.chat_id,
                message_id,
                Card::new(title_or(title, self.copy().question), resolution_markdown),
            )
            .await
    }
}
