mod client;
mod components;
mod copy;
mod inbound;
mod stream;
mod ws;

use async_trait::async_trait;
use client::{Client, field};
use components::{BLUE, Card, GRAY, Registry, embed, limit};
use copy::Copy;
use serde::{Deserialize, Serialize};
use serde_json::json;
use spindle_core::{
    ApprovalCardSpec, AskUserQuestionSpec, BotIdentity, CopyOverrides, CreateThreadRequest,
    ImPlatform, ImTransport, InboundImEvent, OutboundMessage, SpindleError, SpindleResult,
    StreamCardHandle, ThreadRef, ThreadTarget,
};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

#[derive(Clone, Serialize, Deserialize)]
pub struct DiscordConfig {
    /// Discord Bot Token (without the `Bot ` prefix; normalized automatically if present).
    pub bot_token: String,
    /// Optional Discord REST API base URL override (defaults to `https://discord.com/api/v10`).
    #[serde(default)]
    pub api_base_url: Option<String>,
    /// Optional Gateway WebSocket URL override (defaults to `GET /gateway/bot`).
    #[serde(default)]
    pub gateway_url: Option<String>,
    /// Optional directory for downloaded inbound attachments.
    #[serde(default)]
    pub attachment_dir: Option<PathBuf>,
    /// Optional guild text channel ID used to create dedicated threads for DirectUser targets.
    #[serde(default)]
    pub default_channel_id: Option<String>,
    #[serde(default)]
    pub copy: CopyOverrides,
}

impl std::fmt::Debug for DiscordConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiscordConfig")
            .field("default_channel_id", &self.default_channel_id)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub struct DiscordTransport {
    client: Arc<Client>,
    cards: Arc<Mutex<Registry>>,
}

impl DiscordTransport {
    pub fn new(config: DiscordConfig) -> SpindleResult<Self> {
        Ok(Self {
            client: Arc::new(Client::new(config)?),
            cards: Default::default(),
        })
    }

    async fn open_dm(&self, owner: &str) -> SpindleResult<String> {
        let channel = self
            .client
            .post("/users/@me/channels", &json!({"recipient_id": owner}))
            .await?;
        Ok(field(&channel, "id")?.into())
    }

    async fn send_card(
        &self,
        thread: &ThreadRef,
        build: impl FnOnce(&Registry) -> SpindleResult<Card>,
    ) -> SpindleResult<String> {
        let (payload, key) = {
            let mut cards = self.cards.lock().unwrap();
            let card = build(&cards)?;
            let key = card.registration.map(|(key, pending)| {
                cards.pending.insert(key.clone(), pending);
                key
            });
            (card.payload, key)
        };
        let result = self.client.send(&thread.chat_id, payload, &[]).await;
        if let Some(key) = key {
            let mut cards = self.cards.lock().unwrap();
            match &result {
                Ok(message) => cards.posted(message.clone(), key),
                Err(_) => {
                    cards.pending.remove(&key);
                }
            }
        }
        result
    }

    async fn resolve(
        &self,
        thread: &ThreadRef,
        message_id: &str,
        title: &str,
        body: &str,
    ) -> SpindleResult<()> {
        let mut payload = embed(title, body, GRAY);
        payload["components"] = json!([]);
        payload["attachments"] = json!([]);
        self.client
            .patch(&thread.chat_id, message_id, payload)
            .await?;
        self.cards.lock().unwrap().resolved(message_id);
        Ok(())
    }
}

fn thread_ref(
    channel: String,
    root_message_id: String,
    p2p_entry_message_id: Option<String>,
) -> ThreadRef {
    ThreadRef {
        platform: ImPlatform::Discord,
        chat_id: channel.clone(),
        thread_id: channel,
        root_message_id,
        thread_url: None,
        p2p_entry_message_id,
    }
}

#[async_trait]
impl ImTransport for DiscordTransport {
    fn platform(&self) -> ImPlatform {
        ImPlatform::Discord
    }

    async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        self.client.identity().await.cloned()
    }

    async fn start_inbound(&self, tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()> {
        ws::start(self.clone(), tx).await
    }

    async fn create_thread(&self, req: CreateThreadRequest) -> SpindleResult<ThreadRef> {
        let title = req.title.trim();
        if title.is_empty() {
            return Err(SpindleError::InvalidInput("Thread title is empty".into()));
        }
        let body = [req.subtitle.as_deref(), req.initial_prompt.as_deref()]
            .into_iter()
            .flatten()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n");
        let root = embed(title, &body, BLUE);
        let (parent, dm_owner) = match (&req.target, &self.client.config.default_channel_id) {
            (ThreadTarget::Group { chat_id }, _) => (chat_id, None),
            (ThreadTarget::DirectUser { owner_open_id, .. }, Some(parent)) => {
                (parent, Some(owner_open_id))
            }
            (ThreadTarget::DirectUser { owner_open_id, .. }, None) => {
                let dm = self.open_dm(owner_open_id).await?;
                let message = self.client.send(&dm, root, &[]).await?;
                return Ok(thread_ref(dm, message, None));
            }
        };
        let message = self.client.send(parent, root, &[]).await?;
        let thread = self
            .client
            .post(
                &format!("/channels/{parent}/messages/{message}/threads"),
                &json!({"name": limit(title, 100), "auto_archive_duration": 1440}),
            )
            .await?;
        let channel = field(&thread, "id")?;
        let entry = if let Some(owner) = dm_owner {
            let dm = self.open_dm(owner).await?;
            let payload = components::entry(
                title,
                channel,
                thread["guild_id"].as_str(),
                Copy::new(&self.client.config.copy),
            );
            Some(self.client.send(&dm, payload, &[]).await?)
        } else {
            None
        };
        Ok(thread_ref(channel.to_owned(), message, entry))
    }

    async fn post_in_thread(
        &self,
        thread: &ThreadRef,
        msg: OutboundMessage,
    ) -> SpindleResult<String> {
        let mut parts = Vec::new();
        for mention in msg.mentions {
            let tag = format!("<@{}>", mention.id);
            if !msg.text.contains(&tag)
                && !msg.text.contains(&format!("<@!{}>", mention.id))
                && !parts.contains(&tag)
            {
                parts.push(tag);
            }
        }
        if !msg.text.is_empty() {
            parts.push(msg.text);
        }
        let mut content = parts.join(" ");
        if let Some(label) = msg.author_label.filter(|s| !s.trim().is_empty()) {
            content = format!("**{label}**\n{content}");
        }
        let payload = json!({"content": content, "allowed_mentions": {"parse": ["users"]}});
        self.client
            .send(&thread.chat_id, payload, &msg.attachments)
            .await
    }

    async fn start_stream_card(
        &self,
        thread: &ThreadRef,
        title: &str,
        initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>> {
        stream::start(
            self.client.clone(),
            &thread.chat_id,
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
        self.send_card(thread, |_| {
            components::approval(spec, Copy::new(&self.client.config.copy))
        })
        .await
    }
    async fn update_approval_card(
        &self,
        thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.resolve(thread, message_id, title, resolution_markdown)
            .await
    }
    async fn post_question_card(
        &self,
        thread: &ThreadRef,
        spec: AskUserQuestionSpec,
    ) -> SpindleResult<String> {
        self.send_card(thread, |cards| {
            components::question(spec, Copy::new(&self.client.config.copy), cards)
        })
        .await
    }
    async fn update_question_card(
        &self,
        thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.resolve(thread, message_id, title, resolution_markdown)
            .await
    }
}
