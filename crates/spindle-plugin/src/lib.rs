//! External IM plugin transport bridged over stdio JSON-RPC 2.0.

mod rpc;

use async_trait::async_trait;
use rpc::Connection;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use spindle_core::{
    ApprovalCardSpec, AskUserQuestionSpec, BotIdentity, CreateThreadRequest, ImPlatform,
    ImPluginConfig, ImTransport, InboundImEvent, OutboundMessage, SpindleResult, StreamCardHandle,
    StreamTurn, ThreadRef,
};
use std::{fmt, sync::Arc};
use tokio::sync::{OnceCell, mpsc};

#[derive(Clone)]
pub struct PluginImTransport {
    config: Arc<ImPluginConfig>,
    connection: Arc<OnceCell<Connection>>,
}

impl fmt::Debug for PluginImTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PluginImTransport")
            .field("platform", &self.platform())
            .finish_non_exhaustive()
    }
}

impl PluginImTransport {
    pub fn new(config: ImPluginConfig) -> SpindleResult<Self> {
        Ok(Self {
            config: Arc::new(config),
            connection: Arc::new(OnceCell::new()),
        })
    }

    async fn connect(&self) -> SpindleResult<&Connection> {
        self.connection
            .get_or_try_init(|| async { Connection::spawn(&self.config) })
            .await
    }

    async fn call<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: Value,
    ) -> SpindleResult<T> {
        self.connect().await?.call(method, params, None).await
    }

    async fn message_id(&self, method: &'static str, params: Value) -> SpindleResult<String> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum MessageId {
            Object { message_id: String },
            Bare(String),
        }
        match self.call(method, params).await? {
            MessageId::Object { message_id } | MessageId::Bare(message_id) => Ok(message_id),
        }
    }

    async fn update(&self, method: &'static str, params: Value) -> SpindleResult<()> {
        self.call::<serde_json::Map<String, Value>>(method, params)
            .await
            .map(|_| ())
    }
}

struct PluginStreamCardHandle {
    transport: PluginImTransport,
    message_id: String,
}

#[async_trait]
impl StreamCardHandle for PluginStreamCardHandle {
    fn message_id(&self) -> &str {
        &self.message_id
    }

    async fn update(&self, turn: &StreamTurn) -> SpindleResult<()> {
        self.transport
            .update(
                "stream_update",
                json!({
                    "message_id": self.message_id,
                    "markdown": turn.to_flat_markdown(true),
                    "turn": turn,
                }),
            )
            .await
    }

    async fn finish(&self, title: &str, turn: &StreamTurn, status_tag: &str) -> SpindleResult<()> {
        self.transport
            .update(
                "stream_finish",
                json!({
                    "message_id": self.message_id,
                    "title": title,
                    "markdown": turn.to_flat_markdown(false),
                    "turn": turn,
                    "status_tag": status_tag,
                }),
            )
            .await
    }
}

#[async_trait]
impl ImTransport for PluginImTransport {
    fn platform(&self) -> ImPlatform {
        self.config.platform.clone()
    }

    async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        self.call("bot_identity", json!({})).await
    }

    async fn start_inbound(&self, tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()> {
        self.connect()
            .await?
            .call::<serde_json::Map<String, Value>>("start_inbound", json!({}), Some(tx))
            .await
            .map(|_| ())
    }

    async fn create_thread(&self, req: CreateThreadRequest) -> SpindleResult<ThreadRef> {
        self.call("create_thread", json!(req)).await
    }

    async fn post_in_thread(
        &self,
        thread: &ThreadRef,
        message: OutboundMessage,
    ) -> SpindleResult<String> {
        self.message_id(
            "post_in_thread",
            json!({ "thread": thread, "message": message }),
        )
        .await
    }

    async fn start_stream_card(
        &self,
        thread: &ThreadRef,
        title: &str,
        initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>> {
        let message_id = self
            .message_id(
                "start_stream_card",
                json!({ "thread": thread, "title": title, "initial_markdown": initial_markdown }),
            )
            .await?;
        Ok(Box::new(PluginStreamCardHandle {
            transport: self.clone(),
            message_id,
        }))
    }

    async fn post_approval_card(
        &self,
        thread: &ThreadRef,
        spec: ApprovalCardSpec,
    ) -> SpindleResult<String> {
        self.message_id(
            "post_approval_card",
            json!({ "thread": thread, "spec": spec }),
        )
        .await
    }

    async fn update_approval_card(
        &self,
        thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.update(
            "update_approval_card",
            json!({
                "thread": thread,
                "message_id": message_id,
                "title": title,
                "resolution_markdown": resolution_markdown,
            }),
        )
        .await
    }

    async fn post_question_card(
        &self,
        thread: &ThreadRef,
        spec: AskUserQuestionSpec,
    ) -> SpindleResult<String> {
        self.message_id(
            "post_question_card",
            json!({ "thread": thread, "spec": spec }),
        )
        .await
    }

    async fn update_question_card(
        &self,
        thread: &ThreadRef,
        message_id: &str,
        title: &str,
        resolution_markdown: &str,
    ) -> SpindleResult<()> {
        self.update(
            "update_question_card",
            json!({
                "thread": thread,
                "message_id": message_id,
                "title": title,
                "resolution_markdown": resolution_markdown,
            }),
        )
        .await
    }

    async fn post_status_note(
        &self,
        thread: &ThreadRef,
        title: &str,
        body: &str,
    ) -> SpindleResult<String> {
        self.message_id(
            "post_status_note",
            json!({ "thread": thread, "title": title, "body": body }),
        )
        .await
    }
}
