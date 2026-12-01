//! External IM plugin transport bridged over stdio JSON-RPC 2.0.

use async_trait::async_trait;
use spindle_core::{
    ApprovalCardSpec, AskUserQuestionSpec, BotIdentity, CreateThreadRequest, ImPlatform,
    ImPluginConfig, ImTransport, InboundImEvent, OutboundMessage, SpindleError, SpindleResult,
    StreamCardHandle, ThreadRef,
};
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub struct PluginImTransport {
    config: ImPluginConfig,
}

impl PluginImTransport {
    pub fn new(config: ImPluginConfig) -> SpindleResult<Self> {
        Ok(Self { config })
    }
}

#[async_trait]
impl ImTransport for PluginImTransport {
    fn platform(&self) -> ImPlatform {
        self.config.platform.unwrap_or(ImPlatform::Plugin)
    }

    async fn bot_identity(&self) -> SpindleResult<BotIdentity> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }

    async fn start_inbound(&self, _tx: mpsc::UnboundedSender<InboundImEvent>) -> SpindleResult<()> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }

    async fn create_thread(&self, _req: CreateThreadRequest) -> SpindleResult<ThreadRef> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }

    async fn post_in_thread(
        &self,
        _thread: &ThreadRef,
        _msg: OutboundMessage,
    ) -> SpindleResult<String> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }

    async fn start_stream_card(
        &self,
        _thread: &ThreadRef,
        _title: &str,
        _initial_markdown: &str,
    ) -> SpindleResult<Box<dyn StreamCardHandle>> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }

    async fn post_approval_card(
        &self,
        _thread: &ThreadRef,
        _spec: ApprovalCardSpec,
    ) -> SpindleResult<String> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }

    async fn update_approval_card(
        &self,
        _message_id: &str,
        _title: &str,
        _resolution_markdown: &str,
    ) -> SpindleResult<()> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }

    async fn post_question_card(
        &self,
        _thread: &ThreadRef,
        _spec: AskUserQuestionSpec,
    ) -> SpindleResult<String> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }

    async fn update_question_card(
        &self,
        _message_id: &str,
        _title: &str,
        _resolution_markdown: &str,
    ) -> SpindleResult<()> {
        Err(SpindleError::Protocol(
            "spindle-plugin not implemented yet".into(),
        ))
    }
}
