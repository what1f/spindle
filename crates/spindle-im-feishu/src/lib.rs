//! Feishu (Lark) independent Worker Bot IM adapter.
//!
//! Responsibilities:
//! - WebSocket binary protobuf long connection (`im.message.receive_v1`, `card.action.trigger`).
//! - Dedicated topic group auto-creation/reuse + P2P entry card for `ThreadTarget::DirectUser`.
//! - `reply_in_thread`, CardKit 2.0 streaming cards, and interactive approval cards.

use serde::{Deserialize, Serialize};
use spindle_core::{SpindleError, SpindleResult};

#[derive(Clone)]
pub struct FeishuConfig {
    pub app_id: String,
    pub app_secret: String,
    /// Optional base URL override (defaults to `https://open.feishu.cn`).
    pub base_url: String,
}

impl std::fmt::Debug for FeishuConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FeishuConfig")
            .field("app_id", &self.app_id)
            .field("app_secret", &"<redacted>")
            .field("base_url", &self.base_url)
            .finish()
    }
}

impl FeishuConfig {
    pub fn new(app_id: impl Into<String>, app_secret: impl Into<String>) -> Self {
        Self {
            app_id: app_id.into(),
            app_secret: app_secret.into(),
            base_url: "https://open.feishu.cn".into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeishuTransportPlaceholder;

pub struct FeishuTransport {
    _config: FeishuConfig,
}

impl FeishuTransport {
    pub fn new(config: FeishuConfig) -> SpindleResult<Self> {
        if config.app_id.trim().is_empty() || config.app_secret.trim().is_empty() {
            return Err(SpindleError::InvalidInput(
                "Feishu app_id and app_secret are required".into(),
            ));
        }
        Ok(Self { _config: config })
    }
}
