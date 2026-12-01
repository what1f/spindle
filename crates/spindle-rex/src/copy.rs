use serde::Deserialize;
use std::sync::LazyLock;

#[derive(Deserialize)]
pub(crate) struct Messages {
    pub start: &'static str,
    pub protocol: &'static str,
    pub find_session: &'static str,
    pub create_session: &'static str,
    pub follow: &'static str,
    pub open: &'static str,
    pub empty_window: &'static str,
    pub find_block: &'static str,
    pub status: &'static str,
    pub capture: &'static str,
    pub send: &'static str,
    pub key: &'static str,
    pub close: &'static str,
    pub no_command: &'static str,
    pub invalid_env: &'static str,
    pub invalid_reference: &'static str,
    pub invalid_session: &'static str,
    pub hook_setup: &'static str,
    pub ended: &'static str,
    pub disconnected: &'static str,
    pub approval: &'static str,
    pub missing_approval: &'static str,
    pub failed: &'static str,
    pub approval_labels: [&'static str; 2],
}

pub(crate) fn copy() -> &'static Messages {
    static MESSAGES: LazyLock<Messages> = LazyLock::new(|| {
        let locale = ["LC_ALL", "LC_MESSAGES", "LANG"]
            .iter()
            .find_map(|key| std::env::var(key).ok().filter(|v| !v.is_empty()))
            .unwrap_or_default();
        let catalog = if locale.split(['_', '-', '.']).next() == Some("zh") {
            include_str!("../locales/zh.json")
        } else {
            include_str!("../locales/en.json")
        };
        serde_json::from_str(catalog).expect("valid bundled message catalog")
    });
    &MESSAGES
}
