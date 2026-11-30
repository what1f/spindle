//! Gateway-authored IM copy follows the daemon's message locale.
use std::sync::LazyLock;

#[derive(serde::Deserialize)]
pub(crate) struct Messages {
    pub closed: &'static str,
    pub failed: &'static str,
    pub cancelled: &'static str,
}

pub(crate) fn text() -> &'static Messages {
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
