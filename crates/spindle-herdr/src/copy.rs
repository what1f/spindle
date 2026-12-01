use serde::Deserialize;
use std::sync::LazyLock;

#[derive(Deserialize)]
pub(crate) struct Messages {
    pub unavailable: &'static str,
    pub invalid_ref: &'static str,
    pub no_command: &'static str,
    pub invalid_env: &'static str,
    pub closed: &'static str,
    pub approval: &'static str,
    pub missing_approval: &'static str,
    pub hook_setup: &'static str,
    pub failed: &'static str,
    pub approval_labels: [&'static str; 4],
}

pub(crate) fn messages() -> &'static Messages {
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
