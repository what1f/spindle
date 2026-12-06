//! Gateway-authored IM copy follows the configured locale or daemon locale.
use std::sync::LazyLock;

#[derive(serde::Deserialize)]
pub(crate) struct Messages {
    pub unavailable_platform: &'static str,
    pub invalid_attachment: &'static str,
    pub missing_runtime: &'static str,
    pub duplicate_runtime: &'static str,
    pub missing_platform: &'static str,
    pub duplicate_platform: &'static str,
    pub done: &'static str,
    pub closed: &'static str,
    pub failed: &'static str,
    pub cancelled: &'static str,
    pub approval_title: &'static str,
    pub allow: &'static str,
    pub reject: &'static str,
    pub question_title: &'static str,
    pub expired: &'static str,
    pub agent_not_found: &'static str,
    pub missing_target: &'static str,
    pub inactive_question: &'static str,
    pub invalid_answer: &'static str,
    pub interaction_closed: &'static str,
}

pub(crate) fn text(locale: Option<&str>) -> &'static Messages {
    static DEFAULT: LazyLock<String> = LazyLock::new(|| {
        ["LC_ALL", "LC_MESSAGES", "LANG"]
            .iter()
            .find_map(|key| std::env::var(key).ok().filter(|v| !v.is_empty()))
            .unwrap_or_default()
    });
    static EN: LazyLock<Messages> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../locales/en.json")).expect("valid English catalog")
    });
    static ZH: LazyLock<Messages> = LazyLock::new(|| {
        serde_json::from_str(include_str!("../locales/zh.json")).expect("valid Chinese catalog")
    });
    if locale.unwrap_or(&DEFAULT).split(['_', '-', '.']).next() == Some("zh") {
        &ZH
    } else {
        &EN
    }
}
