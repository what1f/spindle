use serde::Deserialize;
use spindle_core::{ApprovalOption, CopyOverrides};
use std::sync::LazyLock;

#[derive(Deserialize)]
pub(crate) struct Copy<'a> {
    pub approval: &'a str,
    pub question: &'a str,
    allow: &'a str,
    reject: &'a str,
    pub submit: &'a str,
    pub cancel: &'a str,
    pub select: &'a str,
    pub answer: &'a str,
    done: &'a str,
    failed: &'a str,
    cancelled: &'a str,
    closed: &'a str,
}

static EN: LazyLock<Copy> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../locales/en.json")).expect("valid English catalog")
});
static ZH: LazyLock<Copy> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../locales/zh.json")).expect("valid Chinese catalog")
});

impl<'a> Copy<'a> {
    pub fn new(config: &'a CopyOverrides) -> Self {
        static DEFAULT: LazyLock<String> = LazyLock::new(|| {
            ["LC_ALL", "LC_MESSAGES", "LANG"]
                .iter()
                .find_map(|key| std::env::var(key).ok().filter(|s| !s.is_empty()))
                .unwrap_or_default()
        });
        let lang = config
            .locale
            .as_deref()
            .unwrap_or(&DEFAULT)
            .split(['-', '_', '.'])
            .next();
        let catalog = if lang == Some("zh") { &ZH } else { &EN };
        let label = |custom: &'a Option<String>, default| {
            custom
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(default)
        };
        Self {
            approval: label(&config.approval_title, catalog.approval),
            question: label(&config.question_title, catalog.question),
            allow: label(&config.allow_label, catalog.allow),
            reject: label(&config.reject_label, catalog.reject),
            submit: label(&config.submit_label, catalog.submit),
            cancel: label(&config.cancel_label, catalog.cancel),
            select: label(&config.select_placeholder, catalog.select),
            answer: label(&config.input_placeholder, catalog.answer),
            ..**catalog
        }
    }

    pub fn approval_label(&self, option: &'a ApprovalOption) -> &'a str {
        let label = option.label.as_str();
        match option.option_id.as_str() {
            "allow" if [EN.allow, ZH.allow].contains(&label) => self.allow,
            "reject" if [EN.reject, ZH.reject].contains(&label) => self.reject,
            _ => label,
        }
    }

    pub fn status(&self, tag: &str) -> &'a str {
        match tag {
            "done" => self.done,
            "failed" => self.failed,
            "cancelled" => self.cancelled,
            "closed" => self.closed,
            _ => "",
        }
    }
}
