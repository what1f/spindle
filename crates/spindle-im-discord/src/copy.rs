use serde::Deserialize;
use spindle_core::{ApprovalOption, CopyOverrides};
use std::sync::LazyLock;

#[derive(Deserialize)]
pub(crate) struct Copy<'a> {
    pub approval: &'a str,
    allow: &'a str,
    reject: &'a str,
    pub question: &'a str,
    pub submit: &'a str,
    pub cancel: &'a str,
    pub reply: &'a str,
    pub input: &'a str,
    pub select: &'a str,
    pub open: &'a str,
    pub full_text: &'a str,
}

static EN: LazyLock<Copy> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../locales/en.json")).expect("English Discord catalog")
});
static ZH: LazyLock<Copy> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../locales/zh.json")).expect("Chinese Discord catalog")
});

impl<'a> Copy<'a> {
    pub fn new(config: &'a CopyOverrides) -> Self {
        static DEFAULT: LazyLock<String> = LazyLock::new(|| {
            ["LC_ALL", "LC_MESSAGES", "LANG"]
                .iter()
                .find_map(|key| std::env::var(key).ok().filter(|v| !v.is_empty()))
                .unwrap_or_default()
        });
        let lang = config
            .locale
            .as_deref()
            .unwrap_or(&DEFAULT)
            .split(['-', '_', '.'])
            .next();
        let base = if lang.is_some_and(|s| s.eq_ignore_ascii_case("zh")) {
            &ZH
        } else {
            &EN
        };
        let label = |custom: &'a Option<String>, default| {
            custom
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(default)
        };
        Self {
            approval: label(&config.approval_title, base.approval),
            allow: label(&config.allow_label, base.allow),
            reject: label(&config.reject_label, base.reject),
            question: label(&config.question_title, base.question),
            submit: label(&config.submit_label, base.submit),
            cancel: label(&config.cancel_label, base.cancel),
            input: label(&config.input_placeholder, base.input),
            select: label(&config.select_placeholder, base.select),
            open: label(&config.open_chat_label, base.open),
            ..**base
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
}
