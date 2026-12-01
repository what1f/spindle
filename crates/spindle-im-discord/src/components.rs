use std::collections::HashMap;

use serde_json::{Value, json};
use spindle_core::{
    ApprovalCardSpec, AskUserQuestionSpec, QuestionId, SpindleError, SpindleResult,
};

use crate::copy::Copy;

pub(crate) const BLUE: u32 = 0x5865f2;
pub(crate) const GRAY: u32 = 0x747f8d;

// Discord applies its text limits to UTF-16 code units.
pub(crate) fn limit(text: &str, max: usize) -> &str {
    let mut units = 0;
    for (offset, ch) in text.char_indices() {
        units += ch.len_utf16();
        if units > max {
            return &text[..offset];
        }
    }
    text
}

pub(crate) fn embed(title: &str, body: &str, color: u32) -> Value {
    let mut embed = json!({"color": color});
    if !title.is_empty() {
        embed["title"] = limit(title, 256).into();
    }
    if !body.is_empty() {
        embed["description"] = body.into();
    }
    json!({"embeds": [embed], "allowed_mentions": {"parse": []}})
}

fn row(components: &[Value]) -> Value {
    json!({"type": 1, "components": components})
}

fn button(style: u8, id: String, label: &str) -> Value {
    json!({"type": 2, "style": style, "custom_id": id, "label": limit(label, 80)})
}

pub(crate) fn entry(title: &str, channel: &str, guild: Option<&str>, copy: Copy<'_>) -> Value {
    let Some(guild) = guild else {
        return json!({"content": format!("<#{channel}>")});
    };
    let mut payload = embed(title, "", BLUE);
    payload["components"] = json!([row(&[json!({
        "type": 2, "style": 5, "label": limit(copy.open, 80),
        "url": format!("https://discord.com/channels/{guild}/{channel}")
    })])]);
    payload
}

pub(crate) enum Pending {
    Approval(ApprovalCardSpec),
    Question {
        spec: AskUserQuestionSpec,
        selections: HashMap<String, Vec<String>>,
    },
}

#[derive(Default)]
pub(crate) struct Registry {
    pub pending: HashMap<String, Pending>,
    // Discord message IDs are unique across channels.
    messages: HashMap<String, String>,
}

impl Registry {
    pub fn posted(&mut self, message: String, key: String) {
        self.messages.insert(message, key);
    }

    pub fn resolved(&mut self, message: &str) {
        if let Some(key) = self.messages.remove(message) {
            self.pending.remove(&key);
        }
    }
}

fn alias() -> String {
    format!("~{}", QuestionId::new())
}

pub(crate) struct Card {
    pub payload: Value,
    pub registration: Option<(String, Pending)>,
}

pub(crate) fn approval(spec: ApprovalCardSpec, copy: Copy<'_>) -> SpindleResult<Card> {
    if spec.options.len() > 25 {
        return Err(SpindleError::InvalidInput(
            "Discord supports up to 25 approval options".into(),
        ));
    }
    let title = if spec.title.trim().is_empty() {
        copy.approval
    } else {
        &spec.title
    };
    let mut description = spec.summary.clone();
    if let Some(details) = spec.details.as_deref().filter(|s| !s.trim().is_empty()) {
        let fence =
            "`".repeat(3.max(details.split(|c| c != '`').map(str::len).max().unwrap_or(0) + 1));
        description.push_str(&format!("\n\n{fence}\n{details}\n{fence}"));
    }
    let mut payload = embed(title, &description, 0xfee75c);
    let mut buttons = Vec::new();
    let mut key = None;
    for (idx, opt) in spec.options.iter().enumerate() {
        let mut id = format!(
            "spindle:appr:{}:{}:{}",
            spec.session_id, spec.approval_id, opt.option_id
        );
        if id.len() >= 100
            || spec.session_id.as_str().starts_with('~')
            || spec.session_id.as_str().contains(':')
            || spec.approval_id.as_str().contains(':')
        {
            id = format!("spindle:appr:{}:{idx}", key.get_or_insert_with(alias));
        }
        let style = if opt.kind.starts_with("allow") || opt.option_id.starts_with("allow") {
            3
        } else if opt.kind.starts_with("reject") || opt.option_id.starts_with("reject") {
            4
        } else {
            2
        };
        buttons.push(button(style, id, copy.approval_label(opt)));
    }
    payload["components"] = buttons.chunks(5).map(row).collect();
    Ok(Card {
        payload,
        registration: key.map(|key| (key, Pending::Approval(spec))),
    })
}

pub(crate) fn question(
    spec: AskUserQuestionSpec,
    copy: Copy<'_>,
    registry: &Registry,
) -> SpindleResult<Card> {
    if spec.options.len() > 25 {
        return Err(SpindleError::InvalidInput(
            "Discord supports up to 25 question options".into(),
        ));
    }
    let raw = spec.question_id.as_str();
    let key = if raw.is_empty()
        || raw.len() + "spindle:qcancel:".len() >= 100
        || raw.starts_with('~')
        || registry.pending.contains_key(raw)
    {
        alias()
    } else {
        raw.into()
    };
    let id = |action| format!("spindle:{action}:{key}");
    let cancel = button(2, id("qcancel"), copy.cancel);
    let title = if spec.title.trim().is_empty() {
        copy.question
    } else {
        &spec.title
    };
    let mut payload = embed(title, &spec.prompt, BLUE);
    let mut rows = Vec::new();
    // With 25 choices all five button rows would be full, leaving no room for Cancel.
    if !spec.multi_select && !spec.allow_free_text && (1..=24).contains(&spec.options.len()) {
        let mut buttons: Vec<_> = spec
            .options
            .iter()
            .enumerate()
            .map(|(idx, opt)| button(1, format!("spindle:qopt:{idx}:{key}"), &opt.label))
            .collect();
        buttons.push(cancel);
        rows.extend(buttons.chunks(5).map(row));
    } else {
        let mut actions = Vec::new();
        if !spec.options.is_empty() {
            let options: Vec<_> = spec
                .options
                .iter()
                .enumerate()
                .map(|(idx, opt)| {
                    let mut value =
                        json!({"label": limit(&opt.label, 100), "value": idx.to_string()});
                    if let Some(desc) = opt.description.as_deref().filter(|s| !s.is_empty()) {
                        value["description"] = limit(desc, 100).into();
                    }
                    value
                })
                .collect();
            rows.push(row(&[
                json!({"type": 3, "custom_id": id("qsel"), "min_values": 1,
                "max_values": if spec.multi_select { options.len() } else { 1 },
                "placeholder": limit(copy.select, 150), "options": options}),
            ]));
            actions.push(button(1, id("qsub"), copy.submit));
        }
        if spec.allow_free_text {
            actions.push(button(1, id("qtxt"), copy.reply));
        }
        actions.push(cancel);
        rows.push(row(&actions));
    }
    payload["components"] = rows.into();
    Ok(Card {
        payload,
        registration: Some((
            key,
            Pending::Question {
                spec,
                selections: HashMap::new(),
            },
        )),
    })
}

pub(crate) fn modal(key: &str, spec: &AskUserQuestionSpec, copy: Copy<'_>) -> Value {
    let title = if spec.title.trim().is_empty() {
        copy.question
    } else {
        &spec.title
    };
    let placeholder = spec.placeholder.as_deref().unwrap_or(copy.input);
    json!({"type": 9, "data": {"custom_id": format!("spindle:qmodal:{key}"), "title": limit(title, 45),
        "components": [{"type": 18, "label": limit(copy.reply, 45), "component": {
            "type": 4, "custom_id": "free_text", "style": 2, "required": true,
            "placeholder": limit(placeholder, 100)}}]}})
}
