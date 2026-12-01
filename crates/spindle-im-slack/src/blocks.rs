use crate::copy::Copy;
use serde_json::{Value, json};
use spindle_core::{ApprovalCardSpec, AskUserQuestionSpec};

pub(crate) const APPROVAL: &str = "spindle_approval:";
pub(crate) const OPTION: &str = "spindle_question_opt:";
pub(crate) const SUBMIT: &str = "spindle_question_submit";
pub(crate) const CANCEL: &str = "spindle_question_cancel";

pub(crate) struct Card {
    text: String,
    blocks: Vec<Value>,
}

fn plain(text: &str, limit: usize) -> Value {
    json!({"type":"plain_text", "text":text.chars().take(limit).collect::<String>()})
}

fn button(id: &str, label: &str, data: &Value, style: Option<&str>) -> Value {
    let mut button =
        json!({"type":"button","action_id":id,"text":plain(label,75),"value":data.to_string()});
    if let Some(style) = style {
        button["style"] = json!(style);
    }
    button
}

impl Card {
    pub fn new(title: &str, body: &str) -> Self {
        let mut card = Self {
            text: title.to_owned(),
            blocks: Vec::new(),
        };
        if !title.trim().is_empty() {
            card.blocks
                .push(json!({"type":"header","text":plain(title,150)}));
        }
        card.section(body, false);
        card
    }

    fn section(&mut self, text: &str, code: bool) {
        if text.trim().is_empty() {
            return;
        }
        self.text.push('\n');
        self.text.push_str(text);
        let mut remaining = text;
        // Leave space for the fences within Slack's 3,000-character section limit.
        let limit = if code { 2992 } else { 3000 };
        while !remaining.is_empty() {
            let end = remaining
                .char_indices()
                .nth(limit)
                .map_or(remaining.len(), |(i, _)| i);
            let (chunk, rest) = remaining.split_at(end);
            let markdown = if code {
                format!("```\n{chunk}\n```")
            } else {
                chunk.into()
            };
            self.blocks
                .push(json!({"type":"section","text":{"type":"mrkdwn","text":markdown}}));
            remaining = rest;
        }
    }

    pub fn status(&mut self, status: &str) {
        if !status.is_empty() {
            self.text.push('\n');
            self.text.push_str(status);
            self.blocks
                .push(json!({"type":"context","elements":[plain(status,2000)]}));
        }
    }

    fn actions(&mut self, buttons: Vec<Value>) {
        for row in buttons.chunks(25) {
            self.blocks.push(json!({"type":"actions","elements":row}));
        }
    }

    pub fn payload(self) -> Value {
        json!({"text":self.text.trim(), "blocks":self.blocks})
    }
}

pub(crate) fn title_or<'a>(title: &'a str, default: &'a str) -> &'a str {
    if title.trim().is_empty() {
        default
    } else {
        title
    }
}

pub(crate) fn approval(spec: &ApprovalCardSpec, copy: &Copy<'_>) -> Card {
    let mut card = Card::new(title_or(&spec.title, copy.approval), &spec.summary);
    if let Some(details) = &spec.details {
        if details.contains("```") {
            // A native preformatted block preserves nested fences when copied.
            card.text.push('\n');
            card.text.push_str(details);
            card.blocks.push(json!({
                "type": "rich_text",
                "elements": [{"type": "rich_text_preformatted",
                    "elements": [{"type": "text", "text": details}]}]
            }));
        } else {
            card.section(details, true);
        }
    }
    let buttons = spec.options.iter().map(|opt| {
        let label = copy.approval_label(opt);
        let style = if opt.kind.starts_with("allow") {
            Some("primary")
        } else if opt.kind.starts_with("reject") {
            Some("danger")
        } else {
            None
        };
        let data = json!({"session_id":spec.session_id, "approval_id":spec.approval_id, "option_id":opt.option_id});
        button(&format!("{APPROVAL}{}", opt.option_id), label, &data, style)
    }).collect();
    card.actions(buttons);
    card
}

pub(crate) fn question(spec: &AskUserQuestionSpec, copy: &Copy<'_>) -> Card {
    let mut card = Card::new(title_or(&spec.title, copy.question), &spec.prompt);
    let data = json!({"session_id":spec.session_id,"question_id":spec.question_id});
    let mut buttons = Vec::new();
    if !spec.multi_select && !spec.allow_free_text && !spec.options.is_empty() {
        for (index, opt) in spec.options.iter().enumerate() {
            if let Some(description) = opt.description.as_deref().filter(|s| !s.trim().is_empty()) {
                card.section(&format!("*{}*\n{description}", opt.label), false);
            }
            let mut choice = data.clone();
            choice["option_id"] = json!(opt.id);
            buttons.push(button(
                &format!("{OPTION}{index}"),
                &opt.label,
                &choice,
                None,
            ));
        }
    } else {
        if !spec.options.is_empty() {
            let options: Vec<_> = spec
                .options
                .iter()
                .map(|opt| {
                    let mut option = json!({"text":plain(&opt.label,75),"value":opt.id});
                    if let Some(s) = opt.description.as_deref().filter(|s| !s.trim().is_empty()) {
                        option["description"] = plain(s, 75);
                    }
                    option
                })
                .collect();
            let kind = if spec.multi_select {
                "multi_static_select"
            } else {
                "static_select"
            };
            card.blocks
                .push(json!({"type":"input","optional":spec.allow_free_text,
                "label":plain(copy.select,2000),"element":{"type":kind,"action_id":"selection",
                "placeholder":plain(copy.select,150),"options":options}}));
        }
        if spec.allow_free_text || spec.options.is_empty() {
            let placeholder = spec
                .placeholder
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(copy.answer);
            card.blocks.push(json!({"type":"input","optional":!spec.options.is_empty(),
                "label":plain(copy.answer,2000),"element":{"type":"plain_text_input","action_id":"free_text",
                "placeholder":plain(placeholder,150)}}));
        }
        buttons.push(button(SUBMIT, copy.submit, &data, Some("primary")));
    }
    buttons.push(button(CANCEL, copy.cancel, &data, None));
    card.actions(buttons);
    card
}
