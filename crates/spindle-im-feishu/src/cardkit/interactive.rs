use serde_json::{Value, json};
use spindle_core::{ApprovalCardSpec, AskUserQuestionSpec, CopyOverrides};

use super::{LocalizedText, localized_card, markdown, plain};

fn button(label: Value, style: &str, value: Value) -> Value {
    json!({
        "tag": "button", "text": label, "type": style,
        "behaviors": [{"type": "callback", "value": value}]
    })
}

fn row(buttons: &[Value]) -> Value {
    let columns: Vec<_> = buttons
        .iter()
        .map(|button| {
            json!({
                "tag": "column", "width": "auto", "elements": [button]
            })
        })
        .collect();
    json!({
        "tag": "column_set", "flex_mode": "none", "horizontal_spacing": "small",
        "columns": columns
    })
}

fn title(text: &str, default: LocalizedText<'_>) -> Value {
    if text.trim().is_empty() {
        default.plain()
    } else {
        plain(text)
    }
}

pub(crate) fn approval(spec: &ApprovalCardSpec, copy: &CopyOverrides) -> Value {
    let mut elements = Vec::new();
    if !spec.summary.trim().is_empty() {
        elements.push(markdown(&spec.summary));
    }
    if let Some(details) = spec.details.as_deref().filter(|s| !s.trim().is_empty()) {
        // Keep embedded Markdown fences inside the code block.
        let longest = details.split(|c| c != '`').map(str::len).max().unwrap_or(0);
        let fence = "`".repeat(3.max(longest + 1));
        elements.push(markdown(&format!("{fence}\n{details}\n{fence}")));
    }
    let mut buttons = Vec::new();
    for option in &spec.options {
        let label = match (option.option_id.as_str(), option.label.as_str()) {
            ("allow", "Allow") => {
                LocalizedText::new(copy, copy.allow_label.as_deref(), "Allow", "允许").plain()
            }
            ("reject", "Reject") => {
                LocalizedText::new(copy, copy.reject_label.as_deref(), "Reject", "拒绝").plain()
            }
            _ => plain(&option.label),
        };
        let style = if option.kind.starts_with("allow") {
            "primary"
        } else if option.kind.starts_with("reject") {
            "danger"
        } else {
            "default"
        };
        buttons.push(button(
            label,
            style,
            json!({
                "spindle_action":"approve", "session_id":spec.session_id,
                "approval_id":spec.approval_id, "option_id":option.option_id
            }),
        ));
    }
    if !buttons.is_empty() {
        elements.push(row(&buttons));
    }
    let default = LocalizedText::new(
        copy,
        copy.approval_title.as_deref(),
        "Approval requested",
        "请求批准",
    );
    localized_card(title(&spec.title, default), elements, "orange")
}

fn answer(spec: &AskUserQuestionSpec, cancelled: bool) -> Value {
    json!({"spindle_action":"answer_question", "session_id":spec.session_id,
        "question_id":spec.question_id, "cancelled":cancelled})
}

pub(crate) fn question(spec: &AskUserQuestionSpec, copy: &CopyOverrides) -> Value {
    let mut elements = vec![markdown(&spec.prompt)];
    let descriptions: Vec<_> = spec
        .options
        .iter()
        .filter_map(|opt| {
            let description = opt.description.as_deref()?.trim();
            (!description.is_empty()).then(|| format!("- **{}**: {}", opt.label, description))
        })
        .collect();
    if !descriptions.is_empty() {
        elements.push(markdown(&descriptions.join("\n")));
    }
    let cancel_label = LocalizedText::new(copy, copy.cancel_label.as_deref(), "Cancel", "取消");
    let cancel = button(cancel_label.plain(), "default", answer(spec, true));
    if spec.multi_select || spec.allow_free_text || spec.options.is_empty() {
        elements.push(question_form(spec, copy, cancel));
    } else {
        let mut buttons = Vec::new();
        for opt in &spec.options {
            let mut value = answer(spec, false);
            value["option_id"] = json!(opt.id);
            buttons.push(button(plain(&opt.label), "primary", value));
        }
        buttons.push(cancel);
        elements.extend(buttons.chunks(3).map(row));
    }
    let default = LocalizedText::new(copy, copy.question_title.as_deref(), "Question", "提问");
    localized_card(title(&spec.title, default), elements, "blue")
}

fn question_form(spec: &AskUserQuestionSpec, copy: &CopyOverrides, mut cancel: Value) -> Value {
    let mut fields = Vec::new();
    if !spec.options.is_empty() {
        let (tag, name) = if spec.multi_select {
            ("multi_select_static", "selected_options")
        } else {
            ("select_static", "selected_option")
        };
        let placeholder =
            LocalizedText::new(copy, copy.select_placeholder.as_deref(), "Select", "请选择");
        let options: Vec<_> = spec
            .options
            .iter()
            .map(|opt| json!({"text":plain(&opt.label), "value":opt.id}))
            .collect();
        fields.push(
            json!({"tag":tag, "name":name, "placeholder":placeholder.plain(), "options":options}),
        );
    }
    if spec.allow_free_text || spec.options.is_empty() {
        let placeholder = spec
            .placeholder
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or(copy.input_placeholder.as_deref());
        let placeholder = LocalizedText::new(copy, placeholder, "Enter an answer", "请输入回答");
        fields.push(json!({"tag":"input", "name":"free_text", "placeholder":placeholder.plain()}));
    }
    let label = LocalizedText::new(copy, copy.submit_label.as_deref(), "Submit", "提交");
    let mut submit = button(label.plain(), "primary", answer(spec, false));
    submit["name"] = json!("submit_btn");
    submit["action_type"] = json!("form_submit");
    submit["form_action_type"] = json!("submit");
    cancel["name"] = json!("cancel_btn");
    // Cancellation also sends a callback. All form fields are optional.
    cancel["form_action_type"] = json!("submit");
    fields.push(row(&[submit, cancel]));
    json!({"tag":"form", "name":"spindle_q_form", "elements":fields})
}
