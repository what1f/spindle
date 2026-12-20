use serde_json::{Value, json};
use spindle_core::{CopyOverrides, StreamSegment, StreamToolStep, StreamTurn, ToolStepStatus};

use super::LocalizedText;
use super::markdown::{escape_lark_md, fenced_code, normalize_markdown};

pub(crate) const LOADING_ELEMENT_ID: &str = "spindle_loading";
const MAX_RENDERED_STEPS_PER_GROUP: usize = 24;

pub(crate) fn thinking_md_id(segment_id: &str) -> String {
    format!("{segment_id}_md")
}

pub(crate) fn initial_streaming_card(copy: &CopyOverrides, initial_body: &str) -> Value {
    let mut elements = Vec::new();
    if !initial_body.is_empty() {
        elements.push(markdown_segment("seg_m_0", initial_body));
    }
    elements.push(loading_element(copy));

    let summary = LocalizedText::new(copy, None, "Processing...", "处理中...");
    json!({
        "schema": "2.0",
        "config": {
            "width_mode": "default",
            "update_multi": true,
            "streaming_mode": true,
            "streaming_config": {
                "print_frequency_ms": { "default": 20 },
                "print_step": { "default": 2 },
                "print_strategy": "fast"
            },
            "locales": ["en_us", "zh_cn"],
            "summary": {
                "content": summary.en_us,
                "i18n_content": summary
            }
        },
        "body": { "elements": elements }
    })
}

pub(crate) fn streaming_full_card(copy: &CopyOverrides, turn: &StreamTurn) -> Value {
    let mut elements = Vec::new();
    let last_idx = turn.segments.len().saturating_sub(1);
    for (idx, seg) in turn.segments.iter().enumerate() {
        let is_last = idx == last_idx;
        elements.push(segment_element(seg, copy, true, is_last));
    }
    elements.push(loading_element(copy));

    let summary = LocalizedText::new(copy, None, "Processing...", "处理中...");
    json!({
        "schema": "2.0",
        "config": {
            "width_mode": "default",
            "update_multi": true,
            "streaming_mode": true,
            "streaming_config": {
                "print_frequency_ms": { "default": 20 },
                "print_step": { "default": 2 },
                "print_strategy": "fast"
            },
            "locales": ["en_us", "zh_cn"],
            "summary": {
                "content": summary.en_us,
                "i18n_content": summary
            }
        },
        "body": { "elements": elements }
    })
}

pub(crate) fn final_card(copy: &CopyOverrides, turn: &StreamTurn, status_tag: &str) -> Value {
    let mut elements = Vec::new();
    for seg in &turn.segments {
        match seg {
            StreamSegment::Markdown { text, .. } | StreamSegment::Thinking { text, .. }
                if text.trim().is_empty() =>
            {
                continue;
            }
            StreamSegment::Tools { steps, .. } if steps.is_empty() => continue,
            _ => {}
        }
        elements.push(segment_element(seg, copy, false, false));
    }

    if let Some(footer) = terminal_status_note(copy, status_tag) {
        if !elements.is_empty() {
            elements.push(json!({"tag": "hr"}));
        }
        elements.push(footer);
    }

    if elements.is_empty() {
        let fallback = match status_tag {
            "cancelled" => LocalizedText::new(copy, None, "Cancelled", "已取消"),
            "failed" => LocalizedText::new(copy, None, "Failed", "执行失败"),
            _ => LocalizedText::new(copy, None, "Done", "已完成"),
        };
        elements.push(json!({
            "tag": "div",
            "text": {
                "tag": "plain_text",
                "content": fallback.en_us,
                "i18n_content": fallback,
                "text_color": if status_tag == "failed" { "red" } else { "grey" },
                "text_size": "notation"
            }
        }));
    }

    let summary_text = turn.plain_summary(120);
    let mut config = json!({
        "width_mode": "default",
        "update_multi": true,
        "locales": ["en_us", "zh_cn"]
    });
    if !summary_text.is_empty() {
        config["summary"] = json!({ "content": summary_text });
    }

    json!({
        "schema": "2.0",
        "config": config,
        "body": { "elements": elements }
    })
}

pub(crate) fn segment_element(
    segment: &StreamSegment,
    copy: &CopyOverrides,
    streaming: bool,
    is_last: bool,
) -> Value {
    match segment {
        StreamSegment::Thinking {
            id,
            text,
            elapsed_ms,
            done,
        } => {
            let expanded = streaming && !*done;
            thinking_panel(id, text, *elapsed_ms, *done, expanded, copy)
        }
        StreamSegment::Tools { id, steps } => {
            let has_running = steps.iter().any(|s| s.status == ToolStepStatus::Running);
            let expanded = streaming && (has_running || is_last);
            tools_panel(id, steps, expanded, copy)
        }
        StreamSegment::Markdown { id, text } => markdown_segment(id, text),
    }
}

pub(crate) fn loading_element(copy: &CopyOverrides) -> Value {
    let label = LocalizedText::new(copy, None, "Thinking...", "思考中...");
    json!({
        "tag": "div",
        "element_id": LOADING_ELEMENT_ID,
        "icon": {
            "tag": "standard_icon",
            "token": "mindmap_outlined",
            "color": "grey"
        },
        "text": {
            "tag": "plain_text",
            "content": label.en_us,
            "i18n_content": label,
            "text_color": "grey",
            "text_size": "notation"
        }
    })
}

pub(crate) fn thinking_panel(
    id: &str,
    text: &str,
    elapsed_ms: Option<u64>,
    done: bool,
    expanded: bool,
    copy: &CopyOverrides,
) -> Value {
    let header = thinking_header(elapsed_ms, done, copy);
    let content = if text.is_empty() {
        " ".to_owned()
    } else {
        normalize_markdown(text)
    };
    json!({
        "tag": "collapsible_panel",
        "element_id": id,
        "expanded": expanded,
        "header": header,
        "border": { "color": "grey", "corner_radius": "5px" },
        "vertical_spacing": "6px",
        "padding": "8px 8px 8px 8px",
        "elements": [{
            "tag": "markdown",
            "element_id": thinking_md_id(id),
            "content": content,
            "text_size": "notation"
        }]
    })
}

pub(crate) fn thinking_header(elapsed_ms: Option<u64>, done: bool, copy: &CopyOverrides) -> Value {
    let (en, zh) = if !done {
        ("Thinking".to_owned(), "思考中".to_owned())
    } else if let Some(ms) = elapsed_ms.filter(|&ms| ms >= 100) {
        let dur = format_elapsed(ms);
        (format!("Thought {dur}"), format!("思考 {dur}"))
    } else {
        ("Thought".to_owned(), "思考".to_owned())
    };
    let label = LocalizedText::new(copy, None, &en, &zh);
    collapsible_header(label)
}

pub(crate) fn tools_panel(
    id: &str,
    steps: &[StreamToolStep],
    expanded: bool,
    copy: &CopyOverrides,
) -> Value {
    let header = tools_header(steps, copy);
    let elements = tool_step_elements(steps);
    json!({
        "tag": "collapsible_panel",
        "element_id": id,
        "expanded": expanded,
        "header": header,
        "border": { "color": "grey", "corner_radius": "5px" },
        "vertical_spacing": "4px",
        "padding": "8px 8px 8px 8px",
        "elements": elements
    })
}

pub(crate) fn tools_header(steps: &[StreamToolStep], copy: &CopyOverrides) -> Value {
    let any_running = steps.iter().any(|s| s.status == ToolStepStatus::Running);
    let total_ms: u64 = steps.iter().filter_map(|s| s.elapsed_ms).sum();
    let (en, zh) = if any_running {
        ("Tool calls".to_owned(), "工具调用".to_owned())
    } else if total_ms >= 100 {
        let dur = format_elapsed(total_ms);
        (format!("Tool calls {dur}"), format!("工具调用 {dur}"))
    } else {
        ("Tool calls".to_owned(), "工具调用".to_owned())
    };
    let label = LocalizedText::new(copy, None, &en, &zh);
    collapsible_header(label)
}

pub(crate) fn tool_step_elements(steps: &[StreamToolStep]) -> Vec<Value> {
    let visible = if steps.len() > MAX_RENDERED_STEPS_PER_GROUP {
        &steps[steps.len() - MAX_RENDERED_STEPS_PER_GROUP..]
    } else {
        steps
    };
    let mut elements = Vec::with_capacity(visible.len() * 2);
    for step in visible {
        let title = if step.title.trim().is_empty() {
            "Tool"
        } else {
            step.title.trim()
        };
        let mut md = format!("**{}**", escape_lark_md(title));
        if let Some(ms) = step.elapsed_ms.filter(|&ms| ms > 0) {
            md.push_str(&format!(
                " <font color='grey'>{}</font>",
                format_elapsed(ms)
            ));
        }
        elements.push(json!({
            "tag": "div",
            "icon": {
                "tag": "standard_icon",
                "token": tool_icon_token(step),
                "color": tool_icon_color(step.status)
            },
            "text": {
                "tag": "lark_md",
                "content": md,
                "text_size": "notation"
            }
        }));

        if let Some(detail) = step.detail.as_deref().map(str::trim)
            && !detail.is_empty()
            && detail != title
        {
            elements.push(json!({
                "tag": "div",
                "margin": "0px 0px 0px 22px",
                "text": {
                    "tag": "plain_text",
                    "content": truncate_chars(detail, 140),
                    "text_color": "grey",
                    "text_size": "notation"
                }
            }));
        }

        if step.status == ToolStepStatus::Failed
            && let Some(output) = step.output.as_deref().map(str::trim)
            && !output.is_empty()
        {
            elements.push(json!({
                "tag": "div",
                "margin": "0px 0px 0px 22px",
                "text": {
                    "tag": "lark_md",
                    "content": fenced_code(&truncate_chars(output, 400), "text"),
                    "text_size": "notation"
                }
            }));
        }
    }
    elements
}

pub(crate) fn markdown_segment(id: &str, text: &str) -> Value {
    let content = if text.is_empty() {
        String::new()
    } else {
        normalize_markdown(text)
    };
    json!({
        "tag": "markdown",
        "element_id": id,
        "content": content,
        "text_align": "left",
        "text_size": "normal_v2",
        "margin": "0px 0px 0px 0px"
    })
}

fn collapsible_header(title: LocalizedText<'_>) -> Value {
    json!({
        "title": {
            "tag": "plain_text",
            "content": title.en_us,
            "i18n_content": title,
            "text_color": "grey",
            "text_size": "notation"
        },
        "vertical_align": "center",
        "icon": {
            "tag": "standard_icon",
            "token": "down-small-ccm_outlined",
            "color": "grey",
            "size": "16px 16px"
        },
        "icon_position": "right",
        "icon_expanded_angle": -180
    })
}

fn terminal_status_note(copy: &CopyOverrides, status_tag: &str) -> Option<Value> {
    let (label, color) = match status_tag {
        "failed" => (LocalizedText::new(copy, None, "Failed", "执行失败"), "red"),
        "cancelled" => (LocalizedText::new(copy, None, "Stopped", "已停止"), "grey"),
        _ => return None,
    };
    Some(json!({
        "tag": "div",
        "text": {
            "tag": "plain_text",
            "content": label.en_us,
            "i18n_content": label,
            "text_color": color,
            "text_size": "notation"
        }
    }))
}

fn tool_icon_color(status: ToolStepStatus) -> &'static str {
    match status {
        ToolStepStatus::Running => "blue",
        ToolStepStatus::Completed => "grey",
        ToolStepStatus::Failed => "red",
    }
}

fn tool_icon_token(step: &StreamToolStep) -> &'static str {
    if let Some(kind) = step.kind.as_deref() {
        match kind.to_ascii_lowercase().as_str() {
            "read" => return "file-link-text_outlined",
            "edit" => return "edit_outlined",
            "delete" | "move" => return "folder_outlined",
            "search" => return "doc-search_outlined",
            "execute" => return "command_outlined",
            "fetch" => return "language_outlined",
            "think" => return "mindmap_outlined",
            _ => {}
        }
    }

    let lower = step.title.to_ascii_lowercase();
    if lower.contains("read") || lower.contains("view") || lower.contains("cat") {
        "file-link-text_outlined"
    } else if lower.contains("edit")
        || lower.contains("write")
        || lower.contains("patch")
        || lower.contains("replace")
    {
        "edit_outlined"
    } else if lower.contains("grep") || lower.contains("rg") || lower.contains("find") {
        "doc-search_outlined"
    } else if lower.contains("glob") || lower.contains("list") || lower.contains("ls") {
        "folder_outlined"
    } else if lower.contains("web") || lower.contains("fetch") || lower.contains("http") {
        "language_outlined"
    } else if lower.contains("search") {
        "search_outlined"
    } else if lower.contains("bash")
        || lower.contains("shell")
        || lower.contains("exec")
        || lower.contains("run")
        || lower.contains("terminal")
        || lower.contains("command")
    {
        "command_outlined"
    } else if lower.contains("browser") {
        "browser-mac_outlined"
    } else if lower.contains("agent") || lower.contains("subagent") || lower.contains("spawn") {
        "robot_outlined"
    } else if lower.contains("git") {
        "code_outlined"
    } else if lower.contains("todo") || lower.contains("plan") {
        "list-check_outlined"
    } else {
        "setting-inter_outlined"
    }
}

fn format_elapsed(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms}ms")
    } else if ms < 60_000 {
        format!("{:.1}s", ms as f64 / 1000.0)
    } else {
        let secs = ms / 1000;
        format!("{}m {}s", secs / 60, secs % 60)
    }
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        text.to_owned()
    } else {
        let mut out: String = text.chars().take(max_chars.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}
