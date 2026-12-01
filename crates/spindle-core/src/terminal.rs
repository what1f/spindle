//! Pure terminal output cleaning, baseline delta extraction, and optional hook planning.
//! Zero I/O — shared cleanly by multiplexer runtimes (`spindle-herdr`, `spindle-rex`).

use crate::model::ApprovalOption;

/// Strip common ANSI CSI / OSC / ESC control sequences and normalize `\r\n` to `\n`.
pub fn strip_ansi(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b {
            i += 1;
            if i >= bytes.len() {
                break;
            }
            match bytes[i] {
                b'[' => {
                    // CSI sequence: ESC [ ... final byte 0x40..=0x7E
                    i += 1;
                    while i < bytes.len() {
                        let b = bytes[i];
                        i += 1;
                        if (0x40..=0x7e).contains(&b) {
                            break;
                        }
                    }
                }
                b']' => {
                    // OSC sequence: ESC ] ... (BEL or ST = ESC \)
                    i += 1;
                    while i < bytes.len() {
                        if bytes[i] == 0x07 {
                            i += 1;
                            break;
                        }
                        if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                            i += 2;
                            break;
                        }
                        i += 1;
                    }
                }
                _ => {
                    i += 1;
                }
            }
        } else if bytes[i] == b'\r' {
            i += 1;
        } else if let Some(ch) = input[i..].chars().next() {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out
}

/// Extract the newly appeared terminal lines relative to a pre-turn baseline snapshot.
/// Drops trailing empty lines and limits output length for crisp IM rendering.
pub fn extract_screen_delta(baseline: &str, current: &str, max_chars: usize) -> String {
    let base_clean = strip_ansi(baseline);
    let curr_clean = strip_ansi(current);

    let base_lines: Vec<&str> = base_clean.lines().map(str::trim_end).collect();
    let curr_lines: Vec<&str> = curr_clean.lines().map(str::trim_end).collect();

    // Trim trailing blanks from both snapshots before comparing.
    let base_end = base_lines
        .iter()
        .rposition(|l| !l.is_empty())
        .map(|i| i + 1)
        .unwrap_or(0);
    let curr_end = curr_lines
        .iter()
        .rposition(|l| !l.is_empty())
        .map(|i| i + 1)
        .unwrap_or(0);
    let base = &base_lines[..base_end];
    let curr = &curr_lines[..curr_end];

    if curr.is_empty() {
        return String::new();
    }

    // Find the longest suffix of `base` that matches a prefix of `curr`, or a common prefix.
    let start = if base.is_empty() {
        0
    } else if curr.starts_with(base) {
        base.len()
    } else {
        // Look for the last non-empty anchor block of `base` inside `curr`.
        let anchor_len = base.len().min(6);
        let anchor = &base[base.len() - anchor_len..];
        let mut found = None;
        for window_start in (0..=curr.len().saturating_sub(anchor_len)).rev() {
            if curr[window_start..window_start + anchor_len] == *anchor {
                found = Some(window_start + anchor_len);
                break;
            }
        }
        found.unwrap_or_else(|| {
            // Fall back to common prefix skipping.
            let mut prefix = 0;
            while prefix < base.len() && prefix < curr.len() && base[prefix] == curr[prefix] {
                prefix += 1;
            }
            prefix
        })
    };

    let slice = if start < curr.len() {
        &curr[start..]
    } else {
        // Screen redrew in place with no trailing growth; return last non-empty lines.
        let tail = curr.len().saturating_sub(24);
        &curr[tail..]
    };

    let joined = slice.join("\n").trim().to_owned();
    truncate_tail(&joined, max_chars)
}

pub fn truncate_tail(text: &str, max_chars: usize) -> String {
    if max_chars == 0 || text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let keep = max_chars.saturating_sub(4);
    let tail: String = text
        .chars()
        .rev()
        .take(keep)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("...\n{tail}")
}

/// Default generic approval options for terminal multiplexers when OSC 7501 reports `blocked`.
pub fn default_terminal_approval_options() -> Vec<ApprovalOption> {
    vec![
        ApprovalOption {
            option_id: "allow_enter".into(),
            label: "Allow (Enter)".into(),
            kind: "allow_once".into(),
        },
        ApprovalOption {
            option_id: "allow_yes".into(),
            label: "Allow (y)".into(),
            kind: "allow_once".into(),
        },
        ApprovalOption {
            option_id: "reject_esc".into(),
            label: "Reject (Esc)".into(),
            kind: "reject_once".into(),
        },
        ApprovalOption {
            option_id: "reject_no".into(),
            label: "Reject (n)".into(),
            kind: "reject_once".into(),
        },
    ]
}

/// Extract the latest assistant text from a Claude Code / Codex / Pi JSONL transcript file content.
pub fn extract_latest_assistant_from_jsonl(jsonl: &str) -> Option<String> {
    for line in jsonl.lines().rev() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };
        // Claude Code transcript format: {"type":"assistant","message":{"content":[{"type":"text","text":"..."}]}}
        if v["type"].as_str() == Some("assistant")
            && let Some(parts) = v["message"]["content"].as_array()
        {
            let text: String = parts
                .iter()
                .filter_map(|p| {
                    if p["type"].as_str() == Some("text") {
                        p["text"].as_str()
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            let text = text.trim();
            if !text.is_empty() {
                return Some(text.to_owned());
            }
        }
        // Codex rollout format: {"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"..."}]}}
        if v["type"].as_str() == Some("response_item")
            && v["payload"]["role"].as_str() == Some("assistant")
            && let Some(parts) = v["payload"]["content"].as_array()
        {
            let text: String = parts
                .iter()
                .filter_map(|p| p["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n");
            let text = text.trim();
            if !text.is_empty() {
                return Some(text.to_owned());
            }
        }
        // Generic / Pi format: {"role":"assistant","content":"..."}
        if v["role"].as_str() == Some("assistant")
            && let Some(text) = v["content"].as_str().map(str::trim)
            && !text.is_empty()
        {
            return Some(text.to_owned());
        }
    }
    None
}
