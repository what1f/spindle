//! Cross-platform Claude Code ephemeral hook bridge (`spindle _hook`).
//!
//! Replaces Unix-only `sh`/`jq`/`curl` hook scripts so macOS, Linux, and Windows
//! share one zero-external-dependency implementation.

use anyhow::Result;
use serde_json::{Value, json};
use std::io::{self, Read};
use std::time::Duration;

pub async fn run_claude_hook() -> Result<()> {
    let mut raw = String::new();
    io::stdin().read_to_string(&mut raw)?;
    if raw.trim().is_empty() {
        return Ok(());
    }
    let Ok(input) = serde_json::from_str::<Value>(&raw) else {
        return Ok(());
    };
    let Some(event) = input.get("hook_event_name").and_then(Value::as_str) else {
        return Ok(());
    };

    let hook_url = env_non_empty("SPINDLE_HOOK_URL");
    let interact_url = env_non_empty("SPINDLE_HOOK_INTERACT_URL");
    let token = env_non_empty("SPINDLE_HOOK_TOKEN");

    let client = reqwest::Client::new();

    match event {
        "PermissionRequest" => {
            let Some(url) = interact_url else {
                return Ok(());
            };
            let tool_name = input
                .get("tool_name")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if tool_name == "AskUserQuestion" {
                return Ok(());
            }
            let tool_input = input.get("tool_input").cloned().unwrap_or(Value::Null);
            let summary = tool_input
                .get("description")
                .and_then(Value::as_str)
                .or_else(|| tool_input.get("command").and_then(Value::as_str))
                .unwrap_or(tool_name);
            let payload = json!({
                "type": "approval",
                "title": tool_name,
                "summary": summary,
                "details": tool_input.to_string(),
            });
            let Some(reply) = post_json(&client, &url, token.as_deref(), &payload, 600).await
            else {
                return Ok(());
            };
            let decision = reply.get("decision").unwrap_or(&Value::Null);
            let cancelled = decision
                .get("cancelled")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let option_id = decision
                .get("option_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let hook_decision = if !cancelled && option_id.starts_with("allow") {
                json!({ "behavior": "allow" })
            } else {
                json!({ "behavior": "deny", "message": "Rejected in IM" })
            };
            let out = json!({
                "hookSpecificOutput": {
                    "hookEventName": "PermissionRequest",
                    "decision": hook_decision,
                }
            });
            println!("{out}");
        }
        "PreToolUse" => {
            let Some(url) = interact_url else {
                return Ok(());
            };
            if input.get("tool_name").and_then(Value::as_str) != Some("AskUserQuestion") {
                return Ok(());
            }
            let Some(questions) = input
                .pointer("/tool_input/questions")
                .and_then(Value::as_array)
            else {
                return Ok(());
            };
            let mut answers = Vec::with_capacity(questions.len());
            for question in questions {
                let title = question
                    .get("header")
                    .and_then(Value::as_str)
                    .unwrap_or("Question");
                let prompt = question
                    .get("question")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let options: Vec<Value> = question
                    .get("options")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|opt| {
                                let label = opt.get("label").and_then(Value::as_str)?;
                                Some(json!({
                                    "id": label,
                                    "label": label,
                                    "description": opt.get("description").and_then(Value::as_str),
                                }))
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let multi_select = question
                    .get("multiSelect")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let payload = json!({
                    "type": "ask_user",
                    "title": title,
                    "prompt": prompt,
                    "options": options,
                    "multi_select": multi_select,
                    "allow_free_text": true,
                });
                let Some(reply) = post_json(&client, &url, token.as_deref(), &payload, 600).await
                else {
                    return Ok(());
                };
                let Some(answer) = reply.get("answer").filter(|v| v.is_object()) else {
                    return Ok(());
                };
                let formatted = if answer
                    .get("cancelled")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    "Cancelled".to_owned()
                } else {
                    let mut parts: Vec<String> = answer
                        .get("selected_option_ids")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(str::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    if let Some(free) = answer
                        .get("free_text")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        parts.push(free.to_owned());
                    }
                    parts.join(", ")
                };
                answers.push(format!("{prompt}: {formatted}"));
            }
            if !answers.is_empty() {
                let out = json!({
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": format!("User answered in IM:\n{}", answers.join("\n")),
                    }
                });
                println!("{out}");
            }
        }
        "SessionStart" | "PostToolUse" | "Stop" | "Notification" => {
            if event == "Notification" && interact_url.is_some() {
                return Ok(());
            }
            let Some(url) = hook_url else {
                return Ok(());
            };
            let payload = match event {
                "SessionStart" => json!({
                    "type": "session_bound",
                    "agent_kind": "claude",
                    "agent_session_id": input.get("session_id"),
                    "transcript_path": input.get("transcript_path"),
                }),
                "PostToolUse" => json!({
                    "type": "tool_call",
                    "tool_call_id": input.get("tool_use_id").and_then(Value::as_str).unwrap_or_default(),
                    "title": input.get("tool_name").and_then(Value::as_str).unwrap_or_default(),
                    "status": "completed",
                }),
                "Stop" => json!({
                    "type": "turn_completed",
                    "summary": input.get("last_assistant_message"),
                }),
                "Notification"
                    if input.get("notification_type").and_then(Value::as_str)
                        == Some("permission_prompt") =>
                {
                    json!({
                        "type": "approval_needed",
                        "title": input.get("title").and_then(Value::as_str).unwrap_or_default(),
                        "summary": input.get("message").and_then(Value::as_str).unwrap_or_default(),
                    })
                }
                _ => return Ok(()),
            };
            let _ = post_json(&client, &url, token.as_deref(), &payload, 2).await;
        }
        _ => {}
    }

    Ok(())
}

fn env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
}

async fn post_json(
    client: &reqwest::Client,
    url: &str,
    token: Option<&str>,
    payload: &Value,
    timeout_secs: u64,
) -> Option<Value> {
    let mut req = client
        .post(url)
        .timeout(Duration::from_secs(timeout_secs))
        .json(payload);
    if let Some(t) = token {
        req = req.bearer_auth(t);
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let text = resp.text().await.ok()?;
    if text.trim().is_empty() {
        return Some(Value::Null);
    }
    serde_json::from_str(&text).ok()
}
