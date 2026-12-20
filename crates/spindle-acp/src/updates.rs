use agent_client_protocol_schema::v1 as acp;
use serde_json::{Value, json};
use spindle_core::{
    AgentEvent, ApprovalDecision, ApprovalId, ApprovalOption, SpindleError, SpindleResult,
};
use std::collections::HashMap;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};

struct PendingApproval {
    options: Vec<ApprovalOption>,
    decision: oneshot::Sender<ApprovalDecision>,
}

#[derive(Default)]
pub(super) struct Updates {
    pub text: String,
    tools: HashMap<acp::ToolCallId, acp::ToolCall>,
    approvals: HashMap<ApprovalId, PendingApproval>,
    waiters: JoinSet<()>,
}

fn truncate_line(text: &str, max_chars: usize) -> String {
    let single = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    if single.chars().count() <= max_chars {
        single
    } else {
        let mut out: String = single.chars().take(max_chars.saturating_sub(1)).collect();
        out.push('…');
        out
    }
}

fn input_detail(tool: &acp::ToolCall) -> Option<String> {
    if let Some(input) = &tool.raw_input {
        for key in [
            "command",
            "cmd",
            "path",
            "file_path",
            "filePath",
            "pattern",
            "query",
            "url",
            "description",
        ] {
            if let Some(value) = input.get(key).and_then(Value::as_str) {
                let trimmed = value.trim();
                if !trimmed.is_empty() {
                    return Some(truncate_line(trimmed, 140));
                }
            }
        }
    }
    tool.locations
        .first()
        .map(|loc| truncate_line(&loc.path.display().to_string(), 140))
        .filter(|s| !s.is_empty())
}

fn summary(tool: &acp::ToolCall) -> Option<String> {
    let parts: Vec<_> = tool
        .content
        .iter()
        .filter_map(|item| match item {
            acp::ToolCallContent::Content(item) => match &item.content {
                acp::ContentBlock::Text(text) => Some(text.text.clone()),
                _ => None,
            },
            acp::ToolCallContent::Diff(diff) => Some(diff.path.display().to_string()),
            _ => None,
        })
        .filter(|s| !s.is_empty())
        .collect();
    if !parts.is_empty() {
        return Some(parts.join("\n"));
    }
    input_detail(tool)
}

impl Updates {
    fn patch_tool(&mut self, patch: acp::ToolCallUpdate) -> &acp::ToolCall {
        let tool = self
            .tools
            .entry(patch.tool_call_id.clone())
            .or_insert_with(|| acp::ToolCall::new(patch.tool_call_id, String::new()));
        tool.update(patch.fields);
        tool
    }

    pub fn notification(&mut self, update: acp::SessionUpdate) -> Option<AgentEvent> {
        let patch = match update {
            acp::SessionUpdate::AgentMessageChunk(chunk) => {
                let acp::ContentBlock::Text(content) = chunk.content else {
                    return None;
                };
                self.text.push_str(&content.text);
                return Some(AgentEvent::TextDelta { text: content.text });
            }
            acp::SessionUpdate::AgentThoughtChunk(chunk) => {
                let acp::ContentBlock::Text(content) = chunk.content else {
                    return None;
                };
                return Some(AgentEvent::ThoughtDelta { text: content.text });
            }
            acp::SessionUpdate::ToolCall(tool) => tool.into(),
            acp::SessionUpdate::ToolCallUpdate(patch) => patch,
            _ => return None,
        };
        let tool = self.patch_tool(patch);
        let kind = json!(tool.kind).as_str().map(str::to_owned);
        Some(AgentEvent::ToolCall {
            tool_call_id: tool.tool_call_id.to_string(),
            title: tool.title.clone(),
            kind,
            status: json!(tool.status).as_str()?.to_owned(),
            detail: input_detail(tool),
            summary: summary(tool),
        })
    }

    pub fn request_permission(
        &mut self,
        request: acp::RequestPermissionRequest,
        id: Value,
        writer: mpsc::UnboundedSender<Value>,
        events: &mpsc::UnboundedSender<AgentEvent>,
    ) {
        let approval_id = ApprovalId::new();
        let tool = self.patch_tool(request.tool_call);
        let options: Vec<_> = request
            .options
            .into_iter()
            .map(|o| ApprovalOption {
                option_id: o.option_id.to_string(),
                label: o.name,
                kind: json!(o.kind)
                    .as_str()
                    .expect("permission kind serializes as a string")
                    .to_owned(),
            })
            .collect();
        let event = AgentEvent::ApprovalRequested {
            approval_id: approval_id.clone(),
            title: tool.title.clone(),
            summary: summary(tool).unwrap_or_default(),
            options: options.clone(),
        };

        let (decision, rx) = oneshot::channel::<ApprovalDecision>();
        if events.send(event).is_ok() {
            self.approvals
                .insert(approval_id, PendingApproval { options, decision });
        }
        while self.waiters.try_join_next().is_some() {}
        self.waiters.spawn(async move {
            let outcome = match rx.await {
                Ok(choice) if !choice.cancelled => {
                    json!({"outcome":"selected", "optionId":choice.option_id})
                }
                _ => json!({"outcome":"cancelled"}),
            };
            let _ = writer.send(json!({"jsonrpc":"2.0", "id":id, "result":{"outcome":outcome}}));
        });
    }

    pub fn resolve(&mut self, id: ApprovalId, decision: ApprovalDecision) -> SpindleResult<()> {
        use std::collections::hash_map::Entry;
        let Entry::Occupied(entry) = self.approvals.entry(id.clone()) else {
            return Err(SpindleError::NotFound(id.to_string()));
        };
        if !decision.cancelled
            && !entry
                .get()
                .options
                .iter()
                .any(|o| o.option_id == decision.option_id)
        {
            return Err(SpindleError::InvalidInput("Unknown approval option".into()));
        }
        entry
            .remove()
            .decision
            .send(decision)
            .map_err(|_| SpindleError::NotFound(id.to_string()))
    }

    pub fn cancel_approvals(&mut self) {
        self.approvals.clear();
    }

    pub fn finish_turn(&mut self) -> String {
        self.cancel_approvals();
        self.tools.clear();
        std::mem::take(&mut self.text)
    }

    pub async fn drain_permissions(&mut self) {
        self.cancel_approvals();
        while self.waiters.join_next().await.is_some() {}
    }
}
