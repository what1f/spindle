//! Normalize complete Feishu callback bodies before dispatch to the gateway.
use serde_json::Value;
use spindle_core::{Actor, ActorKind, BotIdentity, ImPlatform, InboundImEvent, Mention};

use crate::client::{Client, Resource, field};

pub(crate) struct PendingEvent {
    pub(crate) event: InboundImEvent,
    resources: Vec<Resource>,
}

impl PendingEvent {
    pub(crate) async fn resolve(mut self, client: &Client) -> InboundImEvent {
        if let InboundImEvent::ThreadMessage {
            sender,
            message_id,
            attachments,
            ..
        } = &mut self.event
        {
            if sender.kind == ActorKind::Human {
                sender.name = client.sender_name(&sender.id, &sender.name).await;
            }
            for resource in self.resources {
                match client.download(message_id, resource).await {
                    Ok(attachment) => attachments.push(attachment),
                    Err(error) => {
                        tracing::warn!(%message_id, %error, "Could not download Feishu attachment")
                    }
                }
            }
        }
        self.event
    }
}

pub(crate) fn event(bytes: &[u8], bot: &BotIdentity) -> Option<PendingEvent> {
    let envelope: Value = serde_json::from_slice(bytes).ok()?;
    let event = &envelope["event"];
    match field(&envelope["header"], "event_type")? {
        "im.message.receive_v1" => thread_message(event, bot),
        "card.action.trigger" => Some(PendingEvent {
            event: card_action(event)?,
            resources: Vec::new(),
        }),
        _ => None,
    }
}

fn card_action(event: &Value) -> Option<InboundImEvent> {
    let action = &event["action"];
    let value = &action["value"];
    let session_id = field(value, "session_id")?.into();
    let user = &event["operator"];
    let id = field(user, "open_id")?;
    let operator = Actor {
        kind: ActorKind::Human,
        id: id.into(),
        name: field(user, "name").unwrap_or(id).into(),
    };
    match field(value, "spindle_action")? {
        "approve" => Some(InboundImEvent::ApprovalAction {
            platform: ImPlatform::Feishu,
            session_id,
            approval_id: field(value, "approval_id")?.into(),
            option_id: field(value, "option_id")?.into(),
            operator,
        }),
        "answer_question" => {
            let form = &action["form_value"];
            let selected_option_ids = if let Some(id) = field(value, "option_id")
                .or_else(|| field(form, "selected_option"))
                .or_else(|| field(form, "selected_options"))
            {
                vec![id.to_owned()]
            } else {
                form["selected_options"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            };
            Some(InboundImEvent::QuestionAnswered {
                platform: ImPlatform::Feishu,
                session_id,
                question_id: field(value, "question_id")?.into(),
                selected_option_ids,
                free_text: field(form, "free_text").map(|s| s.trim().to_owned()),
                cancelled: value["cancelled"].as_bool().unwrap_or(false),
                operator,
            })
        }
        _ => None,
    }
}

fn thread_message(event: &Value, bot: &BotIdentity) -> Option<PendingEvent> {
    let message = &event["message"];
    let id = field(message, "message_id")?;
    let thread_id = field(message, "thread_id");
    let root = field(message, "root_id");
    if root.is_none() && thread_id.is_none() {
        return None;
    }
    let sender = &event["sender"];
    let sender_id = field(&sender["sender_id"], "open_id")?;
    let kind = match field(sender, "sender_type")? {
        "user" => ActorKind::Human,
        "app" | "bot" if sender_id == bot.bot_id => ActorKind::WorkerAgent,
        "app" | "bot" => ActorKind::HostBot,
        _ => return None,
    };

    let content: Value = serde_json::from_str(field(message, "content")?).ok()?;
    let mut resources = Vec::new();
    let mut text = match field(message, "message_type")? {
        "text" => content["text"].as_str()?.to_owned(),
        "post" => post_text(&content, &mut resources)?,
        "image" => {
            resources.push(Resource::Image(field(&content, "image_key")?.into()));
            String::new()
        }
        "file" => {
            resources.push(Resource::File {
                key: field(&content, "file_key")?.into(),
                filename: field(&content, "file_name").unwrap_or("attachment").into(),
            });
            String::new()
        }
        _ => return None,
    };
    let mut mentions = Vec::new();
    let mut replacements = Vec::new();
    for mention in message["mentions"].as_array().into_iter().flatten() {
        let Some(id) = field(&mention["id"], "open_id") else {
            continue;
        };
        let name = field(mention, "name").unwrap_or(id);
        mentions.push(Mention {
            id: id.into(),
            name: name.into(),
            is_worker: id == bot.bot_id,
        });
        if let Some(key) = field(mention, "key") {
            replacements.push((key, name));
        }
    }
    // Replace @_user_10 before @_user_1.
    replacements.sort_by_key(|(key, _)| std::cmp::Reverse(key.len()));
    for (key, name) in replacements {
        text = text.replace(key, &format!("@{name}"));
    }
    let name = if kind == ActorKind::WorkerAgent {
        &bot.bot_name
    } else {
        field(sender, "name").unwrap_or(sender_id)
    };
    let event = InboundImEvent::ThreadMessage {
        platform: ImPlatform::Feishu,
        chat_id: field(message, "chat_id")?.into(),
        root_message_id: root
            .or_else(|| field(message, "parent_id"))
            .unwrap_or(id)
            .into(),
        thread_id: thread_id.map(str::to_owned),
        message_id: id.into(),
        sender: Actor {
            kind,
            id: sender_id.into(),
            name: name.into(),
        },
        text: text.trim().into(),
        mentions,
        attachments: Vec::new(),
    };
    Some(PendingEvent { event, resources })
}

fn post_text(content: &Value, resources: &mut Vec<Resource>) -> Option<String> {
    // Received posts normally contain the localized body directly.
    let post = if content["content"].is_array() {
        content
    } else {
        content
            .as_object()?
            .values()
            .find(|v| v["content"].is_array())?
    };
    let mut lines: Vec<String> = field(post, "title")
        .map(str::to_owned)
        .into_iter()
        .collect();
    for row in post["content"].as_array()? {
        let mut line = String::new();
        for node in row.as_array().into_iter().flatten() {
            match field(node, "tag") {
                Some("text" | "a" | "md" | "code_block") => {
                    line.push_str(
                        node["text"]
                            .as_str()
                            .or(node["href"].as_str())
                            .unwrap_or(""),
                    );
                }
                Some("img") => {
                    if let Some(key) = field(node, "image_key") {
                        resources.push(Resource::Image(key.into()));
                    }
                }
                Some("at") => {
                    if let Some(name) = field(node, "user_name") {
                        line.push('@');
                        line.push_str(name);
                    } else if let Some(id) = field(node, "user_id") {
                        if !id.starts_with('@') {
                            line.push('@');
                        }
                        line.push_str(id);
                    }
                }
                _ => {}
            }
        }
        lines.push(line);
    }
    Some(lines.join("\n"))
}
