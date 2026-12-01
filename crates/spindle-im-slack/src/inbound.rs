use crate::{
    blocks,
    client::{SlackClient, field},
};
use serde_json::Value;
use spindle_core::{
    Actor, ActorKind, BotIdentity, ImPlatform, InboundImEvent, Mention, SpindleResult,
};
use std::collections::VecDeque;

fn mentions(text: &str, bot: &BotIdentity) -> Vec<Mention> {
    let mut mentions = Vec::new();
    for rest in text.split("<@").skip(1) {
        let Some((mention, _)) = rest.split_once('>') else {
            continue;
        };
        let (id, label) = match mention.split_once('|') {
            Some((id, name)) => (id, Some(name)),
            None => (mention, None),
        };
        if !id.starts_with(['U', 'W'])
            || !id.bytes().all(|b| b.is_ascii_alphanumeric())
            || mentions.iter().any(|m: &Mention| m.id == id)
        {
            continue;
        }
        let is_worker = id == bot.bot_id;
        let name = label.unwrap_or(if is_worker { &bot.bot_name } else { id });
        mentions.push(Mention {
            id: id.into(),
            name: name.into(),
            is_worker,
        });
    }
    mentions
}

pub(crate) async fn thread_message(
    client: &SlackClient,
    event: &Value,
    recent: &mut VecDeque<(String, String)>,
) -> SpindleResult<Option<InboundImEvent>> {
    if !matches!(field(event, "type"), Some("message" | "app_mention"))
        || field(event, "subtype").is_some_and(|s| s != "file_share")
    {
        return Ok(None);
    }
    let (Some(root), Some(channel), Some(ts), Some(user)) = (
        field(event, "thread_ts"),
        field(event, "channel"),
        field(event, "ts"),
        field(event, "user"),
    ) else {
        return Ok(None);
    };
    let identity = client.identity().await?;
    let bot_id = field(event, "bot_id");
    if user == identity.bot.bot_id
        || bot_id.is_some_and(|id| Some(id) == identity.bot_id.as_deref())
    {
        return Ok(None);
    }
    // Slack can deliver the same reply via both message and app_mention subscriptions.
    let key = (channel.to_owned(), ts.to_owned());
    if recent.contains(&key) {
        return Ok(None);
    }
    let mut attachments = Vec::new();
    for file in event["files"].as_array().into_iter().flatten() {
        match client.download(file).await {
            Ok(file) => attachments.push(file),
            Err(error) => tracing::warn!(%error, "Slack attachment download failed"),
        }
    }
    let text = field(event, "text").unwrap_or("");
    let sender = Actor {
        kind: if bot_id.is_some() {
            ActorKind::HostBot
        } else {
            ActorKind::Human
        },
        id: user.into(),
        name: client.display_name(user).await,
    };
    if recent.len() == 512 {
        recent.pop_front();
    }
    recent.push_back(key);
    Ok(Some(InboundImEvent::ThreadMessage {
        platform: ImPlatform::Slack,
        chat_id: channel.into(),
        root_message_id: root.into(),
        thread_id: Some(root.into()),
        message_id: ts.into(),
        sender,
        text: text.into(),
        mentions: mentions(text, &identity.bot),
        attachments,
    }))
}

pub(crate) fn interaction(payload: &Value) -> Option<InboundImEvent> {
    if field(payload, "type")? != "block_actions" {
        return None;
    }
    let action = payload["actions"].as_array()?.first()?;
    let id = field(action, "action_id")?;
    let data: Value = serde_json::from_str(field(action, "value")?).ok()?;
    let session_id = field(&data, "session_id")?.into();
    let user = &payload["user"];
    let user_id = field(user, "id")?;
    let operator = Actor {
        kind: ActorKind::Human,
        id: user_id.into(),
        name: field(user, "name")
            .or_else(|| field(user, "username"))
            .unwrap_or(user_id)
            .into(),
    };
    if let Some(clicked) = id.strip_prefix(blocks::APPROVAL) {
        let option_id = field(&data, "option_id")?;
        if clicked != option_id {
            return None;
        }
        return Some(InboundImEvent::ApprovalAction {
            platform: ImPlatform::Slack,
            session_id,
            approval_id: field(&data, "approval_id")?.into(),
            option_id: option_id.into(),
            operator,
        });
    }
    let question_id = field(&data, "question_id")?.into();
    let mut selected_option_ids = Vec::new();
    let mut free_text = None;
    match id {
        blocks::SUBMIT => {
            for block in payload["state"]["values"].as_object()?.values() {
                for input in block.as_object()?.values() {
                    match field(input, "type") {
                        Some("static_select") => {
                            if let Some(id) = field(&input["selected_option"], "value") {
                                selected_option_ids.push(id.into());
                            }
                        }
                        Some("multi_static_select") => {
                            selected_option_ids.extend(
                                input["selected_options"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .filter_map(|v| field(v, "value"))
                                    .map(str::to_owned),
                            );
                        }
                        Some("plain_text_input") => {
                            free_text = field(input, "value")
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned);
                        }
                        _ => {}
                    }
                }
            }
        }
        blocks::CANCEL => {}
        id if id
            .strip_prefix(blocks::OPTION)
            .is_some_and(|i| i.parse::<usize>().is_ok()) =>
        {
            selected_option_ids.push(field(&data, "option_id")?.into());
        }
        _ => return None,
    }
    Some(InboundImEvent::QuestionAnswered {
        platform: ImPlatform::Slack,
        session_id,
        question_id,
        selected_option_ids,
        free_text,
        cancelled: id == blocks::CANCEL,
        operator,
    })
}
