use std::{io, path::Path};

use crate::{
    DiscordTransport,
    client::{Client, field, http_error},
    components::{Pending, modal},
    copy::Copy,
};
use serde_json::{Value, json};
use spindle_core::{
    Actor, ActorKind, Attachment, BotIdentity, ImPlatform, InboundImEvent, Mention, SpindleError,
    SpindleResult,
};
use tokio::{fs, io::AsyncWriteExt};

fn actor(user: &Value, nick: &Value) -> Option<Actor> {
    let id = user["id"].as_str()?;
    let name = nick
        .as_str()
        .or(user["global_name"].as_str())
        .or(user["username"].as_str())
        .unwrap_or(id);
    Some(Actor {
        kind: if user["bot"] == true {
            ActorKind::HostBot
        } else {
            ActorKind::Human
        },
        id: id.into(),
        name: name.into(),
    })
}

fn mentions(message: &Value, content: &str, bot: &BotIdentity) -> Vec<Mention> {
    let mut mentions = Vec::new();
    let mut add = |id: &str, name: &str| {
        if !mentions.iter().any(|m: &Mention| m.id == id) {
            mentions.push(Mention {
                id: id.into(),
                name: name.into(),
                is_worker: id == bot.bot_id,
            });
        }
    };
    for user in message["mentions"].as_array().into_iter().flatten() {
        if let Some(user) = actor(user, &user["member"]["nick"]) {
            add(&user.id, &user.name);
        }
    }
    for tag in content.split("<@").skip(1) {
        if let Some((raw, _)) = tag.split_once('>') {
            let id = raw.strip_prefix('!').unwrap_or(raw);
            if !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()) {
                add(id, if id == bot.bot_id { &bot.bot_name } else { id });
            }
        }
    }
    mentions
}

pub(crate) async fn message(
    client: &Client,
    bot: &BotIdentity,
    data: Value,
) -> Option<InboundImEvent> {
    let sender = actor(&data["author"], &data["member"]["nick"])?;
    if sender.id == bot.bot_id {
        return None;
    }
    let channel = data["channel_id"].as_str()?;
    let message_id = data["id"].as_str()?;
    let text = data["content"].as_str().unwrap_or("");
    let mut attachments = Vec::new();
    for file in data["attachments"].as_array().into_iter().flatten() {
        match download(client, file).await {
            Ok(attachment) => attachments.push(attachment),
            Err(error) => {
                tracing::warn!(%message_id, %error, "Could not download Discord attachment")
            }
        }
    }
    Some(InboundImEvent::ThreadMessage {
        platform: ImPlatform::Discord,
        chat_id: channel.into(),
        root_message_id: channel.into(),
        thread_id: Some(channel.into()),
        message_id: message_id.into(),
        sender,
        text: text.into(),
        mentions: mentions(&data, text, bot),
        attachments,
    })
}

fn file_error(e: std::io::Error) -> SpindleError {
    SpindleError::Im(format!("Cannot save attachment: {e}"))
}

async fn download(client: &Client, file: &Value) -> SpindleResult<Attachment> {
    let url = field(file, "url")?;
    let filename = Path::new(field(file, "filename")?)
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| SpindleError::Im("Invalid Discord attachment name".into()))?;
    // Never send the Bot authorization header to attachment hosts.
    let mut response = client
        .http
        .get(url)
        .send()
        .await
        .map_err(http_error)?
        .error_for_status()
        .map_err(http_error)?;
    let base = client
        .config
        .attachment_dir
        .clone()
        .unwrap_or_else(|| std::env::temp_dir().join("spindle-attachments"));
    fs::create_dir_all(&base).await.map_err(file_error)?;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut path = base.join(filename);
    let mut suffix = 0u64;
    let mut output = loop {
        match options.open(&path).await {
            Ok(file) => break file,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                suffix += 1;
                path = base.join(format!("{suffix}-{filename}"));
            }
            Err(e) => return Err(file_error(e)),
        }
    };
    let written = async {
        let mut size = 0;
        while let Some(chunk) = response.chunk().await.map_err(http_error)? {
            output.write_all(&chunk).await.map_err(file_error)?;
            size += chunk.len() as u64;
        }
        output.flush().await.map_err(file_error)?;
        Ok(size)
    }
    .await;
    if written.is_err() {
        let _ = fs::remove_file(&path).await;
    }
    Ok(Attachment {
        filename: filename.into(),
        mime_type: file["content_type"].as_str().map(str::to_owned),
        local_path: path.to_string_lossy().into(),
        size_bytes: Some(written?),
        im_file_key: file["id"].as_str().map(str::to_owned),
    })
}

#[derive(Default)]
pub(crate) struct Interaction {
    pub modal: Option<Value>,
    pub event: Option<InboundImEvent>,
}

impl Interaction {
    pub fn response(&mut self) -> Value {
        self.modal.take().unwrap_or_else(|| json!({"type": 6}))
    }
}

fn free_text(components: &Value) -> Option<String> {
    components.as_array()?.iter().find_map(|node| {
        let input = &node["component"];
        if input["custom_id"] == "free_text" {
            input["value"].as_str()
        } else {
            node["components"]
                .as_array()?
                .iter()
                .find(|v| v["custom_id"] == "free_text")?["value"]
                .as_str()
        }
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    })
}

impl DiscordTransport {
    // Called in dispatch order, before any HTTP await. A Submit always observes its preceding Select.
    pub(crate) fn interaction(&self, interaction: &Value) -> Option<Interaction> {
        let ty = interaction["type"].as_u64()?;
        let data = &interaction["data"];
        let custom_id = data["custom_id"].as_str()?.strip_prefix("spindle:")?;
        let (action, key) = custom_id.split_once(':')?;
        let member = &interaction["member"];
        let user = member.get("user").unwrap_or(&interaction["user"]);
        let operator = actor(user, &member["nick"])?;
        let platform = ImPlatform::Discord;
        let mut cards = self.cards.lock().unwrap();
        if action == "appr" && ty == 3 {
            let (first, rest) = key.split_once(':')?;
            let (session_id, approval_id, option_id) = if first.starts_with('~') {
                let Pending::Approval(spec) = cards.pending.get(first)? else {
                    return None;
                };
                (
                    spec.session_id.clone(),
                    spec.approval_id.clone(),
                    spec.options
                        .get(rest.parse::<usize>().ok()?)?
                        .option_id
                        .clone(),
                )
            } else {
                let (approval, option) = rest.split_once(':')?;
                (first.into(), approval.into(), option.to_owned())
            };
            return Some(Interaction {
                modal: None,
                event: Some(InboundImEvent::ApprovalAction {
                    platform,
                    session_id,
                    approval_id,
                    option_id,
                    operator,
                }),
            });
        }

        let (idx, key) = if action == "qopt" {
            let (idx, key) = key.split_once(':')?;
            (Some(idx.parse::<usize>().ok()?), key)
        } else {
            (None, key)
        };
        let Pending::Question { spec, selections } = cards.pending.get_mut(key)? else {
            return None;
        };
        let mut cancelled = false;
        let mut text = None;
        let choices = match (action, ty) {
            ("qopt", 3) => vec![spec.options.get(idx?)?.id.clone()],
            ("qcancel", 3) => {
                cancelled = true;
                Vec::new()
            }
            ("qsel", 3) => {
                let selected: Vec<_> = data["values"]
                    .as_array()?
                    .iter()
                    .map(|v| {
                        let idx = v.as_str()?.parse::<usize>().ok()?;
                        Some(spec.options.get(idx)?.id.clone())
                    })
                    .collect::<Option<_>>()?;
                if !spec.multi_select && selected.len() > 1 {
                    return None;
                }
                selections.insert(operator.id, selected);
                return Some(Interaction::default());
            }
            ("qtxt", 3) if spec.allow_free_text => {
                return Some(Interaction {
                    modal: Some(modal(key, spec, Copy::new(&self.client.config.copy))),
                    event: None,
                });
            }
            ("qmodal", 5) if spec.allow_free_text => {
                text = Some(free_text(&data["components"])?);
                selections.get(&operator.id).cloned().unwrap_or_default()
            }
            ("qsub", 3) => selections
                .get(&operator.id)
                .filter(|s| !s.is_empty())?
                .clone(),
            _ => return None,
        };
        Some(Interaction {
            modal: None,
            event: Some(InboundImEvent::QuestionAnswered {
                platform,
                session_id: spec.session_id.clone(),
                question_id: spec.question_id.clone(),
                selected_option_ids: choices,
                free_text: text,
                cancelled,
                operator,
            }),
        })
    }
}
