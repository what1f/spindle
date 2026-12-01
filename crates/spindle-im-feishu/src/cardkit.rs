mod interactive;
pub(crate) use interactive::{approval, question};

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use reqwest::Method;
use serde::Serialize;
use serde_json::{Value, json};
use spindle_core::{CopyOverrides, CreateThreadRequest, SpindleResult, StreamCardHandle};
use tokio::{sync::Mutex, time::Instant};

use crate::client::{Client, required};

#[derive(Serialize)]
struct LocalizedText<'a> {
    en_us: &'a str,
    zh_cn: &'a str,
}

impl<'a> LocalizedText<'a> {
    fn new(copy: &CopyOverrides, custom: Option<&'a str>, en: &'a str, zh: &'a str) -> Self {
        let fixed = custom
            .filter(|s| !s.trim().is_empty())
            .or(match copy.locale.as_deref() {
                Some("en") => Some(en),
                Some("zh") => Some(zh),
                _ => None,
            });
        Self {
            en_us: fixed.unwrap_or(en),
            zh_cn: fixed.unwrap_or(zh),
        }
    }

    fn plain(&self) -> Value {
        json!({"tag":"plain_text", "content":self.en_us, "i18n_content":self})
    }
}

fn plain(text: &str) -> Value {
    json!({"tag":"plain_text","content":text})
}

fn card(title: Value, elements: Vec<Value>, color: &str) -> Value {
    json!({
        "schema":"2.0",
        "config":{"update_multi":true},
        "header":{"title":title,"template":color},
        "body":{"elements":elements}
    })
}

fn localized_card(title: Value, elements: Vec<Value>, color: &str) -> Value {
    let mut card = card(title, elements, color);
    card["config"]["locales"] = json!(["en_us", "zh_cn"]);
    card
}

fn markdown(text: &str) -> Value {
    json!({"tag":"markdown","content":text})
}

pub(crate) fn root(req: &CreateThreadRequest) -> Value {
    let elements = req
        .initial_prompt
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(markdown);
    let mut card = card(plain(&req.title), elements.into_iter().collect(), "blue");
    if let Some(subtitle) = req.subtitle.as_deref().filter(|s| !s.is_empty()) {
        card["header"]["subtitle"] = json!({"tag":"plain_text","content":subtitle});
    }
    card
}

pub(crate) fn entry(title: &str, url: &str, copy: &CopyOverrides) -> Value {
    let label = LocalizedText::new(
        copy,
        copy.open_chat_label.as_deref(),
        "Open chat",
        "打开群聊",
    );
    let button = json!({
        "tag":"button","type":"primary","text":label.plain(),
        "behaviors":[{"type":"open_url","default_url":url}]
    });
    localized_card(plain(title), vec![button], "blue")
}

pub(crate) fn submitted(copy: &CopyOverrides) -> Value {
    let text = LocalizedText::new(copy, copy.submitted_toast.as_deref(), "Submitted", "已提交");
    json!({"toast":{"type":"success","content":text.en_us,"i18n":text}})
}

pub(crate) fn resolved(title: &str, summary: &str) -> Value {
    card(plain(title), vec![markdown(summary)], "grey")
}

fn progress(title: &str, body: &str, color: &str) -> Value {
    let mut element = markdown(body);
    element["element_id"] = json!("stream_md");
    card(plain(title), vec![element], color)
}

fn entity(card: &Value) -> Value {
    json!({"type":"card_json","data":card.to_string()})
}

pub(crate) async fn start(
    client: Arc<Client>,
    root: &str,
    title: &str,
    body: &str,
) -> SpindleResult<Box<dyn StreamCardHandle>> {
    let mut initial = progress(title, body, "blue");
    initial["config"]["streaming_mode"] = json!(true);
    let entity_id = client
        .api(
            Method::POST,
            "/open-apis/cardkit/v1/cards",
            &entity(&initial),
        )
        .await
        .and_then(|data| required(&data, "card_id"));
    let (card_id, content) = match entity_id {
        Ok(id) => (
            Some(id.clone()),
            json!({"type":"card","data":{"card_id":id}}),
        ),
        Err(e) => {
            tracing::warn!(error = %e, "Using message updates for this Feishu card");
            (None, progress(title, body, "blue"))
        }
    };
    let message_id = client.reply(root, "interactive", content).await?;
    Ok(Box::new(Stream(Arc::new(StreamInner {
        client,
        message_id,
        card_id,
        title: title.into(),
        state: Mutex::new(StreamState {
            sequence: 0,
            phase: Phase::Streaming,
            next_update: Instant::now(),
            pending: None,
            scheduled: false,
        }),
    }))))
}

struct Stream(Arc<StreamInner>);

struct StreamInner {
    client: Arc<Client>,
    message_id: String,
    card_id: Option<String>,
    title: String,
    state: Mutex<StreamState>,
}

#[derive(PartialEq)]
enum Phase {
    Streaming,
    Finishing,
    SettingsClosed,
    Finished,
}

struct StreamState {
    sequence: i64,
    phase: Phase,
    next_update: Instant,
    pending: Option<String>,
    scheduled: bool,
}

impl StreamState {
    fn next_sequence(&mut self) -> i64 {
        self.sequence += 1;
        self.sequence
    }
}

impl StreamInner {
    async fn flush(&self, state: &mut StreamState) -> SpindleResult<()> {
        let Some(text) = state.pending.take() else {
            return Ok(());
        };
        state.next_update = Instant::now() + Duration::from_millis(200);
        if let Some(id) = &self.card_id {
            self.client
                .api(
                    Method::PUT,
                    &format!("/open-apis/cardkit/v1/cards/{id}/elements/stream_md/content"),
                    &json!({"sequence":state.next_sequence(),"content":text}),
                )
                .await?;
        } else {
            self.client
                .patch_card(&self.message_id, progress(&self.title, &text, "blue"))
                .await?;
        }
        Ok(())
    }
}

#[async_trait]
impl StreamCardHandle for Stream {
    fn message_id(&self) -> &str {
        &self.0.message_id
    }

    async fn update_markdown(&self, markdown: &str) -> SpindleResult<()> {
        let inner = &self.0;
        let mut state = inner.state.lock().await;
        if state.phase != Phase::Streaming {
            return Ok(());
        }
        state.pending = Some(markdown.into());
        if state.scheduled {
            return Ok(());
        }
        let deadline = state.next_update;
        if Instant::now() >= deadline {
            return inner.flush(&mut state).await;
        }
        state.scheduled = true;
        let inner = Arc::clone(inner);
        tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            let mut state = inner.state.lock().await;
            state.scheduled = false;
            if let Err(e) = inner.flush(&mut state).await {
                tracing::warn!(error = %e, "Could not update Feishu card");
            }
        });
        Ok(())
    }

    async fn finish(&self, title: &str, markdown: &str, status_tag: &str) -> SpindleResult<()> {
        let inner = &self.0;
        let mut state = inner.state.lock().await;
        if state.phase == Phase::Finished {
            return Ok(());
        }
        state.pending = None;
        if state.phase == Phase::Streaming {
            state.phase = Phase::Finishing;
        }
        let color = match status_tag {
            "failed" => "red",
            "blocked" => "orange",
            "done" => "green",
            _ => "grey",
        };
        let final_card = progress(title, markdown, color);
        if let Some(id) = &inner.card_id {
            let path = format!("/open-apis/cardkit/v1/cards/{id}");
            if state.phase == Phase::Finishing {
                inner.client.api(Method::PATCH, &format!("{path}/settings"), &json!({
                    "settings":json!({"streaming_mode":false}).to_string(),"sequence":state.next_sequence()
                })).await?;
                state.phase = Phase::SettingsClosed;
            }
            inner
                .client
                .api(
                    Method::PUT,
                    &path,
                    &json!({"card":entity(&final_card),"sequence":state.next_sequence()}),
                )
                .await?;
        } else {
            inner
                .client
                .patch_card(&inner.message_id, final_card)
                .await?;
        }
        state.phase = Phase::Finished;
        Ok(())
    }
}
