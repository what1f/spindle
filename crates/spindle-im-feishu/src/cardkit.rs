mod interactive;
mod markdown;
mod timeline;
pub(crate) use interactive::{approval, question};

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use reqwest::Method;
use serde::Serialize;
use serde_json::{Value, json};
use spindle_core::{
    CopyOverrides, CreateThreadRequest, SpindleResult, StreamCardHandle, StreamSegment,
    StreamToolStep, StreamTurn,
};
use tokio::{sync::Mutex, time::Instant};

use crate::client::{Client, required};

static REQUEST_NONCE: AtomicU64 = AtomicU64::new(1);

fn next_uuid(sequence: i64) -> String {
    let nonce = REQUEST_NONCE.fetch_add(1, Ordering::Relaxed);
    format!("sp-{nonce}-{sequence}")
}

#[derive(Serialize)]
pub(crate) struct LocalizedText<'a> {
    pub(crate) en_us: &'a str,
    pub(crate) zh_cn: &'a str,
}

impl<'a> LocalizedText<'a> {
    pub(crate) fn new(
        copy: &CopyOverrides,
        custom: Option<&'a str>,
        en: &'a str,
        zh: &'a str,
    ) -> Self {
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

    pub(crate) fn plain(&self) -> Value {
        json!({"tag":"plain_text", "content":self.en_us, "i18n_content":self})
    }
}

fn plain(text: &str) -> Value {
    json!({"tag":"plain_text","content":text})
}

fn card(title: Value, elements: Vec<Value>, color: Option<&str>) -> Value {
    let mut header = json!({"title": title});
    if let Some(color) = color {
        header["template"] = json!(color);
    }
    json!({
        "schema":"2.0",
        "config":{"width_mode":"default","update_multi":true},
        "header":header,
        "body":{"elements":elements}
    })
}

fn localized_card(title: Value, elements: Vec<Value>, color: &str) -> Value {
    let mut card = card(title, elements, Some(color));
    card["config"]["locales"] = json!(["en_us", "zh_cn"]);
    card
}

fn markdown(text: &str) -> Value {
    json!({"tag":"markdown","content":markdown::normalize_markdown(text)})
}

pub(crate) fn root(req: &CreateThreadRequest) -> Value {
    let elements = req
        .initial_prompt
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(markdown);
    let mut card = card(plain(&req.title), elements.into_iter().collect(), None);
    card["config"]["summary"] = json!({"content": req.title});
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
    card(plain(title), vec![markdown(summary)], Some("grey"))
}

fn entity(card: &Value) -> Value {
    json!({"type":"card_json","data":card.to_string()})
}

pub(crate) async fn start(
    client: Arc<Client>,
    root: &str,
    _title: &str,
    body: &str,
) -> SpindleResult<Box<dyn StreamCardHandle>> {
    let initial = timeline::initial_streaming_card(client.copy(), body);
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
            let fallback_turn = StreamTurn::from_markdown(body);
            (
                None,
                timeline::final_card(client.copy(), &fallback_turn, "running"),
            )
        }
    };
    let message_id = client.reply(root, "interactive", content).await?;
    Ok(Box::new(Stream(Arc::new(StreamInner {
        client,
        message_id,
        card_id,
        state: Mutex::new(StreamState {
            sequence: 0,
            phase: Phase::Streaming,
            next_update: Instant::now(),
            pending: None,
            scheduled: false,
            added_segments: HashSet::new(),
            collapsed_thinking: HashSet::new(),
            collapsed_tools: HashSet::new(),
            last_tool_steps: HashMap::new(),
            streamed_content: HashMap::new(),
        }),
    }))))
}

struct Stream(Arc<StreamInner>);

struct StreamInner {
    client: Arc<Client>,
    message_id: String,
    card_id: Option<String>,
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
    pending: Option<StreamTurn>,
    scheduled: bool,
    added_segments: HashSet<String>,
    collapsed_thinking: HashSet<String>,
    collapsed_tools: HashSet<String>,
    last_tool_steps: HashMap<String, Vec<StreamToolStep>>,
    streamed_content: HashMap<String, String>,
}

impl StreamState {
    fn next_sequence(&mut self) -> i64 {
        self.sequence += 1;
        self.sequence
    }

    fn record_full_snapshot(&mut self, turn: &StreamTurn) {
        let last_idx = turn.segments.len().saturating_sub(1);
        for (idx, seg) in turn.segments.iter().enumerate() {
            let is_last = idx == last_idx;
            match seg {
                StreamSegment::Thinking { id, text, done, .. } => {
                    self.added_segments.insert(id.clone());
                    if *done {
                        self.collapsed_thinking.insert(id.clone());
                    }
                    let normalized = markdown::normalize_markdown(text);
                    if !normalized.is_empty() {
                        self.streamed_content
                            .insert(timeline::thinking_md_id(id), normalized);
                    }
                }
                StreamSegment::Tools { id, steps } => {
                    self.added_segments.insert(id.clone());
                    let has_running = steps
                        .iter()
                        .any(|s| s.status == spindle_core::ToolStepStatus::Running);
                    if !has_running && !is_last {
                        self.collapsed_tools.insert(id.clone());
                    }
                    self.last_tool_steps.insert(id.clone(), steps.clone());
                }
                StreamSegment::Markdown { id, text } => {
                    self.added_segments.insert(id.clone());
                    let normalized = markdown::normalize_markdown(text);
                    if !normalized.is_empty() {
                        self.streamed_content.insert(id.clone(), normalized);
                    }
                }
            }
        }
    }
}

impl StreamInner {
    async fn flush(&self, state: &mut StreamState) -> SpindleResult<()> {
        let Some(turn) = state.pending.take() else {
            return Ok(());
        };
        state.next_update = Instant::now() + Duration::from_millis(200);
        let copy = self.client.copy();

        let Some(id) = &self.card_id else {
            self.client
                .patch_card(
                    &self.message_id,
                    timeline::final_card(copy, &turn, "running"),
                )
                .await?;
            return Ok(());
        };

        // Pass 1: apply structural changes (new timeline segments, updated tool panels,
        // newly completed thinking panels) in a single CardKit batch_update.
        let mut actions = Vec::new();
        let mut newly_added = Vec::new();
        let mut newly_collapsed = Vec::new();
        let mut newly_collapsed_tools = Vec::new();
        let mut updated_tools = Vec::new();
        let mut initial_streamed = Vec::new();

        let last_idx = turn.segments.len().saturating_sub(1);
        for (idx, seg) in turn.segments.iter().enumerate() {
            let is_last = idx == last_idx;
            match seg {
                StreamSegment::Thinking {
                    id: seg_id,
                    text,
                    elapsed_ms,
                    done,
                } => {
                    if !state.added_segments.contains(seg_id) {
                        let element = timeline::segment_element(seg, copy, true, is_last);
                        actions.push(json!({
                            "action": "add_elements",
                            "params": {
                                "type": "insert_before",
                                "target_element_id": timeline::LOADING_ELEMENT_ID,
                                "elements": [element]
                            }
                        }));
                        newly_added.push(seg_id.clone());
                        if *done {
                            newly_collapsed.push(seg_id.clone());
                        }
                        let normalized = markdown::normalize_markdown(text);
                        if !normalized.is_empty() {
                            initial_streamed.push((timeline::thinking_md_id(seg_id), normalized));
                        }
                    } else if *done && !state.collapsed_thinking.contains(seg_id) {
                        actions.push(json!({
                            "action": "partial_update_element",
                            "params": {
                                "element_id": seg_id,
                                "partial_element": {
                                    "expanded": false,
                                    "header": timeline::thinking_header(*elapsed_ms, true, copy)
                                }
                            }
                        }));
                        newly_collapsed.push(seg_id.clone());
                    }
                }
                StreamSegment::Tools { id: seg_id, steps } => {
                    let has_running = steps
                        .iter()
                        .any(|s| s.status == spindle_core::ToolStepStatus::Running);
                    let should_collapse = !has_running && !is_last;
                    if !state.added_segments.contains(seg_id) {
                        let element = timeline::segment_element(seg, copy, true, is_last);
                        actions.push(json!({
                            "action": "add_elements",
                            "params": {
                                "type": "insert_before",
                                "target_element_id": timeline::LOADING_ELEMENT_ID,
                                "elements": [element]
                            }
                        }));
                        newly_added.push(seg_id.clone());
                        if should_collapse {
                            newly_collapsed_tools.push(seg_id.clone());
                        }
                        updated_tools.push((seg_id.clone(), steps.clone()));
                    } else {
                        let steps_changed = state.last_tool_steps.get(seg_id) != Some(steps);
                        let collapse_now =
                            should_collapse && !state.collapsed_tools.contains(seg_id);
                        if steps_changed || collapse_now {
                            let mut partial = json!({
                                "header": timeline::tools_header(steps, copy),
                                "elements": timeline::tool_step_elements(steps)
                            });
                            if collapse_now {
                                partial["expanded"] = json!(false);
                                newly_collapsed_tools.push(seg_id.clone());
                            }
                            actions.push(json!({
                                "action": "partial_update_element",
                                "params": {
                                    "element_id": seg_id,
                                    "partial_element": partial
                                }
                            }));
                            updated_tools.push((seg_id.clone(), steps.clone()));
                        }
                    }
                }
                StreamSegment::Markdown { id: seg_id, text } => {
                    if !state.added_segments.contains(seg_id) {
                        let element = timeline::segment_element(seg, copy, true, is_last);
                        actions.push(json!({
                            "action": "add_elements",
                            "params": {
                                "type": "insert_before",
                                "target_element_id": timeline::LOADING_ELEMENT_ID,
                                "elements": [element]
                            }
                        }));
                        newly_added.push(seg_id.clone());
                        let normalized = markdown::normalize_markdown(text);
                        if !normalized.is_empty() {
                            initial_streamed.push((seg_id.clone(), normalized));
                        }
                    }
                }
            }
        }

        if !actions.is_empty() {
            let seq = state.next_sequence();
            let batch_result = self
                .client
                .api(
                    Method::POST,
                    &format!("/open-apis/cardkit/v1/cards/{id}/batch_update"),
                    &json!({
                        "sequence": seq,
                        "uuid": next_uuid(seq),
                        "actions": serde_json::to_string(&actions).unwrap_or_else(|_| "[]".into())
                    }),
                )
                .await;

            match batch_result {
                Ok(_) => {
                    for seg_id in newly_added {
                        state.added_segments.insert(seg_id);
                    }
                    for seg_id in newly_collapsed {
                        state.collapsed_thinking.insert(seg_id);
                    }
                    for seg_id in newly_collapsed_tools {
                        state.collapsed_tools.insert(seg_id);
                    }
                    for (seg_id, steps) in updated_tools {
                        state.last_tool_steps.insert(seg_id, steps);
                    }
                    for (eid, content) in initial_streamed {
                        state.streamed_content.insert(eid, content);
                    }
                }
                Err(err) => {
                    tracing::warn!(error = %err, "Feishu batch_update failed; refreshing full streaming card");
                    let full = timeline::streaming_full_card(copy, &turn);
                    let seq = state.next_sequence();
                    self.client
                        .api(
                            Method::PUT,
                            &format!("/open-apis/cardkit/v1/cards/{id}"),
                            &json!({
                                "card": entity(&full),
                                "sequence": seq,
                                "uuid": next_uuid(seq)
                            }),
                        )
                        .await?;
                    state.record_full_snapshot(&turn);
                    return Ok(());
                }
            }
        }

        // Pass 2: stream text deltas with Feishu's native typewriter animation.
        for seg in &turn.segments {
            let (eid, raw_text) = match seg {
                StreamSegment::Thinking {
                    id: seg_id, text, ..
                } => (timeline::thinking_md_id(seg_id), text.as_str()),
                StreamSegment::Markdown { id: seg_id, text } => (seg_id.clone(), text.as_str()),
                StreamSegment::Tools { .. } => continue,
            };
            let normalized = markdown::normalize_markdown(raw_text);
            if normalized.is_empty() {
                continue;
            }
            if state.streamed_content.get(&eid).map(String::as_str) == Some(normalized.as_str()) {
                continue;
            }
            let seq = state.next_sequence();
            self.client
                .api(
                    Method::PUT,
                    &format!("/open-apis/cardkit/v1/cards/{id}/elements/{eid}/content"),
                    &json!({
                        "sequence": seq,
                        "uuid": next_uuid(seq),
                        "content": normalized
                    }),
                )
                .await?;
            state.streamed_content.insert(eid, normalized);
        }

        Ok(())
    }
}

#[async_trait]
impl StreamCardHandle for Stream {
    fn message_id(&self) -> &str {
        &self.0.message_id
    }

    async fn update(&self, turn: &StreamTurn) -> SpindleResult<()> {
        let inner = &self.0;
        let mut state = inner.state.lock().await;
        if state.phase != Phase::Streaming {
            return Ok(());
        }
        state.pending = Some(turn.clone());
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

    async fn finish(&self, _title: &str, turn: &StreamTurn, status_tag: &str) -> SpindleResult<()> {
        let inner = &self.0;
        let mut state = inner.state.lock().await;
        if state.phase == Phase::Finished {
            return Ok(());
        }
        state.pending = None;
        if state.phase == Phase::Streaming {
            state.phase = Phase::Finishing;
        }
        let final_card = timeline::final_card(inner.client.copy(), turn, status_tag);
        if let Some(id) = &inner.card_id {
            let path = format!("/open-apis/cardkit/v1/cards/{id}");
            if state.phase == Phase::Finishing {
                let seq = state.next_sequence();
                inner
                    .client
                    .api(
                        Method::PATCH,
                        &format!("{path}/settings"),
                        &json!({
                            "settings": json!({"streaming_mode": false}).to_string(),
                            "sequence": seq,
                            "uuid": next_uuid(seq)
                        }),
                    )
                    .await?;
                state.phase = Phase::SettingsClosed;
            }
            let seq = state.next_sequence();
            inner
                .client
                .api(
                    Method::PUT,
                    &path,
                    &json!({
                        "card": entity(&final_card),
                        "sequence": seq,
                        "uuid": next_uuid(seq)
                    }),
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
