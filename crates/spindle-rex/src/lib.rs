//! Rex-backed agent sessions. Native status reports take precedence over screen sampling.
mod cli;
mod copy;
mod hooks;
mod turn;

use crate::copy::copy;
use async_trait::async_trait;
use cli::Block;
use hooks::HookDir;
use serde_json::{Value, json};
use spindle_core::{
    AgentEvent, AgentRuntime, AgentSessionHandle, ApprovalDecision, ApprovalId, RuntimeHookEvent,
    SpawnAgentSpec, SpindleError, SpindleResult,
    terminal::{strip_ansi, truncate_tail},
};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader, Lines},
    process::{Child, ChildStdout},
    sync::{Mutex, mpsc::UnboundedSender},
    task::JoinHandle,
    time::{Instant, sleep},
};
use turn::Turn;

#[derive(Debug, Clone)]
pub struct RexRuntime {
    pub rex_bin: String,
    pub default_session: String,
}

impl Default for RexRuntime {
    fn default() -> Self {
        Self {
            rex_bin: "rex".into(),
            default_session: std::env::var("REX_SESSION")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "spindle".into()),
        }
    }
}

impl RexRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_bin(mut self, bin: impl Into<String>) -> Self {
        self.rex_bin = bin.into();
        self
    }

    pub fn with_default_session(mut self, session: impl Into<String>) -> Self {
        self.default_session = session.into();
        self
    }

    fn attach_target(&self, reference: &str) -> SpindleResult<(String, String)> {
        let invalid = || SpindleError::InvalidInput(copy().invalid_reference.into());
        let (prefix, id) = reference.rsplit_once("block:").ok_or_else(invalid)?;
        if id.is_empty() || id.contains(['|', '/', ':']) {
            return Err(invalid());
        }
        let session = if prefix.is_empty() {
            &self.default_session
        } else {
            prefix
                .strip_suffix(['|', '/', ':'])
                .filter(|s| !s.is_empty())
                .ok_or_else(invalid)?
        };
        Ok((session.into(), format!("block:{id}")))
    }
}

#[async_trait]
impl AgentRuntime for RexRuntime {
    fn kind(&self) -> &'static str {
        "rex"
    }

    async fn spawn(
        &self,
        mut spec: SpawnAgentSpec,
        tx: UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>> {
        let started_at = SystemTime::now();
        if spec.attach_ref.is_none()
            && spec
                .env
                .keys()
                .any(|k| k.is_empty() || k.starts_with('-') || k.contains(['=', '\0']))
        {
            return Err(SpindleError::InvalidInput(copy().invalid_env.into()));
        }
        let hooks = HookDir::prepare(&mut spec)?;
        let attached = spec.attach_ref.is_some();
        let (block, events) = if let Some(reference) = &spec.attach_ref {
            let (session, id) = self.attach_target(reference)?;
            let events = self.events(&session)?;
            (self.inspect(&session, &id).await?, events)
        } else {
            if spec.command.trim().is_empty() {
                return Err(SpindleError::InvalidInput(copy().no_command.into()));
            }
            let session = spec
                .env
                .get("SPINDLE_REX_SESSION")
                .unwrap_or(&self.default_session);
            let session = self.ensure_session(session, &spec.cwd).await?;
            let events = self.events(&session)?;
            (self.window_new(&session, &spec).await?, events)
        };
        let session = Arc::new(Session {
            block,
            command: spec.command,
            cwd: spec.cwd,
            started_at,
            state: Mutex::new(Turn::default()),
            tx,
        });
        let listener = tokio::spawn(session.clone().listen(events));
        Ok(Box::new(RexSessionHandle {
            session,
            attached,
            preserve_on_close: spec.preserve_on_close,
            hooks_enabled: hooks.is_some(),
            resources: Mutex::new(Resources {
                listener,
                watcher: None,
                hooks,
                closed: false,
            }),
        }))
    }
}

struct Session {
    block: Block,
    command: String,
    cwd: String,
    started_at: SystemTime,
    state: Mutex<Turn>,
    tx: UnboundedSender<AgentEvent>,
}

struct Resources {
    listener: JoinHandle<()>,
    watcher: Option<JoinHandle<()>>,
    hooks: Option<HookDir>,
    closed: bool,
}

impl Resources {
    fn stop_watcher(&mut self) {
        if let Some(task) = self.watcher.take() {
            task.abort();
        }
    }
}

impl Drop for Resources {
    fn drop(&mut self) {
        self.listener.abort();
        self.stop_watcher();
    }
}

pub struct RexSessionHandle {
    session: Arc<Session>,
    attached: bool,
    preserve_on_close: bool,
    hooks_enabled: bool,
    resources: Mutex<Resources>,
}

enum RexEvent {
    Closed,
    Status(Value),
}

impl Session {
    async fn discover_transcript(&self, since: SystemTime) -> Option<PathBuf> {
        if self.command.is_empty() {
            return None;
        }
        let command = self.command.clone();
        let cwd = self.cwd.clone();
        tokio::task::spawn_blocking(move || {
            spindle_core::transcript::discover_latest_transcript(&command, &cwd, since)
        })
        .await
        .ok()
        .flatten()
    }

    async fn next_event(&self, lines: &mut Lines<BufReader<ChildStdout>>) -> Option<RexEvent> {
        while let Ok(Some(line)) = lines.next_line().await {
            let Ok(envelope) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            let event = &envelope["payload"]["event"];
            let payload = &event["payload"];
            if payload["block_id"].as_str() != Some(&self.block.id) {
                continue;
            }
            let name = if event["type"] == "block_event" {
                &payload["name"]
            } else {
                &event["type"]
            };
            match name.as_str() {
                Some("block_closed" | "block_removed") => return Some(RexEvent::Closed),
                Some("program_status_changed") => {
                    let record = &payload["payload"]["record"];
                    if record["state"].is_string() {
                        return Some(RexEvent::Status(record.clone()));
                    }
                }
                _ => {}
            }
        }
        None
    }

    async fn listen(self: Arc<Self>, mut child: Child) {
        let mut lines =
            BufReader::new(child.stdout.take().expect("events stdout is piped")).lines();
        // A live status already queued on the pipe wins over the startup snapshot.
        let mut next = tokio::select! {
            biased;
            event = self.next_event(&mut lines) => event,
            snapshot = self.block.program_status() => {
                match snapshot {
                    // A short-lived command can finish before the subscription opens.
                    Err(_) if matches!(self.block.exists().await, Ok(false)) => Some(RexEvent::Closed),
                    result => {
                        for record in result.unwrap_or_default() { self.status(&record, true).await; }
                        self.next_event(&mut lines).await
                    }
                }
            }
        };
        while let Some(event) = next {
            match event {
                RexEvent::Closed => {
                    let mut state = self.state.lock().await;
                    state.exited = true;
                    state.reset();
                    let _ = self.tx.send(AgentEvent::Exited { code: None });
                    return;
                }
                RexEvent::Status(record) => self.status(&record, false).await,
            }
            next = self.next_event(&mut lines).await;
        }
        let mut state = self.state.lock().await;
        state.closed = true;
        state.reset();
        let _ = self.tx.send(AgentEvent::Error {
            message: copy().disconnected.into(),
        });
    }

    async fn status(&self, record: &Value, snapshot: bool) {
        let mut state = self.state.lock().await;
        if state.check_open().is_err() {
            return;
        }
        state.saw_osc = true;
        match record["state"].as_str() {
            Some("working") => {
                if !state.active {
                    state
                        .begin(self, self.block.capture().await.unwrap_or_default())
                        .await;
                } else if state.baseline.is_empty() {
                    state.baseline = self.block.capture().await.unwrap_or_default();
                }
                state.working = true;
            }
            Some("blocked") => {
                if !state.active {
                    // A hook can announce the same approval before the OSC report.
                    let pending = state.approval.take();
                    state
                        .begin(self, self.block.capture().await.unwrap_or_default())
                        .await;
                    state.approval = pending;
                }
                if state.approval.is_none() {
                    let summary = self.status_detail(record).await;
                    state.request_approval(&self.tx, copy().approval.into(), summary);
                }
            }
            Some("done" | "idle")
                if !snapshot && state.active && (record["state"] == "done" || state.working) =>
            {
                state.complete(self, None).await;
            }
            Some("error") if !snapshot || state.active => {
                let detail = self.status_detail(record).await;
                state.reset();
                let _ = self.tx.send(AgentEvent::Error {
                    message: if detail.is_empty() {
                        copy().failed.into()
                    } else {
                        detail
                    },
                });
            }
            _ => {}
        }
    }

    async fn status_detail(&self, record: &Value) -> String {
        if let Some(msg) = record["msg"]
            .as_str()
            .map(str::trim)
            .filter(|msg| !msg.is_empty())
        {
            return truncate_tail(msg, 800);
        }
        let screen = self.block.capture().await.unwrap_or_default();
        truncate_tail(screen.trim(), 800)
    }

    async fn watch_screen(self: Arc<Self>, seq: u64) {
        sleep(Duration::from_secs(2)).await;
        let mut last = String::new();
        let mut since = Instant::now();
        loop {
            let state = self.state.lock().await;
            if !state.watch_screen(seq) {
                return;
            }
            let pending = state.approval.is_some();
            drop(state);

            // Allow an incoming OSC report to claim the turn during a slow capture.
            let screen = if pending {
                None
            } else {
                self.block.capture().await.ok()
            };
            let mut state = self.state.lock().await;
            if !state.watch_screen(seq) {
                return;
            }
            match screen {
                Some(screen) if state.approval.is_none() && screen != state.baseline => {
                    if screen != last {
                        last = screen;
                        since = Instant::now();
                    } else if since.elapsed() >= Duration::from_millis(1500) {
                        state.complete(&self, Some(screen)).await;
                        return;
                    }
                }
                _ => {
                    last.clear();
                    since = Instant::now();
                }
            }
            drop(state);
            sleep(Duration::from_millis(500)).await;
        }
    }
}

fn yes_no_prompt(screen: &str) -> bool {
    let screen = strip_ansi(screen);
    let Some(line) = screen.lines().rev().find(|line| !line.trim().is_empty()) else {
        return false;
    };
    let prompt = line.to_ascii_lowercase().replace([' ', '\t'], "");
    prompt.contains("(y/n)") || prompt.contains("[y/n]")
}

#[async_trait]
impl AgentSessionHandle for RexSessionHandle {
    async fn prompt(&self, text: &str) -> SpindleResult<()> {
        let mut resources = self.resources.lock().await;
        let mut state = self.session.state.lock().await;
        state.check_open()?;
        let block = &self.session.block;
        let baseline = block.capture().await?;
        resources.stop_watcher();
        state.begin(&self.session, baseline).await;
        let result = async {
            block.send(text).await?;
            sleep(Duration::from_millis(150)).await;
            block.key("enter").await
        }
        .await;
        if result.is_err() {
            state.reset();
        } else if !state.saw_osc {
            resources.watcher = Some(tokio::spawn(self.session.clone().watch_screen(state.seq)));
        }
        result
    }

    async fn resolve_approval(
        &self,
        approval_id: &ApprovalId,
        decision: ApprovalDecision,
    ) -> SpindleResult<()> {
        let mut state = self.session.state.lock().await;
        state.check_open()?;
        if state.approval.as_ref() != Some(approval_id) {
            return Err(SpindleError::NotFound(copy().missing_approval.into()));
        }
        let block = &self.session.block;
        let action = if decision.cancelled {
            "reject_esc"
        } else {
            &decision.option_id
        };
        let yes_no = matches!(action, "allow" | "reject")
            && (state.approval_yes_no || yes_no_prompt(&block.capture().await.unwrap_or_default()));
        if action == "reject_esc" || (action == "reject" && !yes_no) {
            block.key("esc").await?;
        } else {
            let text = match action {
                "reject_no" | "reject" => Some("n"),
                "allow" if yes_no => Some("y"),
                "allow_yes" => Some("y"),
                "allow_enter" | "allow" => None,
                other => Some(other),
            };
            if let Some(text) = text {
                block.send(text).await?;
            }
            block.key("enter").await?;
        }
        state.approval = None;
        Ok(())
    }

    async fn cancel_turn(&self) -> SpindleResult<()> {
        let state = self.session.state.lock().await;
        state.check_open()?;
        self.session.block.key("ctrl+c").await
    }

    async fn close(&self) -> SpindleResult<()> {
        let mut resources = self.resources.lock().await;
        if resources.closed {
            return Ok(());
        }
        let mut state = self.session.state.lock().await;
        state.closed = true;
        state.reset();
        resources.listener.abort();
        resources.stop_watcher();
        if !self.preserve_on_close && !state.exited {
            self.session.block.close().await?;
        }
        resources.hooks.take();
        resources.closed = true;
        Ok(())
    }

    async fn ingest_hook_event(&self, event: RuntimeHookEvent) -> SpindleResult<()> {
        if !self.hooks_enabled {
            return Ok(());
        }
        let mut state = self.session.state.lock().await;
        state.check_open()?;
        match event {
            RuntimeHookEvent::SessionBound {
                transcript_path: Some(path),
                ..
            } => state.bind(path.into()).await,
            RuntimeHookEvent::ToolCall {
                tool_call_id,
                title,
                status,
                summary,
            } => {
                let _ = self.session.tx.send(AgentEvent::ToolCall {
                    tool_call_id,
                    title,
                    kind: None,
                    status,
                    detail: None,
                    summary,
                });
            }
            RuntimeHookEvent::AssistantMessage { text } => {
                state.assistant = Some(text.clone());
                let _ = self.session.tx.send(AgentEvent::TextDelta { text });
            }
            RuntimeHookEvent::ApprovalNeeded { title, summary } => {
                state.request_approval(&self.session.tx, title, summary)
            }
            RuntimeHookEvent::TurnCompleted {
                summary: Some(text),
            } if !text.trim().is_empty() => state.assistant = Some(text),
            _ => {}
        }
        Ok(())
    }

    fn runtime_ref(&self) -> Option<String> {
        let block = &self.session.block;
        Some(format!("{}:{}", block.session, block.id))
    }

    fn metadata(&self) -> Value {
        json!({"runtime":"rex","session":self.session.block.session,"block_id":self.session.block.id,
               "attached":self.attached,"hooks_enabled":self.hooks_enabled})
    }
}
