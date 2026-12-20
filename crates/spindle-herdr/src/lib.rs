//! Herdr Core terminal sessions, driven by native status reports or screen changes.
mod cli;
mod copy;
mod hooks;

use async_trait::async_trait;
use cli::{Events, Status, Terminal, unavailable};
use copy::messages;
use hooks::HookDir;
use serde_json::{Value, json};
use spindle_core::{
    AgentEvent, AgentRuntime, AgentSessionHandle, ApprovalDecision, ApprovalId, RuntimeHookEvent,
    SpawnAgentSpec, SpindleError, SpindleResult,
    terminal::{
        default_terminal_approval_options, extract_screen_delta, strip_ansi, truncate_tail,
    },
    transcript::{discover_latest_transcript, read_latest_assistant_from_file},
};
use std::{
    path::PathBuf,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::{
    sync::{Mutex, mpsc, watch},
    task::JoinHandle,
    time::{Instant, sleep},
};

#[derive(Debug, Clone)]
pub struct HerdrRuntime {
    pub hc_bin: String,
    pub session: Option<String>,
}

impl Default for HerdrRuntime {
    fn default() -> Self {
        Self {
            hc_bin: "hc".into(),
            session: None,
        }
    }
}

impl HerdrRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_bin(mut self, bin: impl Into<String>) -> Self {
        self.hc_bin = bin.into();
        self
    }

    pub fn with_session(mut self, session: impl Into<String>) -> Self {
        self.session = Some(session.into());
        self
    }
}

#[async_trait]
impl AgentRuntime for HerdrRuntime {
    fn kind(&self) -> &'static str {
        "herdr"
    }

    async fn spawn(
        &self,
        mut spec: SpawnAgentSpec,
        event_tx: mpsc::UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>> {
        let started_at = SystemTime::now();
        let attached = spec.attach_ref.is_some();
        if !attached && spec.command.trim().is_empty() {
            return Err(SpindleError::InvalidInput(messages().no_command.into()));
        }
        let hooks = HookDir::prepare(&mut spec)?;
        let address = if let Some(reference) = &spec.attach_ref {
            if reference.trim().is_empty() {
                return Err(SpindleError::InvalidInput(messages().invalid_ref.into()));
            }
            let terminal = self.get(reference).await?;
            if terminal.state != "live" {
                return Err(SpindleError::NotFound(messages().closed.into()));
            }
            terminal.address
        } else {
            self.run(&spec).await?
        };
        let (events, mut snapshot) = match self.subscribe(&address).await {
            Ok(subscription) => subscription,
            Err(err) => {
                if !attached {
                    self.remove_owned(&address).await?;
                }
                return Err(err);
            }
        };
        if attached && snapshot.state != "live" {
            return Err(SpindleError::NotFound(messages().closed.into()));
        }
        let (watch_turn, rx) = watch::channel(None);
        let session = Arc::new(Session {
            cli: self.clone(),
            command: spec.command,
            cwd: spec.cwd,
            started_at,
            address,
            name: snapshot.name.take(),
            attached,
            preserve_on_close: spec.preserve_on_close,
            hooks_active: hooks.is_some(),
            state: Mutex::new(State::default()),
            event_tx,
            watch_turn,
        });
        session.snapshot(snapshot).await;
        let listener = tokio::spawn(Arc::clone(&session).listen(events, rx));
        Ok(Box::new(HerdrSessionHandle {
            session,
            resources: Mutex::new(Resources {
                listener: Some(listener),
                hooks,
                removed: false,
            }),
        }))
    }
}

pub struct HerdrSessionHandle {
    session: Arc<Session>,
    resources: Mutex<Resources>,
}

struct Resources {
    listener: Option<JoinHandle<()>>,
    hooks: Option<HookDir>,
    removed: bool,
}

impl Drop for Resources {
    fn drop(&mut self) {
        if let Some(listener) = &self.listener {
            listener.abort();
        }
    }
}

struct Session {
    cli: HerdrRuntime,
    command: String,
    cwd: String,
    started_at: SystemTime,
    address: String,
    name: Option<String>,
    attached: bool,
    preserve_on_close: bool,
    hooks_active: bool,
    state: Mutex<State>,
    event_tx: mpsc::UnboundedSender<AgentEvent>,
    // Some(seq) arms screen sampling for that turn. None cancels even a pending read.
    watch_turn: watch::Sender<Option<u64>>,
}

#[derive(Default)]
struct State {
    stopped: bool,
    turn_active: bool,
    saw_osc_status: bool,
    saw_working: bool,
    turn_seq: u64,
    baseline_screen: String,
    pending_approval: Option<ApprovalId>,
    approval_yes_no: bool,
    transcript_path: Option<PathBuf>,
    turn_started_at: Option<SystemTime>,
    previous: TranscriptBaseline,
    hook_assistant_text: Option<String>,
}

#[derive(Default)]
struct TranscriptBaseline {
    path: Option<PathBuf>,
    assistant: Option<String>,
}

impl State {
    fn ensure_live(&self) -> SpindleResult<()> {
        if self.stopped {
            Err(SpindleError::Conflict(messages().closed.into()))
        } else {
            Ok(())
        }
    }

    fn begin(
        &mut self,
        baseline: String,
        previous: TranscriptBaseline,
        started_at: SystemTime,
        saw_working: bool,
    ) {
        self.previous = previous;
        self.turn_started_at = Some(started_at);
        self.baseline_screen = baseline;
        self.hook_assistant_text = None;
        self.saw_working = saw_working;
        self.turn_active = true;
        self.turn_seq += 1;
    }
}

impl Session {
    async fn discover_transcript(&self, since: SystemTime) -> Option<PathBuf> {
        if self.command.is_empty() {
            return None;
        }
        let command = self.command.clone();
        let cwd = self.cwd.clone();
        tokio::task::spawn_blocking(move || discover_latest_transcript(&command, &cwd, since))
            .await
            .ok()
            .flatten()
    }

    async fn transcript_baseline(&self, state: &State) -> TranscriptBaseline {
        let path = match &state.transcript_path {
            Some(path) => Some(path.clone()),
            None => self.discover_transcript(SystemTime::UNIX_EPOCH).await,
        };
        let assistant = match &path {
            Some(path) => read_latest_assistant_from_file(path).await,
            None => None,
        };
        TranscriptBaseline { path, assistant }
    }

    async fn transcript_reply(&self, state: &mut State) -> Option<String> {
        let path = match &state.transcript_path {
            Some(path) => path.clone(),
            None => {
                self.discover_transcript(state.turn_started_at.unwrap_or(self.started_at))
                    .await?
            }
        };
        let text = read_latest_assistant_from_file(&path).await?;
        if state.previous.assistant.as_ref() == Some(&text) {
            return None;
        }
        state.transcript_path = Some(path);
        Some(text)
    }

    fn emit(&self, event: AgentEvent) {
        let _ = self.event_tx.send(event);
    }

    fn end(&self, state: &mut State) {
        state.turn_active = false;
        state.turn_started_at = None;
        state.pending_approval = None;
        state.saw_working = false;
        self.watch_turn.send_replace(None);
    }

    fn arm_watcher(&self, state: &State) {
        if state.turn_active && !state.saw_osc_status && state.pending_approval.is_none() {
            self.watch_turn.send_replace(Some(state.turn_seq));
        }
    }

    async fn finish(&self, state: &mut State, screen: Option<String>) {
        let final_text = if let Some(text) = state.hook_assistant_text.take() {
            Ok(text)
        } else if let Some(text) = self.transcript_reply(state).await {
            Ok(text)
        } else {
            let current = match screen {
                Some(screen) => Ok(screen),
                None => self.cli.read(&self.address, 120).await,
            };
            current.map(|current| screen_delta(&state.baseline_screen, &current))
        };
        self.end(state);
        match final_text {
            Ok(final_text) => self.emit(AgentEvent::TurnCompleted {
                stop_reason: "end_turn".into(),
                final_text,
            }),
            Err(_) => self.emit(AgentEvent::Error {
                message: messages().unavailable.into(),
            }),
        }
    }

    fn approval(&self, state: &mut State, title: String, summary: String) {
        if state.pending_approval.is_some() {
            return;
        }
        self.watch_turn.send_replace(None);
        let approval_id = ApprovalId::new();
        state.pending_approval = Some(approval_id.clone());
        state.approval_yes_no = yes_no_prompt(&summary) || yes_no_prompt(&title);
        let mut options = default_terminal_approval_options();
        for (option, label) in options.iter_mut().zip(messages().approval_labels) {
            option.label = label.into();
        }
        let title = if title.trim().is_empty() {
            messages().approval.into()
        } else {
            title
        };
        self.emit(AgentEvent::ApprovalRequested {
            approval_id,
            title,
            summary,
            options,
        });
    }

    async fn status(&self, state: &mut State, status: Status) {
        state.saw_osc_status = true;
        self.watch_turn.send_replace(None);
        match status.state.as_str() {
            "working" => {
                if !state.turn_active {
                    let screen = self.cli.read(&self.address, 120).await.unwrap_or_default();
                    let started_at = SystemTime::now();
                    let previous = self.transcript_baseline(state).await;
                    state.begin(screen, previous, started_at, true);
                }
                state.saw_working = true;
                state.pending_approval = None;
            }
            "blocked" => {
                if !state.turn_active {
                    let started_at = SystemTime::now();
                    let screen = self.cli.read(&self.address, 120).await.unwrap_or_default();
                    let previous = self.transcript_baseline(state).await;
                    state.begin(screen, previous, started_at, false);
                }
                let summary = match status.msg.filter(|msg| !msg.trim().is_empty()) {
                    Some(msg) => truncate_tail(msg.trim(), 800),
                    None => {
                        let screen = self.cli.read(&self.address, 40).await.unwrap_or_default();
                        truncate_tail(strip_ansi(&screen).trim(), 800)
                    }
                };
                self.approval(state, status.title.unwrap_or_default(), summary);
            }
            "done" | "idle"
                if state.turn_active && (status.state == "done" || state.saw_working) =>
            {
                self.finish(state, None).await;
            }
            "error" => {
                let message = match status.msg.filter(|s| !s.trim().is_empty()) {
                    Some(message) => message,
                    None => {
                        let screen = self.cli.read(&self.address, 40).await.unwrap_or_default();
                        let screen = strip_ansi(&screen);
                        if screen.trim().is_empty() {
                            messages().failed.into()
                        } else {
                            truncate_tail(screen.trim(), 1600)
                        }
                    }
                };
                self.end(state);
                self.emit(AgentEvent::Error { message });
            }
            _ => {}
        }
    }

    async fn exited(&self, state: &mut State, code: Option<i32>) {
        if state.turn_active && code == Some(0) {
            self.finish(state, None).await;
        }
        self.end(state);
        state.stopped = true;
        self.emit(AgentEvent::Exited { code });
    }

    async fn snapshot(&self, terminal: Terminal) {
        let mut state = self.state.lock().await;
        if terminal.state == "finished" {
            self.exited(&mut state, terminal.exit_code).await;
        } else if let Some(status) = terminal.status {
            self.status(&mut state, status).await;
        }
    }

    async fn listen(self: Arc<Self>, events: Events, rx: watch::Receiver<Option<u64>>) {
        if self.state.lock().await.stopped {
            return;
        }
        tokio::select! {
            biased;
            result = self.read_events(events) => {
                if result.is_err() {
                    let mut state = self.state.lock().await;
                    if !state.stopped {
                        tracing::warn!("Lost contact with the terminal event stream");
                        state.stopped = true;
                        self.end(&mut state);
                        self.emit(AgentEvent::Error { message: messages().unavailable.into() });
                    }
                }
            }
            () = self.watch_screen(rx) => {}
        }
    }

    async fn read_events(&self, mut events: Events) -> SpindleResult<()> {
        loop {
            let notification: Value = events.next().await?;
            let params = &notification["params"];
            if notification["method"] != "event" || params["terminal"] != self.address {
                continue;
            }
            let data = &params["data"];
            let mut state = self.state.lock().await;
            if state.stopped {
                return Ok(());
            }
            match params["type"].as_str() {
                Some("status") if !data["status"].is_null() && data["reported"] != false => {
                    let status = serde_json::from_value(data["status"].clone())
                        .map_err(|_| unavailable())?;
                    self.status(&mut state, status).await;
                }
                Some("finished") => {
                    self.exited(
                        &mut state,
                        data["exit_code"].as_i64().and_then(|n| n.try_into().ok()),
                    )
                    .await;
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    async fn watch_screen(&self, mut rx: watch::Receiver<Option<u64>>) {
        loop {
            let Ok(turn) = rx.wait_for(Option::is_some).await.map(|v| *v) else {
                return;
            };
            let Some(seq) = turn else { continue };
            tokio::select! {
                biased;
                _ = rx.changed() => {}
                () = self.sample_until_stable(seq) => {}
            }
        }
    }

    async fn sample_until_stable(&self, seq: u64) {
        sleep(Duration::from_secs(2)).await;
        let mut last = None;
        let mut since = Instant::now();
        loop {
            let screen = self.cli.read(&self.address, 120).await;
            {
                let mut state = self.state.lock().await;
                if !state.turn_active
                    || state.turn_seq != seq
                    || state.saw_osc_status
                    || state.pending_approval.is_some()
                {
                    return;
                }
                let Ok(screen) = screen else {
                    self.end(&mut state);
                    self.emit(AgentEvent::Error {
                        message: messages().unavailable.into(),
                    });
                    return;
                };
                if last.as_ref() != Some(&screen) {
                    since = Instant::now();
                    last = Some(screen);
                } else if screen != state.baseline_screen
                    && since.elapsed() >= Duration::from_millis(1500)
                {
                    self.finish(&mut state, Some(screen)).await;
                    return;
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    }
}

// A full-screen redraw may leave fewer lines than the shared helper's baseline anchor.
fn screen_delta(baseline: &str, current: &str) -> String {
    let baseline = strip_ansi(baseline);
    let current = strip_ansi(current);
    let count = current.trim_end().lines().count();
    if count < baseline.trim_end().lines().count().min(6) {
        let prefix: Vec<_> = baseline.lines().take(count).collect();
        return extract_screen_delta(&prefix.join("\n"), &current, 6000);
    }
    extract_screen_delta(&baseline, &current, 6000)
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
impl AgentSessionHandle for HerdrSessionHandle {
    async fn prompt(&self, text: &str) -> SpindleResult<()> {
        let session = &self.session;
        let mut state = session.state.lock().await;
        state.ensure_live()?;
        let screen = session.cli.read(&session.address, 120).await?;
        let started_at = SystemTime::now();
        let previous = session.transcript_baseline(&state).await;
        let force = state.pending_approval.is_some();
        // Hold the lock through delivery so an immediate status cannot overtake the baseline.
        session.cli.send(&session.address, text, force).await?;
        let saw_working = force && state.saw_working;
        state.begin(screen, previous, started_at, saw_working);
        state.pending_approval = None;
        session.arm_watcher(&state);
        Ok(())
    }

    async fn resolve_approval(
        &self,
        id: &ApprovalId,
        decision: ApprovalDecision,
    ) -> SpindleResult<()> {
        let session = &self.session;
        let mut state = session.state.lock().await;
        if state.pending_approval.as_ref() != Some(id) {
            return Err(SpindleError::NotFound(messages().missing_approval.into()));
        }
        let action = if decision.cancelled {
            "reject_esc"
        } else {
            &decision.option_id
        };
        let yes_no = matches!(action, "allow" | "reject")
            && (state.approval_yes_no
                || yes_no_prompt(
                    &session
                        .cli
                        .read(&session.address, 40)
                        .await
                        .unwrap_or_default(),
                ));
        let keys: Option<&[&str]> = match action {
            "reject" if yes_no => Some(&["n", "enter"]),
            "allow" if yes_no => Some(&["y", "enter"]),
            "reject_esc" | "reject" => Some(&["esc"]),
            "reject_no" => Some(&["n", "enter"]),
            "allow_yes" => Some(&["y", "enter"]),
            "allow_enter" | "allow" => Some(&["enter"]),
            _ => None,
        };
        match keys {
            Some(keys) => session.cli.keys(&session.address, keys).await?,
            None => session.cli.send(&session.address, action, true).await?,
        }
        state.pending_approval = None;
        session.arm_watcher(&state);
        Ok(())
    }

    async fn cancel_turn(&self) -> SpindleResult<()> {
        let state = self.session.state.lock().await;
        state.ensure_live()?;
        self.session.cli.interrupt(&self.session.address).await
    }

    async fn close(&self) -> SpindleResult<()> {
        let session = &self.session;
        let mut resources = self.resources.lock().await;
        if resources.removed {
            return Ok(());
        }
        {
            let mut state = session.state.lock().await;
            state.stopped = true;
            session.end(&mut state);
        }
        if let Some(listener) = resources.listener.take() {
            listener.abort();
            let _ = listener.await;
        }
        if !session.preserve_on_close {
            session.cli.remove_owned(&session.address).await?;
        }
        resources.hooks.take();
        resources.removed = true;
        Ok(())
    }

    async fn ingest_hook_event(&self, event: RuntimeHookEvent) -> SpindleResult<()> {
        let session = &self.session;
        if !session.hooks_active {
            return Ok(());
        }
        let mut state = session.state.lock().await;
        state.ensure_live()?;
        match event {
            RuntimeHookEvent::SessionBound {
                transcript_path: Some(path),
                ..
            } => {
                let path = PathBuf::from(path);
                if state.turn_active
                    && state.previous.path.as_ref() != Some(&path)
                    && state.transcript_path.as_ref() != Some(&path)
                {
                    let created = tokio::fs::metadata(&path)
                        .await
                        .ok()
                        .and_then(|m| m.created().ok());
                    state.previous.assistant = if created
                        .zip(state.turn_started_at)
                        .is_some_and(|(created, start)| created >= start)
                    {
                        None
                    } else {
                        read_latest_assistant_from_file(&path).await
                    };
                    state.previous.path = Some(path.clone());
                }
                state.transcript_path = Some(path);
            }
            RuntimeHookEvent::ToolCall {
                tool_call_id,
                title,
                status,
                summary,
            } => {
                session.emit(AgentEvent::ToolCall {
                    tool_call_id,
                    title,
                    kind: None,
                    status,
                    detail: None,
                    summary,
                });
            }
            RuntimeHookEvent::AssistantMessage { text } if !text.trim().is_empty() => {
                state.hook_assistant_text = Some(text.clone());
                session.emit(AgentEvent::TextDelta { text });
            }
            RuntimeHookEvent::ApprovalNeeded { title, summary } => {
                session.approval(&mut state, title, summary)
            }
            RuntimeHookEvent::TurnCompleted {
                summary: Some(text),
            } if !text.trim().is_empty() => {
                state.hook_assistant_text = Some(text);
            }
            _ => {}
        }
        Ok(())
    }

    fn runtime_ref(&self) -> Option<String> {
        Some(self.session.address.clone())
    }

    fn metadata(&self) -> Value {
        let s = &self.session;
        json!({"runtime": "herdr", "address": s.address, "name": s.name, "attached": s.attached, "hooks_enabled": s.hooks_active})
    }
}
