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
        default_terminal_approval_options, extract_latest_assistant_from_jsonl,
        extract_screen_delta, strip_ansi, truncate_tail,
    },
};
use std::{path::PathBuf, sync::Arc, time::Duration};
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
        let owned = spec.attach_ref.is_none();
        if owned && spec.command.trim().is_empty() {
            return Err(SpindleError::InvalidInput(messages().no_command.into()));
        }
        let hooks = HookDir::prepare(&mut spec)?;
        let address = if let Some(reference) = &spec.attach_ref {
            if reference.trim().is_empty() {
                return Err(SpindleError::InvalidInput(messages().invalid_ref.into()));
            }
            let terminal = self.get(reference).await?;
            if terminal.state != "live" {
                return Err(SpindleError::Conflict(messages().closed.into()));
            }
            terminal.address
        } else {
            self.run(&spec).await?
        };
        let (events, mut snapshot) = match self.subscribe(&address).await {
            Ok(subscription) => subscription,
            Err(err) => {
                if owned {
                    self.remove_owned(&address).await?;
                }
                return Err(err);
            }
        };
        if !owned && snapshot.state != "live" {
            return Err(SpindleError::Conflict(messages().closed.into()));
        }
        let (watch_turn, rx) = watch::channel(None);
        let session = Arc::new(Session {
            cli: self.clone(),
            address,
            name: snapshot.name.take(),
            owned,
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
    address: String,
    name: Option<String>,
    owned: bool,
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
    transcript_path: Option<PathBuf>,
    previous_assistant: Option<String>,
    hook_assistant_text: Option<String>,
}

impl State {
    fn ensure_live(&self) -> SpindleResult<()> {
        if self.stopped {
            Err(SpindleError::Conflict(messages().closed.into()))
        } else {
            Ok(())
        }
    }

    async fn latest_assistant(&self) -> Option<String> {
        let path = self.transcript_path.as_ref()?;
        extract_latest_assistant_from_jsonl(&tokio::fs::read_to_string(path).await.ok()?)
    }

    fn begin(&mut self, baseline: String, previous: Option<String>, saw_working: bool) {
        self.previous_assistant = previous;
        self.baseline_screen = baseline;
        self.hook_assistant_text = None;
        self.saw_working = saw_working;
        self.turn_active = true;
        self.turn_seq += 1;
    }
}

impl Session {
    fn emit(&self, event: AgentEvent) {
        let _ = self.event_tx.send(event);
    }

    fn end(&self, state: &mut State) {
        state.turn_active = false;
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
        } else if let Some(text) = state
            .latest_assistant()
            .await
            .filter(|t| Some(t) != state.previous_assistant.as_ref())
        {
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
                    let previous = state.latest_assistant().await;
                    state.begin(screen, previous, true);
                }
                state.saw_working = true;
                state.pending_approval = None;
            }
            "blocked" => {
                state.turn_active = true;
                let screen = self.cli.read(&self.address, 40).await.unwrap_or_default();
                let tail = truncate_tail(strip_ansi(&screen).trim(), 1600);
                let msg = status.msg.unwrap_or_default();
                let summary = if msg.trim().is_empty() || tail.contains(msg.trim()) {
                    tail
                } else if tail.is_empty() {
                    msg
                } else {
                    format!("{msg}\n{tail}")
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

#[async_trait]
impl AgentSessionHandle for HerdrSessionHandle {
    async fn prompt(&self, text: &str) -> SpindleResult<()> {
        let session = &self.session;
        let mut state = session.state.lock().await;
        state.ensure_live()?;
        let screen = session.cli.read(&session.address, 120).await?;
        let previous = state.latest_assistant().await;
        let force = state.pending_approval.is_some();
        // Hold the lock through delivery so an immediate status cannot overtake the baseline.
        session.cli.send(&session.address, text, force).await?;
        let saw_working = force && state.saw_working;
        state.begin(screen, previous, saw_working);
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
        let keys: Option<&[&str]> = match action {
            "reject_esc" => Some(&["esc"]),
            "reject_no" => Some(&["n", "enter"]),
            "allow_yes" => Some(&["y", "enter"]),
            "allow_enter" => Some(&["enter"]),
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
        if session.owned {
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
                transcript_path, ..
            } => {
                let path = transcript_path.map(PathBuf::from);
                if path != state.transcript_path {
                    state.transcript_path = path;
                    state.previous_assistant = state.latest_assistant().await;
                }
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
                    status,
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

    fn metadata(&self) -> Value {
        let s = &self.session;
        json!({"runtime": "herdr", "address": s.address, "name": s.name, "attached": !s.owned, "hooks_enabled": s.hooks_active})
    }
}
