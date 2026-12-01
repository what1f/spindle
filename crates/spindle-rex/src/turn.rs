use crate::copy::copy;
use crate::{Session, yes_no_prompt};
use spindle_core::{
    AgentEvent, ApprovalId, SpindleError, SpindleResult,
    terminal::{
        default_terminal_approval_options, extract_latest_assistant_from_jsonl,
        extract_screen_delta,
    },
    transcript::read_latest_assistant_from_file,
};
use std::{io::SeekFrom, path::PathBuf, time::SystemTime};
use tokio::{
    fs,
    io::{AsyncReadExt, AsyncSeekExt},
    sync::mpsc::UnboundedSender,
};

#[derive(Default)]
pub(crate) struct Turn {
    pub active: bool,
    pub seq: u64,
    pub baseline: String,
    pub saw_osc: bool,
    pub working: bool,
    pub approval: Option<ApprovalId>,
    pub approval_yes_no: bool,
    pub assistant: Option<String>,
    transcript: Option<PathBuf>,
    baseline_path: Option<PathBuf>,
    previous_assistant: Option<String>,
    transcript_offset: u64,
    started: Option<SystemTime>,
    pub exited: bool,
    pub closed: bool,
}

impl Turn {
    pub fn check_open(&self) -> SpindleResult<()> {
        if self.closed || self.exited {
            Err(SpindleError::Conflict(copy().ended.into()))
        } else {
            Ok(())
        }
    }

    pub fn watch_screen(&self, seq: u64) -> bool {
        self.active && !self.saw_osc && self.seq == seq
    }

    pub async fn begin(&mut self, session: &Session, baseline: String) {
        self.reset();
        self.active = true;
        self.seq += 1;
        self.baseline = baseline;
        self.started = Some(SystemTime::now());
        self.baseline_path = match &self.transcript {
            Some(path) => Some(path.clone()),
            None => session.discover_transcript(SystemTime::UNIX_EPOCH).await,
        };
        self.transcript_offset = match &self.baseline_path {
            Some(path) => fs::metadata(path).await.map_or(0, |m| m.len()),
            None => 0,
        };
        // A bound file already has a byte offset. An unbound candidate may change paths.
        self.previous_assistant = match (&self.transcript, &self.baseline_path) {
            (None, Some(path)) => read_latest_assistant_from_file(path).await,
            _ => None,
        };
    }

    pub fn reset(&mut self) {
        self.active = false;
        self.working = false;
        self.approval = None;
        self.assistant = None;
        self.baseline.clear();
        self.started = None;
    }

    pub async fn bind(&mut self, path: PathBuf) {
        if self.transcript.as_ref() == Some(&path) {
            return;
        }
        if self.transcript.is_none() && self.baseline_path.as_ref() == Some(&path) {
            self.transcript = Some(path);
            return;
        }
        // When binding a resumed transcript mid-turn, skip any pre-existing replies.
        self.transcript_offset = match (self.started, fs::metadata(&path).await) {
            (Some(start), Ok(meta)) if !meta.created().is_ok_and(|created| created >= start) => {
                meta.len()
            }
            _ => 0,
        };
        self.transcript = Some(path);
    }

    async fn transcript_reply(&mut self, session: &Session) -> Option<String> {
        let Some(path) = &self.transcript else {
            let path = session
                .discover_transcript(self.started.unwrap_or(session.started_at))
                .await?;
            let text = read_latest_assistant_from_file(&path).await?;
            if self.previous_assistant.as_ref() == Some(&text) {
                return None;
            }
            self.transcript = Some(path);
            return Some(text);
        };
        let meta = fs::metadata(path).await.ok()?;
        if !meta.is_file() || meta.len() == self.transcript_offset {
            return None;
        }
        let mut file = fs::File::open(path).await.ok()?;
        if meta.len() > self.transcript_offset {
            file.seek(SeekFrom::Start(self.transcript_offset))
                .await
                .ok()?;
        }
        let mut appended = String::new();
        file.read_to_string(&mut appended).await.ok()?;
        extract_latest_assistant_from_jsonl(&appended)
    }

    pub fn request_approval(
        &mut self,
        tx: &UnboundedSender<AgentEvent>,
        title: String,
        summary: String,
    ) {
        if self.approval.is_some() {
            return;
        }
        let id = ApprovalId::new();
        self.approval = Some(id.clone());
        self.approval_yes_no = yes_no_prompt(&summary) || yes_no_prompt(&title);
        let mut options = default_terminal_approval_options();
        for (option, label) in options.iter_mut().zip(copy().approval_labels) {
            option.label = label.into();
        }
        let _ = tx.send(AgentEvent::ApprovalRequested {
            approval_id: id,
            title: if title.trim().is_empty() {
                copy().approval.into()
            } else {
                title
            },
            summary,
            options,
        });
    }

    pub async fn complete(&mut self, session: &Session, captured: Option<String>) {
        let event = if let Some(text) = self.assistant.take().filter(|s| !s.trim().is_empty()) {
            Ok(text)
        } else if let Some(text) = self.transcript_reply(session).await {
            Ok(text)
        } else {
            let screen = match captured {
                Some(screen) => Ok(screen),
                None => session.block.capture().await,
            };
            screen.map(|screen| screen_delta(&self.baseline, &screen))
        };
        self.reset();
        let _ = session.tx.send(match event {
            Ok(final_text) => AgentEvent::TurnCompleted {
                stop_reason: "end_turn".into(),
                final_text,
            },
            Err(_) => AgentEvent::Error {
                message: copy().capture.into(),
            },
        });
    }
}

fn screen_delta(baseline: &str, current: &str) -> String {
    // A TUI can erase most of its screen. The core helper expects its anchor
    // (up to six baseline lines) to fit in the current trimmed capture.
    let current_len = current.trim_end().lines().count();
    if current_len < 6 && baseline.trim_end().lines().count() > current_len {
        let prefix = baseline
            .lines()
            .take(current_len)
            .collect::<Vec<_>>()
            .join("\n");
        return extract_screen_delta(&prefix, current, 6000);
    }
    extract_screen_delta(baseline, current, 6000)
}
