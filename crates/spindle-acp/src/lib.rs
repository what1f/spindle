//! ACP v1 stdio runtime for a single agent process per Spindle session.
mod connection;
mod updates;

use async_trait::async_trait;
use connection::{Command, Connection, closed, result};
use serde_json::{Value, json};
use spindle_core::{
    AgentEvent, AgentRuntime, AgentSessionHandle, ApprovalDecision, ApprovalId, SpawnAgentSpec,
    SpindleError, SpindleResult,
};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process,
    sync::{mpsc, oneshot, watch},
    time::timeout,
};

#[derive(Debug, Default, Clone)]
pub struct AcpRuntime;

impl AcpRuntime {
    pub fn new() -> Self {
        Self
    }
}

pub struct AcpSessionHandle {
    session_id: String,
    commands: mpsc::UnboundedSender<Command>,
    exited: watch::Receiver<bool>,
}

impl AcpSessionHandle {
    async fn submit<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> SpindleResult<T> {
        let (tx, rx) = oneshot::channel();
        self.commands.send(command(tx)).map_err(|_| closed())?;
        rx.await.map_err(|_| closed())
    }

    async fn request(&self, method: &'static str, params: Value) -> SpindleResult<Value> {
        timeout(
            Duration::from_secs(60),
            self.submit(|reply| Command::Request {
                method,
                params,
                reply,
            }),
        )
        .await
        .map_err(|_| SpindleError::Runtime(format!("{method} timed out")))?
    }
}

#[async_trait]
impl AgentRuntime for AcpRuntime {
    fn kind(&self) -> &'static str {
        "acp"
    }

    async fn spawn(
        &self,
        spec: SpawnAgentSpec,
        event_tx: mpsc::UnboundedSender<AgentEvent>,
    ) -> SpindleResult<Box<dyn AgentSessionHandle>> {
        let mut child = process::Command::new(&spec.command)
            .args(&spec.args)
            .current_dir(&spec.cwd)
            .envs(&spec.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    SpindleError::Runtime(format!(
                        "Command '{}' not found in PATH ({e}); check agent command or reinstall daemon service",
                        spec.command
                    ))
                } else {
                    SpindleError::Runtime(format!("Failed to spawn '{}': {e}", spec.command))
                }
            })?;
        let stderr = child.stderr.take().expect("piped stderr");
        let stderr_task = tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).split(b'\n');
            while let Ok(Some(line)) = lines.next_segment().await {
                // Agent diagnostics can contain credentials, even in unstructured text.
                tracing::debug!(bytes = line.len(), "Agent wrote a stderr line");
            }
        });
        let (commands, rx) = mpsc::unbounded_channel();
        let (done, exited) = watch::channel(false);
        tokio::spawn(async move {
            Connection::run(child, event_tx, rx).await;
            stderr_task.abort();
            done.send_replace(true);
        });

        let mut handle = AcpSessionHandle {
            session_id: String::new(),
            commands,
            exited,
        };
        let init = handle.request("initialize", json!({
            "protocolVersion": 1,
            "clientCapabilities": {"fs": {"readTextFile": false, "writeTextFile": false}, "terminal": false},
            "clientInfo": {"name": "spindle", "version": env!("CARGO_PKG_VERSION")}
        })).await?;
        if result(&init, "initialize")?["protocolVersion"].as_u64() != Some(1) {
            return Err(SpindleError::Protocol(
                "Unsupported ACP protocol version".into(),
            ));
        }
        let new_session = handle
            .request("session/new", json!({"cwd": spec.cwd, "mcpServers": []}))
            .await?;
        handle.session_id = result(&new_session, "session/new")?["sessionId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| SpindleError::Protocol("Missing ACP session ID".into()))?
            .to_owned();
        if let Some(model) = spec
            .model
            .as_deref()
            .filter(|model| !model.trim().is_empty())
        {
            let response = handle
                .request(
                    "session/set_model",
                    json!({"sessionId": handle.session_id, "modelId": model}),
                )
                .await?;
            let command_sets_model = spec
                .args
                .windows(2)
                .any(|a| a[0] == "--model" && a[1] == model)
                || spec
                    .args
                    .iter()
                    .any(|a| a.strip_prefix("--model=") == Some(model));
            if response["error"]["code"].as_i64() == Some(-32601) && command_sets_model {
                tracing::warn!("Agent selects the requested model through its command line");
            } else {
                result(&response, "session/set_model")?;
            }
        }
        Ok(Box::new(handle))
    }
}

#[async_trait]
impl AgentSessionHandle for AcpSessionHandle {
    async fn prompt(&self, text: &str) -> SpindleResult<()> {
        self.submit(|reply| Command::Prompt {
            text: text.to_owned(),
            reply,
        })
        .await?
    }

    async fn resolve_approval(
        &self,
        approval_id: &ApprovalId,
        decision: ApprovalDecision,
    ) -> SpindleResult<()> {
        self.submit(|reply| Command::Resolve {
            id: approval_id.clone(),
            decision,
            reply,
        })
        .await?
    }

    async fn cancel_turn(&self) -> SpindleResult<()> {
        self.submit(Command::Cancel).await?
    }

    async fn close(&self) -> SpindleResult<()> {
        let _ = self.commands.send(Command::Close);
        self.exited
            .clone()
            .wait_for(|done| *done)
            .await
            .map_err(|_| closed())?;
        Ok(())
    }

    fn metadata(&self) -> Value {
        json!({"acp_session_id": self.session_id})
    }
}
