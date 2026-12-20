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
        let mut child = build_command(&spec)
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

#[cfg(not(windows))]
fn build_command(spec: &SpawnAgentSpec) -> process::Command {
    let mut cmd = process::Command::new(&spec.command);
    cmd.args(&spec.args);
    cmd
}

#[cfg(windows)]
fn build_command(spec: &SpawnAgentSpec) -> process::Command {
    use std::os::windows::process::CommandExt as _;

    let resolved = resolve_windows_command(&spec.command, &spec.env);
    let is_batch = resolved
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("cmd") || e.eq_ignore_ascii_case("bat"));
    if is_batch {
        let comspec =
            env_value(&spec.env, "COMSPEC").unwrap_or_else(|| std::ffi::OsString::from("cmd.exe"));
        let mut line = String::from("\"");
        line.push_str(&quote_cmd_arg(&resolved.to_string_lossy()));
        for arg in &spec.args {
            line.push(' ');
            line.push_str(&quote_cmd_arg(arg));
        }
        line.push('"');
        let mut cmd = process::Command::new(comspec);
        cmd.as_std_mut().arg("/D").arg("/S").arg("/C").raw_arg(line);
        cmd
    } else {
        let mut cmd = process::Command::new(resolved);
        cmd.args(&spec.args);
        cmd
    }
}

#[cfg(windows)]
fn env_value(
    env: &std::collections::BTreeMap<String, String>,
    key: &str,
) -> Option<std::ffi::OsString> {
    env.iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| std::ffi::OsString::from(v))
        .or_else(|| std::env::var_os(key))
}

#[cfg(windows)]
fn pathext_list(env: &std::collections::BTreeMap<String, String>) -> Vec<String> {
    let raw = env_value(env, "PATHEXT")
        .and_then(|v| v.into_string().ok())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| ".COM;.EXE;.BAT;.CMD".to_owned());
    raw.split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| {
            if s.starts_with('.') {
                s.to_owned()
            } else {
                format!(".{s}")
            }
        })
        .collect()
}

#[cfg(windows)]
fn resolve_windows_command(
    command: &str,
    env: &std::collections::BTreeMap<String, String>,
) -> std::path::PathBuf {
    use std::path::{Path, PathBuf};

    let raw = Path::new(command);
    let has_separator = command.contains('/') || command.contains('\\') || raw.is_absolute();
    let exts = pathext_list(env);
    let has_known_ext = raw.extension().and_then(|e| e.to_str()).is_some_and(|e| {
        let dot = format!(".{e}");
        exts.iter().any(|x| x.eq_ignore_ascii_case(&dot))
    });

    if has_separator {
        if has_known_ext && raw.is_file() {
            return raw.to_path_buf();
        }
        if !has_known_ext {
            for ext in &exts {
                let candidate = PathBuf::from(format!("{command}{ext}"));
                if candidate.is_file() {
                    return candidate;
                }
            }
        }
        return raw.to_path_buf();
    }

    if let Some(path_var) = env_value(env, "PATH") {
        for dir in std::env::split_paths(&path_var) {
            if dir.as_os_str().is_empty() {
                continue;
            }
            let exact = dir.join(command);
            if has_known_ext && exact.is_file() {
                return exact;
            }
            for ext in &exts {
                let candidate = dir.join(format!("{command}{ext}"));
                if candidate.is_file() {
                    return candidate;
                }
            }
            if exact.is_file() {
                return exact;
            }
        }
    }

    raw.to_path_buf()
}

#[cfg(windows)]
fn quote_cmd_arg(arg: &str) -> String {
    if !arg.is_empty()
        && !arg.chars().any(|c| {
            matches!(
                c,
                ' ' | '\t' | '"' | '&' | '|' | '<' | '>' | '^' | '(' | ')' | '%' | '!'
            )
        })
    {
        return arg.to_owned();
    }
    let mut out = String::with_capacity(arg.len() + 2);
    out.push('"');
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        match ch {
            '\\' => backslashes += 1,
            '"' => {
                out.extend(std::iter::repeat_n('\\', backslashes * 2 + 1));
                out.push('"');
                backslashes = 0;
            }
            _ => {
                out.extend(std::iter::repeat_n('\\', backslashes));
                out.push(ch);
                backslashes = 0;
            }
        }
    }
    out.extend(std::iter::repeat_n('\\', backslashes * 2));
    out.push('"');
    out
}
