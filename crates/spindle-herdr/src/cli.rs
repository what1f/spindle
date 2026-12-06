use crate::{HerdrRuntime, copy::messages};
use serde::{Deserialize, de::DeserializeOwned};
use spindle_core::{SpawnAgentSpec, SpindleError, SpindleResult};
use std::process::Stdio;
use tokio::{
    io::{AsyncBufReadExt, BufReader, Lines},
    process::{Child, ChildStdout, Command},
};
use uuid::Uuid;

#[derive(Deserialize)]
pub(crate) struct Terminal {
    pub address: String,
    pub name: Option<String>,
    pub state: String,
    pub status: Option<Status>,
    pub exit_code: Option<i32>,
}

#[derive(Deserialize)]
pub(crate) struct Status {
    pub state: String,
    pub msg: Option<String>,
    pub title: Option<String>,
}

pub(crate) fn unavailable() -> SpindleError {
    SpindleError::Runtime(messages().unavailable.into())
}

impl HerdrRuntime {
    fn command(&self, operation: &str) -> Command {
        let mut cmd = Command::new(&self.hc_bin);
        cmd.args([operation, "--json"])
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        if let Some(session) = &self.session {
            cmd.env("HC_SESSION", session);
        }
        cmd
    }

    pub(crate) async fn run(&self, spec: &SpawnAgentSpec) -> SpindleResult<String> {
        #[derive(Deserialize)]
        struct Started {
            address: String,
        }
        let id = spec.session_id.as_str().trim_start_matches("sess_");
        let uuid = Uuid::parse_str(id).unwrap_or_else(|_| Uuid::new_v4());
        let name = format!("sp-{}", &uuid.simple().to_string()[..24]);
        let mut cmd = self.command("run");
        cmd.args([
            "--bg",
            "--no-parent",
            "--no-notify",
            "--name",
            &name,
            "--cwd",
            &spec.cwd,
            "--",
        ]);
        if !spec.env.is_empty() {
            cmd.args(["env", "--"]);
            for (key, value) in &spec.env {
                if key.is_empty() || key.contains('=') {
                    return Err(SpindleError::InvalidInput(messages().invalid_env.into()));
                }
                cmd.arg(format!("{key}={value}"));
            }
        }
        cmd.arg(&spec.command).args(&spec.args);
        let started: Started = json_output(&mut cmd).await?;
        Ok(started.address)
    }

    pub(crate) async fn get(&self, reference: &str) -> SpindleResult<Terminal> {
        json_output(self.command("get").args(["--", reference])).await
    }

    pub(crate) async fn read(&self, address: &str, lines: u32) -> SpindleResult<String> {
        #[derive(Deserialize)]
        struct Screen {
            text: String,
        }
        let screen: Screen =
            json_output(
                self.command("read")
                    .args(["--lines", &lines.to_string(), "--", address]),
            )
            .await?;
        Ok(screen.text)
    }

    pub(crate) async fn send(&self, address: &str, text: &str, force: bool) -> SpindleResult<()> {
        let mut cmd = self.command("send");
        if force {
            cmd.arg("--force");
        }
        self.action(cmd.args(["--", address, text])).await
    }

    pub(crate) async fn keys(&self, address: &str, keys: &[&str]) -> SpindleResult<()> {
        self.action(self.command("keys").args(["--", address]).args(keys))
            .await
    }

    pub(crate) async fn interrupt(&self, address: &str) -> SpindleResult<()> {
        self.action(self.command("interrupt").args(["--", address]))
            .await
    }

    async fn action(&self, cmd: &mut Command) -> SpindleResult<()> {
        let status = cmd
            .stdout(Stdio::null())
            .status()
            .await
            .map_err(|_| unavailable())?;
        if status.success() {
            Ok(())
        } else {
            Err(unavailable())
        }
    }

    pub(crate) async fn remove_owned(&self, address: &str) -> SpindleResult<()> {
        // A naturally finished terminal can already be removed even if kill fails.
        let _ = self
            .action(self.command("kill").args(["--", address]))
            .await;
        self.action(self.command("rm").args(["--", address])).await
    }

    pub(crate) async fn subscribe(&self, address: &str) -> SpindleResult<(Events, Terminal)> {
        #[derive(Deserialize)]
        struct Snapshot {
            terminals: Vec<Terminal>,
        }
        let mut child = self
            .command("events")
            .args(["--terminal", address])
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|_| unavailable())?;
        let stdout = child.stdout.take().ok_or_else(unavailable)?;
        let mut events = Events {
            _child: child,
            lines: BufReader::new(stdout).lines(),
        };
        let snapshot: Snapshot =
            tokio::time::timeout(std::time::Duration::from_secs(10), events.next())
                .await
                .map_err(|_| unavailable())??;
        let terminal = snapshot
            .terminals
            .into_iter()
            .find(|t| t.address == address)
            .ok_or_else(unavailable)?;
        Ok((events, terminal))
    }
}

async fn json_output<T: DeserializeOwned>(cmd: &mut Command) -> SpindleResult<T> {
    let output = cmd.output().await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            SpindleError::Runtime(format!("herdr CLI not found in PATH ({e})"))
        } else {
            unavailable()
        }
    })?;
    if !output.status.success() {
        return Err(unavailable());
    }
    serde_json::from_slice(&output.stdout).map_err(|_| unavailable())
}

pub(crate) struct Events {
    _child: Child,
    lines: Lines<BufReader<ChildStdout>>,
}

impl Events {
    pub(crate) async fn next<T: DeserializeOwned>(&mut self) -> SpindleResult<T> {
        let line = self
            .lines
            .next_line()
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        serde_json::from_str(&line).map_err(|_| unavailable())
    }
}
