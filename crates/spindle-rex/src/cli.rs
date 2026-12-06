use crate::RexRuntime;
use crate::copy::copy;
use serde::Deserialize;
use spindle_core::{SpawnAgentSpec, SpindleError, SpindleResult, terminal::strip_ansi};
use std::process::Stdio;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;

fn command(bin: &str) -> Command {
    let mut cmd = Command::new(bin);
    cmd.kill_on_drop(true)
        .stdin(Stdio::null())
        .stderr(Stdio::null());
    cmd
}

// Arguments and CLI diagnostics can contain prompt text and environment values.
async fn output(bin: &str, args: &[&str], action: &str) -> SpindleResult<Vec<u8>> {
    let result = command(bin).args(args).output().await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            SpindleError::Runtime(format!("Command '{bin}' not found in PATH ({e})"))
        } else {
            SpindleError::Runtime(format!("{}: {e}", copy().start))
        }
    })?;
    if result.status.success() {
        Ok(result.stdout)
    } else {
        Err(SpindleError::Runtime(action.into()))
    }
}

fn decode<T: serde::de::DeserializeOwned>(data: &[u8]) -> SpindleResult<T> {
    serde_json::from_slice(data).map_err(|_| SpindleError::Protocol(copy().protocol.into()))
}

#[derive(Deserialize)]
struct Session {
    session_id: String,
}

#[derive(Deserialize)]
struct Identity {
    block_id: String,
}

impl RexRuntime {
    pub(crate) async fn ensure_session(&self, session: &str, cwd: &str) -> SpindleResult<String> {
        // Keep concurrent spawns from creating two sessions with the same label.
        static CREATE: Mutex<()> = Mutex::const_new(());
        let _guard = CREATE.lock().await;
        let data = match output(
            &self.rex_bin,
            &["session", "inspect", session, "--json"],
            copy().find_session,
        )
        .await
        {
            Ok(data) => data,
            Err(_) => {
                output(
                    &self.rex_bin,
                    &["new", session, "-c", cwd, "--window", "shell", "--json"],
                    copy().create_session,
                )
                .await?
            }
        };
        Ok(decode::<Session>(&data)?.session_id)
    }

    pub(crate) fn events(&self, session: &str) -> SpindleResult<Child> {
        command(&self.rex_bin)
            .args(["events", "-s", session, "--json"])
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|_| SpindleError::Runtime(copy().follow.into()))
    }

    pub(crate) async fn window_new(
        &self,
        session: &str,
        spec: &SpawnAgentSpec,
    ) -> SpindleResult<Block> {
        #[derive(Deserialize)]
        struct Window {
            block_ids: Vec<String>,
        }
        let env_args: Vec<_> = spec.env.iter().map(|(k, v)| format!("{k}={v}")).collect();
        let mut args = vec![
            "window",
            "new",
            "-s",
            session,
            spec.session_id.as_str(),
            "-c",
            &spec.cwd,
            "--focus=false",
            "--json",
            "--",
        ];
        if !env_args.is_empty() {
            args.push("env");
            args.extend(env_args.iter().map(String::as_str));
        }
        args.push(&spec.command);
        args.extend(spec.args.iter().map(String::as_str));
        let data = output(&self.rex_bin, &args, copy().open).await?;
        let id = decode::<Window>(&data)?
            .block_ids
            .into_iter()
            .next()
            .ok_or_else(|| SpindleError::Protocol(copy().empty_window.into()))?;
        Ok(Block {
            bin: self.rex_bin.clone(),
            session: session.into(),
            id,
        })
    }

    pub(crate) async fn inspect(&self, session: &str, id: &str) -> SpindleResult<Block> {
        #[derive(Deserialize)]
        struct Info {
            session_id: String,
            block: Identity,
        }
        let info: Info = decode(
            &output(
                &self.rex_bin,
                &["block", "inspect", "-s", session, id, "--json"],
                copy().find_block,
            )
            .await?,
        )?;
        let block = Block {
            bin: self.rex_bin.clone(),
            session: info.session_id,
            id: info.block.block_id,
        };
        // A keep-open block still has an inspectable ID after its program exits.
        let process = block
            .call(&["block", "call"], &["process"], copy().find_block)
            .await?;
        let process: serde_json::Value = decode(&process)?;
        if process["child"].is_null() {
            return Err(SpindleError::NotFound(copy().find_block.into()));
        }
        Ok(block)
    }
}

pub(crate) struct Block {
    bin: String,
    pub session: String,
    pub id: String,
}

impl Block {
    async fn call(&self, cmd: &[&str], tail: &[&str], action: &str) -> SpindleResult<Vec<u8>> {
        let mut args = cmd.to_vec();
        args.extend(["-s", &self.session, "-b", &self.id]);
        args.extend_from_slice(tail);
        output(&self.bin, &args, action).await
    }

    pub async fn program_status(&self) -> SpindleResult<Vec<serde_json::Value>> {
        #[derive(Deserialize)]
        struct Status {
            records: Vec<serde_json::Value>,
        }
        let data = self
            .call(&["block", "call"], &["program_status"], copy().status)
            .await?;
        Ok(decode::<Status>(&data)?.records)
    }

    pub async fn capture(&self) -> SpindleResult<String> {
        let data = self.call(&["capture"], &["--trim"], copy().capture).await?;
        Ok(strip_ansi(&String::from_utf8_lossy(&data)))
    }

    pub async fn send(&self, text: &str) -> SpindleResult<()> {
        self.call(&["send"], &["--", text], copy().send)
            .await
            .map(drop)
    }

    pub async fn key(&self, key: &str) -> SpindleResult<()> {
        self.call(&["send-key"], &[key], copy().key).await.map(drop)
    }

    pub async fn exists(&self) -> SpindleResult<bool> {
        #[derive(Deserialize)]
        struct Listing {
            blocks: Vec<Identity>,
        }

        let data = output(
            &self.bin,
            &["block", "ls", "-s", &self.session, "--json"],
            copy().find_block,
        )
        .await?;
        Ok(decode::<Listing>(&data)?
            .blocks
            .iter()
            .any(|b| b.block_id == self.id))
    }

    pub async fn close(&self) -> SpindleResult<()> {
        let result = output(
            &self.bin,
            &["block", "close", "-s", &self.session, &self.id],
            copy().close,
        )
        .await;
        // The program may have exited while the close request was in flight.
        match result {
            Err(_) if matches!(self.exists().await, Ok(false)) => Ok(()),
            other => other.map(drop),
        }
    }
}
