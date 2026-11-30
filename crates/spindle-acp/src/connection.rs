use crate::updates::Updates;
use agent_client_protocol_schema::v1 as acp;
use serde_json::{Value, json};
use spindle_core::{AgentEvent, ApprovalDecision, ApprovalId, SpindleError, SpindleResult};
use std::{collections::HashMap, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Child,
    sync::{mpsc, oneshot},
    time::timeout,
};

type Ack = oneshot::Sender<SpindleResult<()>>;

pub(super) enum Command {
    Request {
        method: &'static str,
        params: Value,
        reply: oneshot::Sender<Value>,
    },
    Prompt {
        text: String,
        reply: Ack,
    },
    Resolve {
        id: ApprovalId,
        decision: ApprovalDecision,
        reply: Ack,
    },
    Cancel(Ack),
    Close,
}

pub(super) fn closed() -> SpindleError {
    SpindleError::Runtime("Agent disconnected".into())
}

pub(super) fn result<'a>(frame: &'a Value, method: &str) -> SpindleResult<&'a Value> {
    if let Some(code) = frame["error"]["code"].as_i64() {
        // The remote error message/data can contain command lines or credentials.
        return Err(SpindleError::Runtime(format!(
            "{method} failed (code {code})"
        )));
    }
    frame
        .get("result")
        .ok_or_else(|| SpindleError::Protocol("Missing response result".into()))
}

struct Turn {
    id: u64,
    cancelling: bool,
}

// This task owns all routing state. Stdout order also determines the order of turn events.
pub(super) struct Connection {
    writer: mpsc::UnboundedSender<Value>,
    events: mpsc::UnboundedSender<AgentEvent>,
    next_id: u64,
    pending: HashMap<u64, (&'static str, oneshot::Sender<Value>)>,
    session_id: Option<String>,
    turn: Option<Turn>,
    updates: Updates,
}

impl Connection {
    pub async fn run(
        mut child: Child,
        events: mpsc::UnboundedSender<AgentEvent>,
        mut commands: mpsc::UnboundedReceiver<Command>,
    ) {
        let mut stdout = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
        let mut stdin = child.stdin.take().expect("piped stdin");
        let (writer, mut queue) = mpsc::unbounded_channel::<Value>();
        let (write_failed, mut failure) = oneshot::channel();
        let mut write_task = tokio::spawn(async move {
            while let Some(frame) = queue.recv().await {
                let mut bytes = frame.to_string().into_bytes();
                bytes.push(b'\n');
                if stdin.write_all(&bytes).await.is_err() {
                    let _ = write_failed.send(());
                    break;
                }
            }
        });
        let mut conn = Self {
            writer,
            events,
            next_id: 1,
            pending: HashMap::new(),
            session_id: None,
            turn: None,
            updates: Updates::default(),
        };
        let status = loop {
            tokio::select! {
                biased;
                command = commands.recv() => match command {
                    Some(Command::Close) | None => break None,
                    Some(command) => conn.command(command),
                },
                frame = stdout.next_line() => match frame {
                    Ok(Some(line)) if conn.read_frame(&line) => (),
                    _ => break None,
                },
                status = child.wait() => break status.ok(),
                _ = &mut failure => break None,
            }
        };
        drop(commands);
        if status.is_some() {
            // Process exit can become ready before the last bytes on stdout.
            // A descendant may inherit the pipe, so EOF cannot be our only deadline.
            let _ = timeout(Duration::from_millis(500), async {
                while let Ok(Some(line)) = stdout.next_line().await {
                    if !conn.read_frame(&line) {
                        break;
                    }
                }
            })
            .await;
        }
        conn.pending.clear();
        if conn.turn.take().is_some() {
            let _ = conn.events.send(AgentEvent::Error {
                message: closed().to_string(),
            });
        }
        conn.updates.drain_permissions().await;
        drop(conn.writer);
        // Flush cancellation replies, but never wait indefinitely for a child that stopped reading.
        if timeout(Duration::from_millis(500), &mut write_task)
            .await
            .is_err()
        {
            write_task.abort();
            let _ = write_task.await;
        }
        let status = match status {
            Some(status) => Some(status),
            None => match timeout(Duration::from_millis(500), child.wait()).await {
                Ok(status) => status.ok(),
                Err(_) => {
                    let _ = child.start_kill();
                    child.wait().await.ok()
                }
            },
        };
        let _ = conn.events.send(AgentEvent::Exited {
            code: status.and_then(|s| s.code()),
        });
    }

    fn send(&self, value: Value) -> SpindleResult<()> {
        self.writer.send(value).map_err(|_| closed())
    }

    fn read_frame(&mut self, line: &str) -> bool {
        if line.trim().is_empty() {
            return true;
        }
        match serde_json::from_str::<Value>(line) {
            Ok(frame) if frame["jsonrpc"] == "2.0" => {
                self.incoming(frame);
                true
            }
            _ => false,
        }
    }

    fn request(&mut self, method: &str, params: Value) -> SpindleResult<u64> {
        let id = self.next_id;
        self.next_id += 1;
        self.send(json!({"jsonrpc":"2.0", "id":id, "method":method, "params":params}))?;
        Ok(id)
    }

    fn command(&mut self, command: Command) {
        match command {
            Command::Request {
                method,
                params,
                reply,
            } => {
                if let Ok(id) = self.request(method, params) {
                    self.pending.insert(id, (method, reply));
                }
            }
            Command::Prompt { text, reply } => {
                let _ = reply.send(self.prompt(text));
            }
            Command::Resolve {
                id,
                decision,
                reply,
            } => {
                let _ = reply.send(self.updates.resolve(id, decision));
            }
            Command::Cancel(reply) => {
                if let Some(turn) = &mut self.turn {
                    turn.cancelling = true;
                }
                self.updates.cancel_approvals();
                let _ = reply.send(self.send(json!({"jsonrpc":"2.0", "method":"session/cancel", "params":{"sessionId":self.session_id}})));
            }
            Command::Close => unreachable!("handled by the process loop"),
        }
    }

    fn prompt(&mut self, text: String) -> SpindleResult<()> {
        if self.turn.is_some() {
            return Err(SpindleError::Conflict(
                "A turn is already in progress".into(),
            ));
        }
        let id = self.request(
            "session/prompt",
            json!({
                "sessionId": self.session_id, "prompt": [{"type":"text", "text":text}]
            }),
        )?;
        self.updates.text.clear();
        self.turn = Some(Turn {
            id,
            cancelling: false,
        });
        Ok(())
    }

    fn incoming(&mut self, mut frame: Value) {
        let Some(method) = frame["method"].as_str() else {
            self.response(frame);
            return;
        };
        let same_session = self
            .session_id
            .as_deref()
            .is_some_and(|id| frame["params"]["sessionId"].as_str() == Some(id));
        if let Some(id) = frame.get("id").cloned() {
            if method != "session/request_permission" {
                self.reply_error(id, -32601, "Method not found");
            } else if !same_session {
                self.reply_error(id, -32602, "Unknown session");
            } else if self.turn.as_ref().is_some_and(|t| t.cancelling) {
                let _ = self.send(
                    json!({"jsonrpc":"2.0", "id":id, "result":{"outcome":{"outcome":"cancelled"}}}),
                );
            } else if let Ok(req) = serde_json::from_value(frame["params"].take()) {
                self.updates
                    .request_permission(req, id, self.writer.clone(), &self.events);
            } else {
                self.reply_error(id, -32602, "Invalid parameters");
            }
        } else if method == "session/update"
            && same_session
            && let Ok(update) =
                serde_json::from_value::<acp::SessionUpdate>(frame["params"]["update"].take())
            && let Some(event) = self.updates.notification(update)
        {
            let _ = self.events.send(event);
        }
    }

    fn reply_error(&self, id: Value, code: i64, message: &str) {
        let _ =
            self.send(json!({"jsonrpc":"2.0", "id":id, "error":{"code":code, "message":message}}));
    }

    fn response(&mut self, frame: Value) {
        let Some(id) = frame["id"].as_u64() else {
            return;
        };
        if let Some((method, sender)) = self.pending.remove(&id) {
            if method == "session/new" {
                self.session_id = frame["result"]["sessionId"].as_str().map(str::to_owned);
            }
            let _ = sender.send(frame);
        } else if self.turn.as_ref().is_some_and(|turn| turn.id == id) {
            self.turn = None;
            let final_text = self.updates.finish_turn();
            let reason = result(&frame, "session/prompt").and_then(|v| {
                v["stopReason"]
                    .as_str()
                    .ok_or_else(|| SpindleError::Protocol("Missing turn stop reason".into()))
            });
            let event = match reason {
                Ok(stop_reason) => AgentEvent::TurnCompleted {
                    stop_reason: stop_reason.to_owned(),
                    final_text,
                },
                Err(err) => AgentEvent::Error {
                    message: err.to_string(),
                },
            };
            let _ = self.events.send(event);
        }
    }
}
