use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use spindle_core::{ImPluginConfig, InboundImEvent, SpindleError, SpindleResult};
use std::{
    collections::HashMap,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout_at},
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
type Reply = oneshot::Sender<SpindleResult<Value>>;

#[derive(Default)]
struct Routes {
    pending: HashMap<u64, Reply>,
    inbound: Option<(u64, mpsc::UnboundedSender<InboundImEvent>)>,
}

// Remove the route even if the caller drops its future or the request times out.
struct Pending<'a> {
    id: u64,
    routes: &'a Mutex<Routes>,
    registering_inbound: bool,
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        let mut routes = self.routes.lock().unwrap();
        routes.pending.remove(&self.id);
        if self.registering_inbound
            && routes
                .inbound
                .as_ref()
                .is_some_and(|(id, _)| *id == self.id)
        {
            routes.inbound = None;
        }
    }
}

struct Frame {
    bytes: Vec<u8>,
    deadline: Instant,
    id: u64,
}

pub(super) struct Connection {
    next_id: AtomicU64,
    outbound: mpsc::Sender<Frame>,
    routes: Arc<Mutex<Routes>>,
    task: JoinHandle<()>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Connection {
    pub(super) fn spawn(config: &ImPluginConfig) -> SpindleResult<Self> {
        let mut child = Command::new(&config.command)
            .args(&config.args)
            .envs(&config.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| {
                SpindleError::Im(format!("Could not start the IM plugin ({})", e.kind()))
            })?;
        let mut stdin = child.stdin.take().expect("piped stdin");
        let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
        let (outbound, mut frames) = mpsc::channel::<Frame>(32);
        let routes = Arc::new(Mutex::new(Routes::default()));
        let routing = Arc::clone(&routes);
        let task = tokio::spawn(async move {
            let read = async {
                while let Ok(Some(line)) = lines.next_line().await {
                    if !route_line(&line, &routing) {
                        tracing::warn!("Invalid IM plugin frame");
                    }
                }
            };
            let write = async {
                while let Some(frame) = frames.recv().await {
                    if frame.deadline <= Instant::now()
                        || !routing.lock().unwrap().pending.contains_key(&frame.id)
                    {
                        continue;
                    }
                    // Abandoning a partial line requires closing the whole pipe.
                    if !matches!(
                        timeout_at(frame.deadline, stdin.write_all(&frame.bytes)).await,
                        Ok(Ok(()))
                    ) {
                        break;
                    }
                }
            };
            tokio::select! { _ = read => {}, _ = write => {} }
            frames.close();
            *routing.lock().unwrap() = Routes::default();
            tracing::debug!("IM plugin connection closed");
            let _ = child.kill().await;
        });
        Ok(Self {
            next_id: AtomicU64::new(1),
            outbound,
            routes,
            task,
        })
    }

    pub(super) async fn call<T: DeserializeOwned>(
        &self,
        method: &'static str,
        params: Value,
        inbound: Option<mpsc::UnboundedSender<InboundImEvent>>,
    ) -> SpindleResult<T> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let deadline = Instant::now() + REQUEST_TIMEOUT;
        let mut bytes = serde_json::to_vec(
            &json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }),
        )
        .expect("JSON value");
        bytes.push(b'\n');
        let (reply, result) = oneshot::channel();
        let registering_inbound = inbound.is_some();
        {
            let mut routes = self.routes.lock().unwrap();
            if self.outbound.is_closed() {
                return Err(disconnected());
            }
            if let Some(tx) = inbound {
                routes.inbound = Some((id, tx));
            }
            routes.pending.insert(id, reply);
        }
        let mut pending = Pending {
            registering_inbound,
            id,
            routes: &self.routes,
        };
        let response = timeout_at(deadline, async {
            self.outbound
                .send(Frame {
                    id,
                    bytes,
                    deadline,
                })
                .await
                .map_err(|_| disconnected())?;
            result.await.map_err(|_| disconnected())?
        })
        .await
        .map_err(|_| SpindleError::Im("The IM plugin timed out".into()))??;
        let decoded = serde_json::from_value(response).map_err(|_| invalid_response())?;
        pending.registering_inbound = false;
        Ok(decoded)
    }
}

fn disconnected() -> SpindleError {
    SpindleError::Im("The IM plugin disconnected".into())
}
fn invalid_response() -> SpindleError {
    SpindleError::Protocol("Invalid IM plugin response".into())
}

fn route_line(line: &str, routes: &Mutex<Routes>) -> bool {
    let Ok(mut frame) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    if frame.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
        return false;
    }
    if let Some(id) = frame.get("id") {
        let Some(id) = id.as_u64() else { return false };
        let reply = routes.lock().unwrap().pending.remove(&id);
        if let Some(reply) = reply {
            let response = match (frame.get("result"), frame.get("error")) {
                (Some(_), None) if frame.get("method").is_none() => Ok(frame["result"].take()),
                (None, Some(error)) if error["message"].is_string() && error["code"].is_i64() => {
                    // Plugin error text may contain credentials. Only expose the numeric code.
                    Err(SpindleError::Im(format!(
                        "The IM plugin returned error {}",
                        error["code"]
                    )))
                }
                _ => Err(invalid_response()),
            };
            let _ = reply.send(response);
        }
    } else if frame["method"] == "inbound_event" {
        let Ok(event) = serde_json::from_value(frame["params"].take()) else {
            return false;
        };
        if let Some((_, tx)) = &routes.lock().unwrap().inbound {
            let _ = tx.send(event);
        }
    } else {
        return false;
    }
    true
}
