//! Feishu's pbbp2 long connection. All socket writes share the receive loop.
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use futures::{SinkExt, StreamExt};
use prost::Message as Protobuf;
use serde_json::{Value, json};
use spindle_core::{BotIdentity, CopyOverrides, InboundImEvent, SpindleError, SpindleResult};
use tokio::{
    net::TcpStream,
    sync::mpsc::{self, UnboundedSender},
    task::JoinHandle,
    time::{Instant, sleep, sleep_until, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use url::Url;

use crate::{
    cardkit,
    client::{Client, field},
    inbound,
};

#[derive(Clone, PartialEq, Protobuf)]
struct Header {
    #[prost(string, required, tag = "1")]
    key: String,
    #[prost(string, required, tag = "2")]
    value: String,
}

impl Header {
    fn new(key: &str, value: &str) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
        }
    }
}

#[derive(Clone, PartialEq, Protobuf)]
struct Frame {
    #[prost(uint64, required, tag = "1")]
    seq_id: u64,
    #[prost(uint64, required, tag = "2")]
    log_id: u64,
    #[prost(int32, required, tag = "3")]
    service: i32,
    #[prost(int32, required, tag = "4")]
    method: i32,
    #[prost(message, repeated, tag = "5")]
    headers: Vec<Header>,
    #[prost(string, optional, tag = "6")]
    payload_encoding: Option<String>,
    #[prost(string, optional, tag = "7")]
    payload_type: Option<String>,
    #[prost(bytes = "vec", optional, tag = "8")]
    payload: Option<Vec<u8>>,
    #[prost(string, optional, tag = "9")]
    log_id_new: Option<String>,
}

impl Frame {
    fn header(&self, key: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|h| h.key == key)
            .map(|h| h.value.as_str())
    }
}

struct Parts {
    first_seen: Instant,
    pieces: Vec<Option<Vec<u8>>>,
    received: usize,
    size: usize,
}

#[derive(Default)]
struct Fragments(HashMap<String, Parts>);

impl Fragments {
    fn collect(&mut self, frame: &Frame, payload: Vec<u8>) -> SpindleResult<Option<Vec<u8>>> {
        let invalid = || SpindleError::Protocol("Invalid Feishu event fragments".into());
        let count: usize = frame
            .header("sum")
            .unwrap_or("1")
            .parse()
            .map_err(|_| invalid())?;
        let index: usize = frame
            .header("seq")
            .unwrap_or("0")
            .parse()
            .map_err(|_| invalid())?;
        if count > 4096 || index >= count || payload.len() > 16 * 1024 * 1024 {
            return Err(invalid());
        }
        if count == 1 {
            return Ok(Some(payload));
        }
        let key = frame
            .header("message_id")
            .filter(|id| !id.is_empty())
            .ok_or_else(invalid)?;
        self.0
            .retain(|_, p| p.first_seen.elapsed() < Duration::from_secs(60));
        if (self.0.len() >= 128 && !self.0.contains_key(key))
            || self.0.values().map(|p| p.size).sum::<usize>() + payload.len() > 16 * 1024 * 1024
        {
            return Err(invalid());
        }
        let parts = self.0.entry(key.into()).or_insert_with(|| Parts {
            first_seen: Instant::now(),
            pieces: vec![None; count],
            received: 0,
            size: 0,
        });
        if parts.pieces.len() != count {
            return Err(invalid());
        }
        if parts.pieces[index].is_none() {
            parts.size += payload.len();
            parts.received += 1;
            parts.pieces[index] = Some(payload);
        }
        if parts.received < count {
            return Ok(None);
        }
        let parts = self.0.remove(key).expect("complete fragment set");
        let mut body = Vec::with_capacity(parts.size);
        for piece in parts.pieces.into_iter().flatten() {
            body.extend(piece);
        }
        Ok(Some(body))
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
struct Connection {
    socket: Socket,
    service_id: i32,
    interval: Duration,
}

fn ping_interval(config: &Value) -> Option<Duration> {
    config["PingInterval"]
        .as_u64()
        .filter(|n| *n > 0 && *n <= 86400)
        .map(Duration::from_secs)
}

impl Connection {
    async fn connect(client: &Client) -> SpindleResult<Self> {
        let data = client.ws_endpoint().await?;
        let url = field(&data, "URL")
            .and_then(|s| Url::parse(s).ok())
            .ok_or_else(|| {
                SpindleError::Im("Feishu did not provide a connection address".into())
            })?;
        let service_id = url
            .query_pairs()
            .find(|(k, _)| k == "service_id")
            .and_then(|(_, v)| v.parse().ok())
            .unwrap_or_default();
        let interval = ping_interval(&data["ClientConfig"]).unwrap_or(Duration::from_secs(120));
        let (socket, _) = timeout(Duration::from_secs(30), connect_async(url.as_str()))
            .await
            .map_err(|_| SpindleError::Im("Feishu connection timed out".into()))?
            .map_err(|_| SpindleError::Im("Could not connect to Feishu".into()))?;
        let mut conn = Self {
            socket,
            service_id,
            interval,
        };
        conn.control("ping").await?;
        Ok(conn)
    }

    async fn send(&mut self, frame: Frame) -> SpindleResult<()> {
        timeout(
            Duration::from_secs(10),
            self.socket.send(Message::binary(frame.encode_to_vec())),
        )
        .await
        .map_err(|_| SpindleError::Im("Feishu connection timed out".into()))?
        .map_err(|_| SpindleError::Im("Feishu connection closed".into()))
    }

    async fn control(&mut self, kind: &str) -> SpindleResult<()> {
        self.send(Frame {
            service: self.service_id,
            headers: vec![Header::new("type", kind)],
            ..Frame::default()
        })
        .await
    }

    async fn listen(
        &mut self,
        bot: &BotIdentity,
        copy: &CopyOverrides,
        tx: &UnboundedSender<inbound::PendingEvent>,
        recent: &mut VecDeque<String>,
    ) -> SpindleResult<()> {
        let mut fragments = Fragments::default();
        let mut last_ping = Instant::now();
        let mut last_pong = last_ping;
        loop {
            let message = tokio::select! {
                _ = sleep_until(last_ping + self.interval) => {
                    if last_pong.elapsed() >= self.interval * 3 {
                        return Err(SpindleError::Im("Feishu heartbeat timed out".into()));
                    }
                    self.control("ping").await?;
                    last_ping = Instant::now();
                    continue;
                }
                msg = self.socket.next() => msg,
            };
            let bytes = match message {
                Some(Ok(Message::Binary(bytes))) => bytes,
                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => {
                    return Err(SpindleError::Im("Feishu connection closed".into()));
                }
                // Tungstenite automatically answers WebSocket protocol pings.
                Some(Ok(_)) => continue,
            };
            let mut frame = Frame::decode(bytes)
                .map_err(|_| SpindleError::Protocol("Invalid Feishu connection frame".into()))?;
            if frame.method == 0 {
                match frame.header("type") {
                    Some("ping") => self.control("pong").await?,
                    Some("pong") => {
                        last_pong = Instant::now();
                        if let Some(period) = frame
                            .payload
                            .as_deref()
                            .and_then(|b| serde_json::from_slice(b).ok())
                            .as_ref()
                            .and_then(ping_interval)
                        {
                            self.interval = period;
                        }
                    }
                    _ => {}
                }
                continue;
            }
            if frame.method != 1 {
                continue;
            }
            let mut response = json!({"code":200});
            let payload = frame.payload.take().unwrap_or_default();
            if matches!(frame.header("type"), Some("event" | "card"))
                && let Some(body) = fragments.collect(&frame, payload)?
                && let Some(pending) = inbound::event(&body, bot)
            {
                let mut deliver = true;
                match &pending.event {
                    InboundImEvent::ThreadMessage { message_id, .. } => {
                        deliver = !recent.contains(message_id);
                        if deliver {
                            if recent.len() == 512 {
                                recent.pop_front();
                            }
                            recent.push_back(message_id.clone());
                        }
                    }
                    InboundImEvent::ApprovalAction { .. }
                    | InboundImEvent::QuestionAnswered { .. } => {
                        response["data"] =
                            json!(STANDARD.encode(cardkit::submitted(copy).to_string()));
                    }
                }
                if deliver && tx.send(pending).is_err() {
                    return Ok(());
                }
            }
            frame.headers.push(Header::new("biz_rt", "0"));
            frame.payload = Some(response.to_string().into_bytes());
            self.send(frame).await?;
        }
    }
}

pub(crate) async fn start(
    client: Arc<Client>,
    bot: BotIdentity,
    tx: UnboundedSender<InboundImEvent>,
) -> SpindleResult<JoinHandle<()>> {
    let connection = Connection::connect(&client).await?;
    Ok(tokio::spawn(async move {
        // Keep callbacks and heartbeats responsive while delivering messages in arrival order.
        let (queue, mut events) = mpsc::unbounded_channel::<inbound::PendingEvent>();
        let dispatch = async {
            while let Some(event) = events.recv().await {
                if tx.send(event.resolve(&client).await).is_err() {
                    break;
                }
            }
        };
        let run = async {
            let mut recent = VecDeque::with_capacity(512);
            let mut current = Ok(connection);
            let mut delay = Duration::from_secs(1);
            loop {
                match current {
                    Ok(mut conn) => {
                        let since = Instant::now();
                        match conn.listen(&bot, client.copy(), &queue, &mut recent).await {
                            Ok(()) => break,
                            Err(e) => tracing::warn!(error = %e, "Feishu connection interrupted"),
                        }
                        if since.elapsed() >= Duration::from_secs(60) {
                            delay = Duration::from_secs(1);
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "Feishu reconnect failed"),
                }
                sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(60));
                current = Connection::connect(&client).await;
            }
        };
        tokio::select! { _ = tx.closed() => {}, _ = run => {}, _ = dispatch => {} }
    }))
}
