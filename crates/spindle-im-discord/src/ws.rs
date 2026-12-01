use std::{collections::hash_map::RandomState, hash::BuildHasher, time::Duration};

use futures::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use spindle_core::{BotIdentity, InboundImEvent, SpindleError, SpindleResult};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot},
    time::{Instant, sleep, sleep_until},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use url::Url;

use crate::{DiscordTransport, client::field, inbound};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
type Events = mpsc::UnboundedSender<InboundImEvent>;

#[derive(Deserialize)]
struct Payload {
    op: u8,
    #[serde(default)]
    d: Value,
    s: Option<u64>,
    t: Option<String>,
}

#[derive(Default)]
struct Session {
    sequence: Option<u64>,
    id: Option<String>,
    resume_url: Option<String>,
}

enum Delivery {
    Message(Value),
    AfterAck(oneshot::Receiver<InboundImEvent>),
}

fn dispatch(
    im: &DiscordTransport,
    name: &str,
    data: Value,
    deliveries: &mpsc::UnboundedSender<Delivery>,
) {
    match name {
        "MESSAGE_CREATE" => {
            let _ = deliveries.send(Delivery::Message(data));
        }
        "INTERACTION_CREATE" if matches!(data["type"].as_u64(), Some(3 | 5)) => {
            let (Ok(id), Ok(token)) = (field(&data, "id"), field(&data, "token")) else {
                return;
            };
            let mut action = im.interaction(&data).unwrap_or_default();
            let response = action.response();
            let sender = action.event.map(|event| {
                let (tx, rx) = oneshot::channel();
                let _ = deliveries.send(Delivery::AfterAck(rx));
                (tx, event)
            });
            let (client, id, token) = (im.client.clone(), id.to_owned(), token.to_owned());
            tokio::spawn(async move {
                match client.acknowledge(&id, &token, &response).await {
                    Ok(()) => {
                        if let Some((tx, event)) = sender {
                            let _ = tx.send(event);
                        }
                    }
                    Err(error) => {
                        tracing::warn!(%error, "Could not acknowledge Discord interaction")
                    }
                }
            });
        }
        _ => {}
    }
}

async fn deliver(
    im: DiscordTransport,
    bot: BotIdentity,
    tx: Events,
    mut rx: mpsc::UnboundedReceiver<Delivery>,
) {
    while let Some(item) = rx.recv().await {
        let event = match item {
            Delivery::Message(data) => inbound::message(&im.client, &bot, data).await,
            Delivery::AfterAck(rx) => rx.await.ok(),
        };
        if let Some(event) = event
            && tx.send(event).is_err()
        {
            break;
        }
    }
}

fn gateway_url(raw: &str) -> SpindleResult<Url> {
    let mut url = Url::parse(raw)
        .map_err(|_| SpindleError::InvalidInput("Invalid Discord Gateway URL".into()))?;
    let other: Vec<_> = url
        .query_pairs()
        .filter(|(k, _)| k != "v" && k != "encoding")
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    url.query_pairs_mut()
        .clear()
        .extend_pairs(other)
        .append_pair("v", "10")
        .append_pair("encoding", "json");
    Ok(url)
}

pub(crate) async fn start(im: DiscordTransport, tx: Events) -> SpindleResult<()> {
    let bot = im.client.identity().await?.clone();
    if let Some(url) = &im.client.config.gateway_url {
        gateway_url(url)?;
    }
    let (deliveries, rx) = mpsc::unbounded_channel();
    tokio::spawn(deliver(im.clone(), bot, tx.clone(), rx));
    tokio::spawn(async move {
        let mut session = Session::default();
        let mut backoff = Duration::from_secs(1);
        let mut next_identify = Instant::now();
        loop {
            let started = Instant::now();
            let end = tokio::select! {
                _ = tx.closed() => return,
                result = connection(&im, &mut session, &mut next_identify, &deliveries) => result,
            };
            match end {
                Ok(End::Stop(code)) => {
                    tracing::error!(code, "Discord closed the Gateway connection");
                    return;
                }
                Ok(End::Reconnect) => {}
                Err(error) => tracing::warn!(%error, "Discord Gateway disconnected"),
            }
            if started.elapsed() > Duration::from_secs(60) {
                backoff = Duration::from_secs(1);
            }
            tokio::select! { _ = tx.closed() => return, _ = sleep(backoff) => {} }
            backoff = (backoff * 2).min(Duration::from_secs(60));
        }
    });
    Ok(())
}

enum End {
    Reconnect,
    Stop(u16),
}

async fn send(socket: &mut Socket, payload: Value) -> SpindleResult<()> {
    socket
        .send(Message::Text(payload.to_string().into()))
        .await
        .map_err(|_| SpindleError::Im("Cannot send to Discord Gateway".into()))
}

async fn connection(
    im: &DiscordTransport,
    session: &mut Session,
    next_identify: &mut Instant,
    deliveries: &mpsc::UnboundedSender<Delivery>,
) -> SpindleResult<End> {
    if session.id.is_none() {
        sleep_until(*next_identify).await;
    }
    let config = &im.client.config;
    let raw_url = match session.resume_url.as_ref().or(config.gateway_url.as_ref()) {
        Some(url) => url.clone(),
        None => field(&im.client.get("/gateway/bot").await?, "url")?.to_owned(),
    };
    let url = gateway_url(&raw_url)?;
    let (mut socket, _) = connect_async(url.as_str())
        .await
        .map_err(|_| SpindleError::Im("Cannot connect to Discord Gateway".into()))?;
    let mut interval = Duration::ZERO;
    let mut next_beat = Instant::now() + Duration::from_secs(30);
    let mut awaiting_ack = false;
    loop {
        let frame = tokio::select! {
            _ = sleep_until(next_beat) => {
                if interval.is_zero() || awaiting_ack { return Ok(End::Reconnect); }
                send(&mut socket, json!({"op": 1, "d": session.sequence})).await?;
                awaiting_ack = true;
                next_beat = Instant::now() + interval;
                continue;
            }
            frame = socket.next() => frame,
        };
        let text = match frame {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Close(Some(frame)))) => {
                let code = u16::from(frame.code);
                return match code {
                    4004 | 4010..=4014 => Ok(End::Stop(code)),
                    4007 | 4009 => {
                        *session = Session::default();
                        Ok(End::Reconnect)
                    }
                    _ => Ok(End::Reconnect),
                };
            }
            Some(Ok(Message::Close(None))) | None | Some(Err(_)) => return Ok(End::Reconnect),
            Some(Ok(Message::Ping(_))) => {
                socket
                    .flush()
                    .await
                    .map_err(|_| SpindleError::Im("Discord Gateway ping failed".into()))?;
                continue;
            }
            _ => continue,
        };
        let packet: Payload = serde_json::from_str(&text)
            .map_err(|_| SpindleError::Im("Invalid Discord Gateway event".into()))?;
        if let Some(s) = packet.s {
            session.sequence = Some(s);
        }
        match packet.op {
            10 => {
                let millis = packet.d["heartbeat_interval"]
                    .as_u64()
                    .filter(|ms| *ms > 0)
                    .ok_or_else(|| SpindleError::Im("Missing Discord heartbeat interval".into()))?;
                interval = Duration::from_millis(millis);
                next_beat = Instant::now()
                    + Duration::from_millis(RandomState::new().hash_one(()) % millis);
                let token = &config.bot_token;
                let auth = match (&session.id, session.sequence) {
                    (Some(id), Some(seq)) => {
                        json!({"op": 6, "d": {"token": token, "session_id": id, "seq": seq}})
                    }
                    _ => {
                        *next_identify = Instant::now() + Duration::from_secs(5);
                        json!({"op": 2, "d": {"token": token, "intents": 1 | 512 | 4096 | 32768,
                        "properties": {"os": std::env::consts::OS, "browser": "spindle", "device": "spindle"}}})
                    }
                };
                send(&mut socket, auth).await?;
            }
            0 => {
                let name = packet.t.as_deref().unwrap_or("");
                if name == "READY" {
                    session.id = packet.d["session_id"].as_str().map(str::to_owned);
                    session.resume_url = packet.d["resume_gateway_url"].as_str().map(str::to_owned);
                }
                dispatch(im, name, packet.d, deliveries);
            }
            1 => {
                send(&mut socket, json!({"op": 1, "d": session.sequence})).await?;
                awaiting_ack = true;
                next_beat = Instant::now() + interval;
            }
            7 => return Ok(End::Reconnect),
            9 => {
                if packet.d != true {
                    *session = Session::default();
                }
                return Ok(End::Reconnect);
            }
            11 => awaiting_ack = false,
            _ => {}
        }
    }
}
