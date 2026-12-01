use crate::{
    client::{SlackClient, field},
    inbound,
};
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use spindle_core::{InboundImEvent, SpindleError, SpindleResult};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::{Instant, sleep, timeout},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn connect(client: &SlackClient) -> SpindleResult<Socket> {
    let url = client.socket_url().await?;
    let (socket, _) = timeout(Duration::from_secs(20), connect_async(url))
        .await
        .map_err(|_| SpindleError::Im("Slack socket connection timed out".into()))?
        .map_err(|_| SpindleError::Im("Could not connect to Slack socket".into()))?;
    Ok(socket)
}

pub(crate) async fn start(
    client: Arc<SlackClient>,
    tx: mpsc::UnboundedSender<InboundImEvent>,
) -> SpindleResult<()> {
    client.identity().await?;
    let mut socket = connect(&client).await?;
    let (queue, mut events) = mpsc::unbounded_channel::<Value>();
    let worker_client = client.clone();
    let output = tx.clone();
    tokio::spawn(async move {
        let mut recent = VecDeque::new();
        while let Some(envelope) = events.recv().await {
            let payload = &envelope["payload"];
            let event = match field(&envelope, "type") {
                Some("events_api") => {
                    inbound::thread_message(&worker_client, &payload["event"], &mut recent).await
                }
                Some("interactive") => Ok(inbound::interaction(payload)),
                _ => continue,
            };
            match event {
                Ok(Some(event)) => {
                    if output.send(event).is_err() {
                        break;
                    }
                }
                Err(error) => tracing::warn!(%error, "Could not read Slack event"),
                _ => {}
            }
        }
    });
    tokio::spawn(async move {
        let run = async {
            let mut delay = Duration::from_secs(1);
            loop {
                let started = Instant::now();
                receive(&mut socket, &queue).await;
                if started.elapsed() >= Duration::from_secs(30) {
                    delay = Duration::from_secs(1);
                }
                loop {
                    sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(30));
                    match connect(&client).await {
                        Ok(next) => {
                            socket = next;
                            break;
                        }
                        Err(error) => tracing::warn!(%error, "Could not reconnect Slack socket"),
                    }
                }
            }
        };
        tokio::select! { _ = tx.closed() => {}, _ = run => {} }
    });
    Ok(())
}

async fn receive(socket: &mut Socket, queue: &mpsc::UnboundedSender<Value>) {
    while let Some(Ok(frame)) = socket.next().await {
        let bytes = match frame {
            Message::Text(text) => text.into(),
            Message::Binary(bytes) => bytes,
            Message::Close(_) => break,
            // Tungstenite queues the pong when reading a ping.
            Message::Ping(_) => {
                if socket.flush().await.is_err() {
                    break;
                }
                continue;
            }
            _ => continue,
        };
        let Ok(envelope) = serde_json::from_slice::<Value>(&bytes) else {
            continue;
        };
        if let Some(id) = field(&envelope, "envelope_id") {
            let ack = json!({"envelope_id":id}).to_string();
            if socket.send(Message::Text(ack.into())).await.is_err() {
                break;
            }
        }
        if field(&envelope, "type") == Some("disconnect") {
            break;
        }
        if matches!(field(&envelope, "type"), Some("events_api" | "interactive"))
            && queue.send(envelope).is_err()
        {
            break;
        }
    }
}
