use crate::{blocks::Card, client::SlackClient, copy::Copy};
use async_trait::async_trait;
use spindle_core::{SpindleResult, StreamCardHandle, StreamTurn, ThreadRef};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until},
};

#[derive(Default)]
struct State {
    last_edit: Option<Instant>,
    pending: Option<String>,
    finished: bool,
}

#[derive(Clone)]
pub(crate) struct Stream {
    client: Arc<SlackClient>,
    channel: Arc<str>,
    ts: Arc<str>,
    title: Arc<str>,
    state: Arc<Mutex<State>>,
}

impl Stream {
    pub async fn start(
        client: Arc<SlackClient>,
        thread: &ThreadRef,
        title: &str,
        body: &str,
    ) -> SpindleResult<Self> {
        let ts = client.reply(thread, Card::new(title, body)).await?;
        Ok(Self {
            client,
            channel: thread.chat_id.as_str().into(),
            title: title.into(),
            ts: ts.into(),
            state: Arc::default(),
        })
    }

    async fn edit(&self, state: &mut State, markdown: &str) -> SpindleResult<()> {
        self.client
            .update(&self.channel, &self.ts, Card::new(&self.title, markdown))
            .await?;
        state.last_edit = Some(Instant::now());
        Ok(())
    }
}

#[async_trait]
impl StreamCardHandle for Stream {
    fn message_id(&self) -> &str {
        &self.ts
    }

    async fn update(&self, turn: &StreamTurn) -> SpindleResult<()> {
        let markdown = turn.to_flat_markdown(true);
        let mut state = self.state.lock().await;
        if state.finished {
            return Ok(());
        }
        if let Some(pending) = &mut state.pending {
            *pending = markdown;
            return Ok(());
        }
        let deadline = state.last_edit.map(|t| t + Duration::from_millis(400));
        if let Some(deadline) = deadline.filter(|t| *t > Instant::now()) {
            state.pending = Some(markdown);
            let stream = self.clone();
            tokio::spawn(async move {
                sleep_until(deadline).await;
                let mut state = stream.state.lock().await;
                if let Some(body) = state.pending.take()
                    && let Err(error) = stream.edit(&mut state, &body).await
                {
                    tracing::warn!(%error, "Could not update Slack message");
                }
            });
            return Ok(());
        }
        self.edit(&mut state, &markdown).await
    }

    async fn finish(&self, title: &str, turn: &StreamTurn, status_tag: &str) -> SpindleResult<()> {
        let mut state = self.state.lock().await;
        state.pending = None;
        let markdown = turn.to_flat_markdown(false);
        let mut card = Card::new(title, &markdown);
        card.status(Copy::new(&self.client.config.copy).status(status_tag));
        self.client.update(&self.channel, &self.ts, card).await?;
        state.finished = true;
        Ok(())
    }
}
