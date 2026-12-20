use crate::{
    client::Client,
    components::{BLUE, GRAY, embed},
};
use async_trait::async_trait;
use spindle_core::{SpindleResult, StreamCardHandle, StreamTurn};
use std::{borrow::Cow, sync::Arc, time::Duration};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until},
};

const INTERVAL: Duration = Duration::from_millis(400);

// Keep the latest output visible while streaming. The final edit carries the full Markdown.
fn preview(text: &str) -> Cow<'_, str> {
    let mut units = 0;
    for (offset, ch) in text.char_indices().rev() {
        units += ch.len_utf16();
        if units > 4096 || (units == 4096 && offset > 0) {
            return Cow::Owned(format!("…{}", &text[offset + ch.len_utf8()..]));
        }
    }
    Cow::Borrowed(text)
}

struct State {
    next_update: Instant,
    scheduled: bool,
    pending: Option<String>,
    finishing: bool,
    finished: bool,
}

struct Stream {
    client: Arc<Client>,
    channel: String,
    message: String,
    title: String,
    state: Mutex<State>,
}

struct Handle(Arc<Stream>);

pub(crate) async fn start(
    client: Arc<Client>,
    channel: &str,
    title: &str,
    markdown: &str,
) -> SpindleResult<Box<dyn StreamCardHandle>> {
    let message = client
        .send(channel, embed(title, &preview(markdown), BLUE), &[])
        .await?;
    Ok(Box::new(Handle(Arc::new(Stream {
        client,
        channel: channel.into(),
        message,
        title: title.into(),
        state: Mutex::new(State {
            next_update: Instant::now(),
            scheduled: false,
            pending: None,
            finishing: false,
            finished: false,
        }),
    }))))
}

impl Stream {
    async fn flush(&self, state: &mut State) -> SpindleResult<()> {
        if let Some(text) = state.pending.take() {
            self.client
                .patch(
                    &self.channel,
                    &self.message,
                    embed(&self.title, &preview(&text), BLUE),
                )
                .await?;
            state.next_update = Instant::now() + INTERVAL;
        }
        Ok(())
    }
}

#[async_trait]
impl StreamCardHandle for Handle {
    fn message_id(&self) -> &str {
        &self.0.message
    }

    async fn update(&self, turn: &StreamTurn) -> SpindleResult<()> {
        let markdown = turn.to_flat_markdown(true);
        let mut state = self.0.state.lock().await;
        if state.finishing {
            return Ok(());
        }
        state.pending = Some(markdown);
        if state.scheduled {
            return Ok(());
        }
        let deadline = state.next_update;
        if deadline <= Instant::now() {
            return self.0.flush(&mut state).await;
        }
        state.scheduled = true;
        let stream = self.0.clone();
        tokio::spawn(async move {
            sleep_until(deadline).await;
            let mut state = stream.state.lock().await;
            state.scheduled = false;
            if let Err(error) = stream.flush(&mut state).await {
                tracing::warn!(%error, "Could not update Discord stream");
            }
        });
        Ok(())
    }

    async fn finish(&self, title: &str, turn: &StreamTurn, status_tag: &str) -> SpindleResult<()> {
        let mut state = self.0.state.lock().await;
        if state.finished {
            return Ok(());
        }
        state.finishing = true;
        state.pending = None;
        let markdown = turn.to_flat_markdown(false);
        let color = match status_tag {
            "done" | "completed" | "success" => 0x57f287,
            "failed" | "error" => 0xed4245,
            _ => GRAY,
        };
        self.0
            .client
            .patch(
                &self.0.channel,
                &self.0.message,
                embed(title, &markdown, color),
            )
            .await?;
        state.finished = true;
        Ok(())
    }
}
