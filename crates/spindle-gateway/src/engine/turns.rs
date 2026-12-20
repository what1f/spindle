use super::*;

impl SpindleGateway {
    pub async fn cancel_turn(self: &Arc<Self>, session_id: &SessionId) -> SpindleResult<()> {
        let live = self.require_live(session_id).await?;
        let mut active = live.lock().await;
        self.cancel_active_turn(&mut active).await
    }

    pub(super) async fn cancel_active_turn(&self, active: &mut ActiveSession) -> SpindleResult<()> {
        if active.exited {
            return Err(SpindleError::Conflict(
                self.messages().interaction_closed.into(),
            ));
        }
        active.handle.cancel_turn().await?;
        active.queued.clear();
        let mut result = Ok(());
        if let Some(mut turn) = active.turn.take() {
            active.discard_cancelled_updates = true;
            turn.finalize_thinking();
            result = turn
                .card
                .finish(&active.session.title, &turn.snapshot(), "cancelled")
                .await;
        }
        for approval_id in active.approvals.keys().cloned().collect::<Vec<_>>() {
            let req = ApproveRequest {
                approval_id,
                option_id: String::new(),
                cancelled: true,
                resolved_by: None,
            };
            result = result.and(self.resolve_pending(active, req, true).await);
        }
        active.approvals.clear();
        active.hook_approvals.clear();
        result = result.and(self.cancel_questions(active).await);
        if matches!(
            active.session.state,
            SessionState::Working | SessionState::Blocked
        ) {
            self.set_state(&mut active.session, SessionState::Idle)
                .await?;
        }
        self.emit(&active.session.id, EventKind::TurnCancelled, json!({}))
            .await?;
        result
    }

    pub(super) async fn start_turn(
        self: &Arc<Self>,
        active: &mut ActiveSession,
        prompt: String,
    ) -> SpindleResult<()> {
        active.discard_cancelled_updates = false;
        let session = &mut active.session;
        let im = self.transport(&session.thread.platform)?;
        self.set_state(session, SessionState::Working).await?;
        let card = match im
            .start_stream_card(&session.thread, &session.title, "")
            .await
        {
            Ok(card) => card,
            Err(err) => {
                self.fail_turn(active).await?;
                return Err(err);
            }
        };
        let outbound = self
            .record_outbound(&session.thread, card.message_id())
            .await;
        active.turn = Some(Turn::new(card));
        if let Err(err) = outbound {
            self.fail_turn(active).await?;
            return Err(err);
        }

        if let Err(err) = active.handle.prompt(&prompt).await {
            self.fail_turn(active).await?;
            return Err(err);
        }
        Ok(())
    }

    pub(super) fn drive_agent_events(
        self: &Arc<Self>,
        live: LiveSession,
        mut rx: mpsc::UnboundedReceiver<AgentEvent>,
    ) {
        let gateway = Arc::downgrade(self);
        let live = Arc::downgrade(&live);
        tokio::spawn(async move {
            loop {
                let event = rx.recv().await.unwrap_or(AgentEvent::Exited { code: None });
                let exited = matches!(event, AgentEvent::Exited { .. });
                let (Some(gateway), Some(live)) = (gateway.upgrade(), live.upgrade()) else {
                    break;
                };
                let mut active = live.lock().await;
                if active.exited {
                    break;
                }
                if gateway.agent_event(&mut active, event).await.is_err() {
                    tracing::warn!(session_id = %active.session.id, "Could not process a worker update");
                }
                if exited {
                    gateway.active.write().await.remove(&active.session.id);
                    break;
                }
            }
        });
    }

    async fn agent_event(
        self: &Arc<Self>,
        active: &mut ActiveSession,
        event: AgentEvent,
    ) -> SpindleResult<()> {
        if active.discard_cancelled_updates && !matches!(event, AgentEvent::Exited { .. }) {
            // ACP accepts the replacement prompt only after it replies to the old one.
            if active.session.runtime_kind == "acp"
                && matches!(
                    event,
                    AgentEvent::TurnCompleted { .. } | AgentEvent::Error { .. }
                )
            {
                active.discard_cancelled_updates = false;
                self.start_queued(active).await;
            }
            return Ok(());
        }
        let session = &active.session;
        match event {
            AgentEvent::ThoughtDelta { text } => {
                if !text.is_empty()
                    && let Some(turn) = &mut active.turn
                {
                    turn.push_thought(&text);
                    turn.render().await?;
                }
            }
            AgentEvent::TextDelta { text } => {
                if !text.is_empty()
                    && let Some(turn) = &mut active.turn
                {
                    turn.push_text(&text);
                    turn.render().await?;
                }
            }
            AgentEvent::ToolCall {
                tool_call_id,
                title,
                kind,
                status,
                detail,
                summary,
            } => {
                if status == "completed" || status == "failed" {
                    self.store.append_context(NewContextEntry {
                        session_id: session.id.clone(), kind: ContextEntryKind::ToolCall,
                        actor: worker(session), text: summary.clone().or_else(|| detail.clone()).unwrap_or_else(|| title.clone()),
                        mentions: vec![], im_message_id: None, metadata: json!({"tool_call_id":tool_call_id, "title":title, "kind":kind, "status":status})
                    }).await?;
                }
                if let Some(turn) = &mut active.turn {
                    turn.upsert_tool(tool_call_id, title, kind, &status, detail, summary);
                    turn.render().await?;
                }
            }
            AgentEvent::ApprovalRequested {
                approval_id,
                title,
                summary,
                options,
            } => {
                self.request_approval(
                    active,
                    ApprovalCardSpec {
                        session_id: session.id.clone(),
                        approval_id,
                        title,
                        summary,
                        details: None,
                        options,
                    },
                    None,
                )
                .await?;
            }
            AgentEvent::TurnCompleted {
                stop_reason,
                final_text,
            } => {
                // Hooks have their own request lifecycle and may still be waiting for a click.
                active
                    .approvals
                    .retain(|id, _| active.hook_approvals.contains_key(id));
                let mut turn = active.turn.take();
                let mut text = final_text;
                if let Some(turn) = &mut turn {
                    turn.finalize_thinking();
                    let streamed = turn.answer_markdown();
                    if text.is_empty() {
                        text = streamed;
                    } else if streamed.is_empty() {
                        turn.push_text(&text);
                    }
                }
                let display = match turn {
                    Some(turn) => turn
                        .card
                        .finish(&session.title, &turn.snapshot(), "done")
                        .await
                        .map(|_| turn.card.message_id().to_owned()),
                    None => {
                        self.transport(&session.thread.platform)?
                            .post_in_thread(
                                &session.thread,
                                OutboundMessage {
                                    text: text.clone(),
                                    mentions: vec![],
                                    author_label: None,
                                    attachments: vec![],
                                },
                            )
                            .await
                    }
                };
                if let Ok(id) = &display {
                    self.record_outbound(&session.thread, id).await?;
                }
                let payload = json!({"stop_reason":stop_reason, "final_text":text});
                self.store
                    .append_context(NewContextEntry {
                        session_id: session.id.clone(),
                        kind: ContextEntryKind::Message,
                        actor: worker(session),
                        text,
                        mentions: vec![],
                        im_message_id: display.as_ref().ok().cloned(),
                        metadata: json!({"stop_reason":stop_reason}),
                    })
                    .await?;
                self.set_state(&mut active.session, SessionState::Done)
                    .await?;
                self.emit(&active.session.id, EventKind::TurnCompleted, payload)
                    .await?;
                self.notify_watchers(
                    &active.session,
                    EventKind::TurnCompleted,
                    self.messages().done,
                )
                .await;
                self.start_queued(active).await;
                display?;
            }
            AgentEvent::Error { .. } => {
                if active.session.state != SessionState::Failed {
                    self.fail_turn(active).await?;
                }
                self.start_queued(active).await;
            }
            AgentEvent::Exited { code } => {
                active.exited = true;
                if code != Some(0) {
                    if active.session.state != SessionState::Failed {
                        self.fail_turn(active).await?;
                    }
                } else {
                    if let Some(mut turn) = active.turn.take() {
                        turn.finalize_thinking();
                        let _ = turn
                            .card
                            .finish(&session.title, &turn.snapshot(), "closed")
                            .await;
                    }
                    self.set_state(&mut active.session, SessionState::Closed)
                        .await?;
                    self.emit(
                        &active.session.id,
                        EventKind::SessionClosed,
                        json!({"code":code}),
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    async fn start_queued(self: &Arc<Self>, active: &mut ActiveSession) {
        while let Some(prompt) = active.queued.pop_front() {
            if self.start_turn(active, prompt).await.is_ok() {
                break;
            }
            tracing::warn!(session_id = %active.session.id, "Could not start a queued turn");
        }
    }

    pub(super) async fn fail_turn(&self, active: &mut ActiveSession) -> SpindleResult<()> {
        let session = &mut active.session;
        let message = self.messages().failed;
        let display = match active.turn.take() {
            Some(mut turn) => {
                turn.finalize_thinking();
                if turn.answer_markdown().is_empty() {
                    turn.push_text(message);
                }
                turn.card
                    .finish(&session.title, &turn.snapshot(), "failed")
                    .await
            }
            None => self.post_status_note(session, message).await,
        };
        active.approvals.clear();
        active.hook_approvals.clear();
        self.set_state(session, SessionState::Failed).await?;
        self.emit(
            &session.id,
            EventKind::SessionFailed,
            json!({"message":message}),
        )
        .await?;
        self.notify_watchers(session, EventKind::SessionFailed, message)
            .await;
        display
    }
}

impl Turn {
    fn new(card: Box<dyn StreamCardHandle>) -> Self {
        Self {
            card,
            segments: Vec::new(),
            next_segment: 0,
            thinking_started: HashMap::new(),
            tool_started: HashMap::new(),
        }
    }

    fn next_id(&mut self, prefix: &str) -> String {
        self.next_segment += 1;
        format!("seg_{prefix}_{}", self.next_segment)
    }

    pub(super) fn finalize_thinking(&mut self) {
        if let Some(StreamSegment::Thinking {
            id,
            elapsed_ms,
            done,
            ..
        }) = self.segments.last_mut()
            && !*done
        {
            *done = true;
            if let Some(started) = self.thinking_started.remove(id) {
                *elapsed_ms = Some(started.elapsed().as_millis() as u64);
            }
        }
    }

    fn push_thought(&mut self, delta: &str) {
        if let Some(StreamSegment::Thinking {
            text, done: false, ..
        }) = self.segments.last_mut()
        {
            text.push_str(delta);
            return;
        }
        let id = self.next_id("t");
        self.thinking_started
            .insert(id.clone(), tokio::time::Instant::now());
        self.segments.push(StreamSegment::Thinking {
            id,
            text: delta.into(),
            elapsed_ms: None,
            done: false,
        });
    }

    fn push_text(&mut self, delta: &str) {
        self.finalize_thinking();
        if let Some(StreamSegment::Markdown { text, .. }) = self.segments.last_mut() {
            text.push_str(delta);
            return;
        }
        let id = self.next_id("m");
        self.segments.push(StreamSegment::Markdown {
            id,
            text: delta.into(),
        });
    }

    fn upsert_tool(
        &mut self,
        tool_call_id: String,
        title: String,
        kind: Option<String>,
        status: &str,
        detail: Option<String>,
        summary: Option<String>,
    ) {
        self.finalize_thinking();
        let parsed_status = match status {
            "completed" | "success" | "succeeded" => ToolStepStatus::Completed,
            "failed" | "error" => ToolStepStatus::Failed,
            _ => ToolStepStatus::Running,
        };
        let now = tokio::time::Instant::now();
        let started = *self.tool_started.entry(tool_call_id.clone()).or_insert(now);
        let elapsed_ms = if parsed_status == ToolStepStatus::Running {
            None
        } else {
            self.tool_started.remove(&tool_call_id);
            Some(started.elapsed().as_millis() as u64)
        };
        let output = if parsed_status == ToolStepStatus::Failed {
            summary.filter(|s| Some(s.as_str()) != detail.as_deref() && !s.trim().is_empty())
        } else {
            None
        };

        for segment in self.segments.iter_mut().rev() {
            if let StreamSegment::Tools { steps, .. } = segment
                && let Some(existing) = steps.iter_mut().find(|step| step.id == tool_call_id)
            {
                if !title.is_empty() {
                    existing.title = title;
                }
                if kind.is_some() {
                    existing.kind = kind;
                }
                existing.status = parsed_status;
                if detail.is_some() {
                    existing.detail = detail;
                }
                if output.is_some() {
                    existing.output = output;
                }
                if elapsed_ms.is_some() {
                    existing.elapsed_ms = elapsed_ms;
                }
                return;
            }
        }

        let step = StreamToolStep {
            id: tool_call_id,
            title,
            kind,
            status: parsed_status,
            detail,
            output,
            elapsed_ms,
        };
        if let Some(StreamSegment::Tools { steps, .. }) = self.segments.last_mut() {
            steps.push(step);
            return;
        }
        let id = self.next_id("u");
        self.segments.push(StreamSegment::Tools {
            id,
            steps: vec![step],
        });
    }

    fn answer_markdown(&self) -> String {
        StreamTurn {
            segments: self.segments.clone(),
        }
        .answer_markdown()
    }

    pub(super) fn snapshot(&self) -> StreamTurn {
        StreamTurn {
            segments: self.segments.clone(),
        }
    }

    async fn render(&self) -> SpindleResult<()> {
        self.card.update(&self.snapshot()).await
    }
}
