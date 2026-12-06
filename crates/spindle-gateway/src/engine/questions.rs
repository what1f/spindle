use super::*;
use std::time::Duration;

pub(super) struct PendingQuestion {
    title: String,
    message_id: Option<String>,
    options: Vec<QuestionOption>,
    multi_select: bool,
    allow_free_text: bool,
    waiter: oneshot::Sender<QuestionAnswer>,
}

impl SpindleGateway {
    pub async fn ask_user(self: &Arc<Self>, req: AskUserRequest) -> SpindleResult<QuestionAnswer> {
        let id = QuestionId::new();
        let session_id = req.session_id;
        let timeout = Duration::from_secs(req.timeout_secs.unwrap_or(300));
        let (tx, mut rx) = oneshot::channel();
        let closed = self.messages().inactive_question;
        {
            let live = self.require_live(&session_id).await?;
            let mut active = live.lock().await;
            if active.exited {
                return Err(SpindleError::Conflict(
                    self.messages().interaction_closed.into(),
                ));
            }
            let copy = self.config().copy;
            let title = req
                .title
                .or_else(|| copy.question_title.clone())
                .unwrap_or_else(|| self.messages().question_title.into());
            let allow_free_text = req.allow_free_text || req.options.is_empty();
            let spec = AskUserQuestionSpec {
                session_id: session_id.clone(),
                question_id: id.clone(),
                title: title.clone(),
                prompt: req.prompt,
                options: req.options,
                multi_select: req.multi_select,
                allow_free_text,
                placeholder: req.placeholder.or_else(|| copy.input_placeholder.clone()),
            };
            let mut payload = json!(spec);
            let pending_options = spec.options.clone();
            let prompt = spec.prompt.clone();
            let session = &active.session;
            let message_id = self
                .transport(&session.thread.platform)?
                .post_question_card(&session.thread, spec)
                .await?;
            self.record_outbound(&session.thread, &message_id).await?;
            payload["im_message_id"] = json!(message_id);
            self.store
                .append_context(NewContextEntry {
                    session_id: session_id.clone(),
                    kind: ContextEntryKind::Question,
                    actor: worker(session),
                    text: prompt,
                    mentions: vec![],
                    im_message_id: Some(message_id.clone()),
                    metadata: payload.clone(),
                })
                .await?;
            self.emit(&session_id, EventKind::QuestionAsked, payload)
                .await?;
            self.notify_watchers(
                &active.session,
                EventKind::QuestionAsked,
                self.messages().question_title,
            )
            .await;
            active.pending_questions.insert(
                id.clone(),
                PendingQuestion {
                    title,
                    message_id: Some(message_id),
                    options: pending_options,
                    multi_select: req.multi_select,
                    allow_free_text,
                    waiter: tx,
                },
            );
        }
        // Keep the expiry running even if the HTTP caller disconnects.
        let gateway = Arc::downgrade(self);
        tokio::spawn(async move {
            let result = match tokio::time::timeout(timeout, &mut rx).await {
                Ok(result) => result,
                Err(_) => {
                    if let Some(gateway) = gateway.upgrade()
                        && let Some(live) = gateway.live(&session_id).await
                    {
                        let mut active = live.lock().await;
                        if active.pending_questions.contains_key(&id) {
                            let answer = cancelled_answer(id);
                            return gateway
                                .finish_question(
                                    &mut active,
                                    answer,
                                    gateway.messages().expired.to_owned(),
                                )
                                .await;
                        }
                    }
                    // An answer claimed the question before the timer acquired the lock.
                    rx.await
                }
            };
            result.map_err(|_| SpindleError::Conflict(closed.into()))
        })
        .await
        .map_err(|err| SpindleError::Internal(err.to_string()))?
    }

    pub async fn answer_question(
        self: &Arc<Self>,
        session_id: &SessionId,
        req: AnswerQuestionRequest,
    ) -> SpindleResult<QuestionAnswer> {
        let live = self.require_live(session_id).await?;
        let mut active = live.lock().await;
        let pending = active
            .pending_questions
            .get(&req.question_id)
            .ok_or_else(|| SpindleError::Conflict(self.messages().inactive_question.into()))?;
        let mut labels = Vec::new();
        let mut ids = Vec::new();
        let mut free_text = None;
        if !req.cancelled {
            for id in req.selected_option_ids {
                let option = pending
                    .options
                    .iter()
                    .find(|opt| opt.id == id)
                    .ok_or_else(|| {
                        SpindleError::InvalidInput(self.messages().invalid_answer.into())
                    })?;
                if !ids.contains(&id) {
                    labels.push(option.label.clone());
                    ids.push(id);
                }
            }
            free_text = req.free_text.filter(|text| !text.trim().is_empty());
            if (!pending.multi_select && ids.len() > 1)
                || (free_text.is_some() && !pending.allow_free_text)
                || (ids.is_empty() && free_text.is_none())
            {
                return Err(SpindleError::InvalidInput(
                    self.messages().invalid_answer.into(),
                ));
            }
            labels.extend(free_text.iter().cloned());
        }
        let answer = QuestionAnswer {
            question_id: req.question_id,
            selected_option_ids: ids,
            free_text,
            cancelled: req.cancelled,
            answered_by: req.answered_by.unwrap_or_else(host),
        };
        let resolution = if answer.cancelled {
            self.messages().cancelled.to_owned()
        } else {
            labels.join("\n")
        };
        self.finish_question(&mut active, answer, resolution).await
    }

    pub(super) async fn cancel_questions(&self, active: &mut ActiveSession) -> SpindleResult<()> {
        let mut result = Ok(());
        for id in active.pending_questions.keys().cloned().collect::<Vec<_>>() {
            let answer = cancelled_answer(id);
            let resolved = self
                .finish_question(active, answer, self.messages().cancelled.to_owned())
                .await;
            result = result.and(resolved.map(|_| ()));
        }
        result
    }

    async fn finish_question(
        &self,
        active: &mut ActiveSession,
        answer: QuestionAnswer,
        resolution: String,
    ) -> SpindleResult<QuestionAnswer> {
        let session_id = &active.session.id;
        let pending = active
            .pending_questions
            .remove(&answer.question_id)
            .ok_or_else(|| SpindleError::Conflict(self.messages().inactive_question.into()))?;
        let payload = json!(answer);
        self.store
            .append_context(NewContextEntry {
                session_id: session_id.clone(),
                kind: ContextEntryKind::QuestionAnswer,
                actor: answer.answered_by.clone(),
                text: resolution.clone(),
                mentions: vec![],
                im_message_id: pending.message_id.clone(),
                metadata: payload.clone(),
            })
            .await?;
        self.emit(session_id, EventKind::QuestionAnswered, payload)
            .await?;
        let update = match pending.message_id {
            Some(id) => {
                self.transport(&active.session.thread.platform)?
                    .update_question_card(&active.session.thread, &id, &pending.title, &resolution)
                    .await
            }
            None => Ok(()),
        };
        let _ = pending.waiter.send(answer.clone());
        update?;
        Ok(answer)
    }
}

fn cancelled_answer(question_id: QuestionId) -> QuestionAnswer {
    QuestionAnswer {
        question_id,
        selected_option_ids: vec![],
        free_text: None,
        cancelled: true,
        answered_by: Actor {
            kind: ActorKind::System,
            id: "spindle".into(),
            name: "Spindle".into(),
        },
    }
}
