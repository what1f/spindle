use super::*;

impl SpindleGateway {
    pub(super) async fn request_approval(
        &self,
        active: &mut ActiveSession,
        spec: ApprovalCardSpec,
        waiter: Option<oneshot::Sender<ApprovalDecision>>,
    ) -> SpindleResult<()> {
        let session = &active.session;
        let ApprovalCardSpec {
            approval_id,
            title,
            summary,
            details,
            options,
            ..
        } = spec.clone();
        let card = self
            .transport(&session.thread.platform)?
            .post_approval_card(&session.thread, spec)
            .await;
        let message_id = match card {
            Ok(id) => {
                self.record_outbound(&session.thread, &id).await?;
                Some(id)
            }
            // A runtime approval can also be answered from its event, without an IM card.
            Err(err) if waiter.is_some() => return Err(err),
            Err(_) => None,
        };
        self.store
            .create_approval(ApprovalRecord {
                id: approval_id.clone(),
                session_id: session.id.clone(),
                title: title.clone(),
                summary: summary.clone(),
                options: options.clone(),
                status: ApprovalStatus::Pending,
                selected_option_id: None,
                resolved_by: None,
                im_message_id: message_id.clone(),
                created_at: Utc::now(),
                resolved_at: None,
            })
            .await?;
        let payload = json!({"approval_id":approval_id,"title":title,"summary":summary,"details":details,"options":options,"im_message_id":message_id});
        self.store
            .append_context(NewContextEntry {
                session_id: session.id.clone(),
                kind: ContextEntryKind::ApprovalRequest,
                actor: worker(session),
                text: summary,
                mentions: vec![],
                im_message_id: message_id,
                metadata: payload.clone(),
            })
            .await?;
        if let Some(waiter) = waiter {
            active.hook_approvals.insert(approval_id.clone(), waiter);
        }
        active.approvals.insert(approval_id, options);
        self.set_state(&mut active.session, SessionState::Blocked)
            .await?;
        self.emit(&active.session.id, EventKind::ApprovalRequested, payload)
            .await?;
        self.notify_watchers(
            &active.session,
            EventKind::ApprovalRequested,
            self.messages().approval_title,
        )
        .await;
        Ok(())
    }

    pub async fn approve(self: &Arc<Self>, req: ApproveRequest) -> SpindleResult<()> {
        let record = self
            .store
            .get_approval(&req.approval_id)
            .await?
            .ok_or_else(resolved_or_missing)?;
        self.approve_for(&record.session_id, req).await
    }

    pub(crate) async fn approve_for(
        &self,
        session_id: &SessionId,
        req: ApproveRequest,
    ) -> SpindleResult<()> {
        let live = self
            .live(session_id)
            .await
            .ok_or_else(resolved_or_missing)?;
        // A button action can arrive while the card is still being saved.
        let mut active = live.lock().await;
        if active.exited {
            return Err(resolved_or_missing());
        }
        self.resolve_pending(&mut active, req, false).await
    }

    pub(super) async fn resolve_pending(
        &self,
        active: &mut ActiveSession,
        req: ApproveRequest,
        stopping: bool,
    ) -> SpindleResult<()> {
        let options = active
            .approvals
            .get(&req.approval_id)
            .ok_or_else(resolved_or_missing)?;
        let resolution = if req.cancelled {
            self.messages().cancelled.to_owned()
        } else {
            options
                .iter()
                .find(|option| option.option_id == req.option_id)
                .ok_or_else(|| SpindleError::InvalidInput("Unknown approval option".into()))?
                .label
                .clone()
        };
        let decision = ApprovalDecision {
            option_id: req.option_id,
            cancelled: req.cancelled,
            resolved_by: req.resolved_by.unwrap_or_else(host),
        };
        let record = self
            .store
            .resolve_approval(&req.approval_id, &decision)
            .await?
            .ok_or_else(resolved_or_missing)?;
        active.approvals.remove(&record.id);
        let waiter = active.hook_approvals.remove(&record.id);
        let delivery = if waiter.is_some() || stopping {
            Ok(())
        } else {
            active
                .handle
                .resolve_approval(&record.id, decision.clone())
                .await
        };
        let update = match &record.im_message_id {
            Some(id) => {
                self.transport(&active.session.thread.platform)?
                    .update_approval_card(&active.session.thread, id, &record.title, &resolution)
                    .await
            }
            None => Ok(()),
        };
        let payload = json!({"approval_id":record.id, "option_id":decision.option_id, "cancelled":decision.cancelled,
            "resolved_by":decision.resolved_by});
        self.store
            .append_context(NewContextEntry {
                session_id: record.session_id.clone(),
                kind: ContextEntryKind::ApprovalResolution,
                actor: decision.resolved_by.clone(),
                text: resolution,
                mentions: vec![],
                im_message_id: record.im_message_id,
                metadata: payload.clone(),
            })
            .await?;
        if !stopping
            && delivery.is_ok()
            && active.approvals.is_empty()
            && active.session.state == SessionState::Blocked
        {
            self.set_state(
                &mut active.session,
                if active.turn.is_some() {
                    SessionState::Working
                } else {
                    SessionState::Idle
                },
            )
            .await?;
        }
        self.emit(&record.session_id, EventKind::ApprovalResolved, payload)
            .await?;
        if let Err(err) = delivery {
            self.fail_turn(active).await?;
            return Err(err);
        }
        if let Some(waiter) = waiter {
            let _ = waiter.send(decision);
        }
        update
    }
}

fn resolved_or_missing() -> SpindleError {
    SpindleError::Conflict("Approval already resolved or not found".into())
}

impl SpindleGateway {
    pub async fn handle_hook_interact(
        self: &Arc<Self>,
        session_id: &SessionId,
        req: RuntimeInteractRequest,
    ) -> SpindleResult<RuntimeInteractResponse> {
        match req {
            RuntimeInteractRequest::AskUser {
                title,
                prompt,
                options,
                multi_select,
                allow_free_text,
                placeholder,
            } => {
                let answer = self
                    .ask_user(AskUserRequest {
                        session_id: session_id.clone(),
                        title,
                        prompt,
                        options,
                        multi_select,
                        allow_free_text,
                        placeholder,
                        timeout_secs: None,
                    })
                    .await?;
                Ok(RuntimeInteractResponse::AskUser { answer })
            }
            RuntimeInteractRequest::Approval {
                title,
                summary,
                details,
                mut options,
            } => {
                let (tx, rx) = oneshot::channel();
                {
                    let live = self.require_live(session_id).await?;
                    let mut active = live.lock().await;
                    if active.exited {
                        return Err(SpindleError::Conflict(
                            self.messages().interaction_closed.into(),
                        ));
                    }
                    let copy = self.config().copy;
                    if options.is_empty() {
                        options = terminal::default_terminal_approval_options();
                        for option in &mut options {
                            let label = match option.option_id.as_str() {
                                "allow" => {
                                    copy.allow_label.as_deref().unwrap_or(self.messages().allow)
                                }
                                "reject" => copy
                                    .reject_label
                                    .as_deref()
                                    .unwrap_or(self.messages().reject),
                                _ => continue,
                            };
                            option.label = label.into();
                        }
                    }
                    let id = ApprovalId::new();
                    let title = title
                        .or_else(|| copy.approval_title.clone())
                        .unwrap_or_else(|| self.messages().approval_title.into());
                    self.request_approval(
                        &mut active,
                        ApprovalCardSpec {
                            session_id: session_id.clone(),
                            approval_id: id,
                            title,
                            summary,
                            details,
                            options,
                        },
                        Some(tx),
                    )
                    .await?;
                }
                let decision = rx.await.map_err(|_| {
                    SpindleError::Conflict(self.messages().interaction_closed.into())
                })?;
                Ok(RuntimeInteractResponse::Approval { decision })
            }
        }
    }
}
