use super::*;

impl SpindleGateway {
    pub(super) async fn request_approval(
        &self,
        active: &mut ActiveSession,
        approval_id: ApprovalId,
        title: String,
        summary: String,
        options: Vec<ApprovalOption>,
    ) -> SpindleResult<()> {
        self.set_state(&mut active.session, SessionState::Blocked)
            .await?;
        let session = &active.session;
        let spec = ApprovalCardSpec {
            session_id: session.id.clone(),
            approval_id: approval_id.clone(),
            title: title.clone(),
            summary: summary.clone(),
            details: None,
            options: options.clone(),
        };
        let card = self.im.post_approval_card(&session.thread, spec).await;
        let message_id = card.as_ref().ok().cloned();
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
        let payload = json!({"approval_id":approval_id,"title":title,"summary":summary,"options":options,"im_message_id":message_id});
        active.approvals.insert(approval_id.clone(), options);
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
        self.emit(&session.id, EventKind::ApprovalRequested, payload)
            .await?;
        self.record_outbound(&session.thread, &card?).await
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
        let options = active
            .approvals
            .get(&req.approval_id)
            .ok_or_else(resolved_or_missing)?;
        let resolution = if req.cancelled {
            crate::copy::text().cancelled.to_owned()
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
        let delivery = active
            .handle
            .resolve_approval(&record.id, decision.clone())
            .await;
        let update = match &record.im_message_id {
            Some(id) => {
                self.im
                    .update_approval_card(id, &record.title, &resolution)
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
                actor: decision.resolved_by,
                text: resolution,
                mentions: vec![],
                im_message_id: record.im_message_id,
                metadata: payload.clone(),
            })
            .await?;
        if delivery.is_ok() && active.approvals.is_empty() {
            self.set_state(&mut active.session, SessionState::Working)
                .await?;
        }
        self.emit(&record.session_id, EventKind::ApprovalResolved, payload)
            .await?;
        if let Err(err) = delivery {
            self.fail_turn(&mut active).await?;
            return Err(err);
        }
        update
    }
}

fn resolved_or_missing() -> SpindleError {
    SpindleError::Conflict("Approval already resolved or not found".into())
}
