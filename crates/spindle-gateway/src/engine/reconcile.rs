use super::*;

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ReconcileReport {
    pub reattached: usize,
    pub closed: usize,
}

impl SpindleGateway {
    /// Restore surviving terminals before the daemon accepts new work.
    pub async fn reconcile_on_startup(self: &Arc<Self>) -> SpindleResult<ReconcileReport> {
        let _guard = self.recovery.lock().await;
        let mut report = ReconcileReport::default();
        for mut session in self.store.list_sessions(false).await? {
            if self.live(&session.id).await.is_some() {
                continue;
            }
            self.store.cancel_pending_approvals(&session.id).await?;
            if self.is_local_node(&session.node_id)
                && session.runtime_kind != "acp"
                && let Some(reference) = &session.runtime_ref
                && let Some(runtime) = self.runtimes.get(&session.runtime_kind)
            {
                let spec = SpawnAgentSpec {
                    session_id: session.id.clone(),
                    command: session.agent_command.clone(),
                    args: vec![],
                    cwd: session.cwd.clone(),
                    env: Default::default(),
                    model: None,
                    attach_ref: Some(reference.clone()),
                    preserve_on_close: !session.owned_runtime,
                    enable_hooks: false,
                    hook_endpoint: None,
                };
                let (tx, rx) = mpsc::unbounded_channel();
                if let Ok(handle) = runtime.spawn(spec, tx).await {
                    if matches!(session.state, SessionState::Working | SessionState::Blocked) {
                        self.set_state(&mut session, SessionState::Idle).await?;
                    }
                    let id = session.id.clone();
                    let live = ActiveSession::new_live(session, handle);
                    self.active.write().await.insert(id, live.clone());
                    self.drive_agent_events(live, rx);
                    report.reattached += 1;
                    continue;
                }
            }
            self.set_state(&mut session, SessionState::Closed).await?;
            self.emit(
                &session.id,
                EventKind::SessionClosed,
                json!({"reason": "daemon_restarted"}),
            )
            .await?;
            report.closed += 1;
        }
        Ok(report)
    }
}
