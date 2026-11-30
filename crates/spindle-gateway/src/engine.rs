mod approvals;
mod requests;
mod turns;

use chrono::Utc;
use serde_json::{Value, json};
use spindle_core::*;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{Mutex, OnceCell, RwLock, broadcast, mpsc};

pub use requests::*;

struct ActiveSession {
    session: SessionRecord,
    handle: Arc<dyn AgentSessionHandle>,
    turn: Option<Turn>,
    queued: VecDeque<String>,
    approvals: HashMap<ApprovalId, Vec<ApprovalOption>>,
    exited: bool,
}

struct Turn {
    card: Box<dyn StreamCardHandle>,
    markdown: String,
    tools: VecDeque<(String, String)>,
}

type LiveSession = Arc<Mutex<ActiveSession>>;

pub struct SpindleGateway {
    active: RwLock<HashMap<SessionId, LiveSession>>,
    bot: OnceCell<BotIdentity>,
    inbound: OnceCell<()>,
    dedicated_group: Mutex<()>,
    publish: Mutex<()>,
    store: Arc<dyn SpindleStore>,
    runtime: Arc<dyn AgentRuntime>,
    im: Arc<dyn ImTransport>,
    config: GatewayConfig,
    events_tx: broadcast::Sender<SpindleEvent>,
}

impl SpindleGateway {
    pub fn new(
        store: Arc<dyn SpindleStore>,
        runtime: Arc<dyn AgentRuntime>,
        im: Arc<dyn ImTransport>,
        config: GatewayConfig,
    ) -> Arc<Self> {
        let (events_tx, _) = broadcast::channel(1024);
        Arc::new(Self {
            store,
            runtime,
            im,
            config,
            events_tx,
            active: RwLock::default(),
            bot: OnceCell::new(),
            inbound: OnceCell::new(),
            dedicated_group: Mutex::new(()),
            publish: Mutex::new(()),
        })
    }

    pub fn subscribe_events(&self) -> broadcast::Receiver<SpindleEvent> {
        self.events_tx.subscribe()
    }

    pub fn store(&self) -> &Arc<dyn SpindleStore> {
        &self.store
    }

    pub fn runtime(&self) -> &Arc<dyn AgentRuntime> {
        &self.runtime
    }

    pub fn im(&self) -> &Arc<dyn ImTransport> {
        &self.im
    }

    pub fn config(&self) -> &GatewayConfig {
        &self.config
    }

    async fn bot(&self) -> SpindleResult<&BotIdentity> {
        self.bot.get_or_try_init(|| self.im.bot_identity()).await
    }

    pub async fn start(self: &Arc<Self>) -> SpindleResult<()> {
        self.bot().await?;
        self.inbound
            .get_or_try_init(|| async {
                let (tx, mut rx) = mpsc::unbounded_channel();
                self.im.start_inbound(tx).await?;
                let gateway = Arc::downgrade(self);
                tokio::spawn(async move {
                    while let Some(event) = rx.recv().await {
                        let Some(gateway) = gateway.upgrade() else {
                            break;
                        };
                        if gateway.receive(event).await.is_err() {
                            tracing::warn!("Could not process an incoming message");
                        }
                    }
                });
                Ok(())
            })
            .await
            .copied()
    }

    async fn receive(self: &Arc<Self>, event: InboundImEvent) -> SpindleResult<()> {
        match event {
            InboundImEvent::ThreadMessage {
                platform,
                chat_id,
                root_message_id,
                thread_id,
                message_id,
                sender,
                text,
                mentions,
            } => {
                if sender.id == self.bot().await?.bot_id {
                    return Ok(());
                }
                let mut session = self
                    .store
                    .find_session_by_thread(platform, &chat_id, &root_message_id)
                    .await?;
                if session.is_none()
                    && let Some(thread) = thread_id.filter(|id| id != &root_message_id)
                {
                    session = self
                        .store
                        .find_session_by_thread(platform, &chat_id, &thread)
                        .await?;
                }
                let Some(session) = session else {
                    return Ok(());
                };
                let live = self.live(&session.id).await;
                let mut active = match &live {
                    Some(live) => Some(live.lock().await),
                    None => None,
                };
                // The outbound sender records its message ID before releasing this session lock.
                if self
                    .store
                    .is_outbound_message_id(platform, &message_id)
                    .await?
                {
                    return Ok(());
                }
                let notify = mentions.iter().any(|m| !is_worker(&session, m));
                let entry = self
                    .message(&session, sender, text, mentions, message_id, notify)
                    .await?;
                if let Some(active) = active.as_deref_mut() {
                    self.trigger(active, &entry).await?;
                }
                Ok(())
            }
            InboundImEvent::ApprovalAction {
                platform,
                session_id,
                approval_id,
                option_id,
                operator,
            } => {
                if platform != self.im.platform() {
                    return Ok(());
                }
                self.approve_for(
                    &session_id,
                    ApproveRequest {
                        approval_id,
                        option_id,
                        cancelled: false,
                        resolved_by: Some(operator),
                    },
                )
                .await
            }
        }
    }

    async fn create_thread(&self, req: &SpawnRequest, id: &SessionId) -> SpindleResult<ThreadRef> {
        let platform = self.im.platform();
        let owner = match &req.target {
            ThreadTarget::DirectUser { owner_open_id, .. } => Some(owner_open_id),
            ThreadTarget::Group { .. } => None,
        };
        // Concurrent spawns for a direct user must see the first newly created group.
        let _guard = if owner.is_some() {
            Some(self.dedicated_group.lock().await)
        } else {
            None
        };
        let existing_topic_group_id = match owner {
            Some(owner) => self.store.get_dedicated_group(platform, owner).await?,
            None => None,
        };
        let thread = self
            .im
            .create_thread(CreateThreadRequest {
                session_id: id.clone(),
                target: req.target.clone(),
                existing_topic_group_id,
                title: req.title.clone(),
                subtitle: None,
                initial_prompt: req.prompt.clone(),
            })
            .await?;
        if let Some(owner) = owner {
            self.store
                .set_dedicated_group(platform, owner, &thread.chat_id)
                .await?;
        }
        self.record_outbound(&thread, &thread.root_message_id)
            .await?;
        if let Some(id) = &thread.p2p_entry_message_id {
            self.record_outbound(&thread, id).await?;
        }
        Ok(thread)
    }

    pub async fn spawn_session(
        self: &Arc<Self>,
        mut req: SpawnRequest,
    ) -> SpindleResult<SessionRecord> {
        let bot = self.bot().await?;
        let id = SessionId::new();
        req.prompt = req.prompt.filter(|p| !p.trim().is_empty());
        let thread = self.create_thread(&req, &id).await?;
        let args = if req.command.is_none() && req.args.is_empty() {
            self.config.default_agent_args.clone()
        } else {
            req.args
        };
        let command = req
            .command
            .unwrap_or_else(|| self.config.default_agent_command.clone());
        let spec = SpawnAgentSpec {
            session_id: id.clone(),
            command: command.clone(),
            args,
            cwd: req.cwd.clone(),
            env: req.env,
            model: req.model.or_else(|| self.config.default_model.clone()),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = self.runtime.spawn(spec, tx).await?;
        let now = Utc::now();
        let session = SessionRecord {
            id: id.clone(),
            title: req.title,
            runtime_kind: self.runtime.kind().into(),
            agent_command: command,
            cwd: req.cwd,
            state: SessionState::Idle,
            thread,
            worker_bot_id: bot.bot_id.clone(),
            worker_bot_name: bot.bot_name.clone(),
            watch_events: req.watch_events,
            metadata: req.metadata,
            created_at: now,
            updated_at: now,
        };
        if let Err(error) = self.store.create_session(session.clone()).await {
            let _ = handle.close().await;
            return Err(error);
        }
        let live = Arc::new(Mutex::new(ActiveSession {
            session,
            handle: Arc::from(handle),
            turn: None,
            queued: VecDeque::new(),
            approvals: HashMap::new(),
            exited: false,
        }));
        let mut active = live.lock().await;
        self.active.write().await.insert(id.clone(), live.clone());
        self.drive_agent_events(live.clone(), rx);
        self.emit(
            &id,
            EventKind::SessionCreated,
            json!({"session": active.session}),
        )
        .await?;
        if let Some(prompt) = req.prompt {
            let session = &active.session;
            self.message(
                session,
                req.initiated_by.unwrap_or_else(host),
                prompt.clone(),
                vec![],
                session.thread.root_message_id.clone(),
                false,
            )
            .await?;
            self.start_turn(&mut active, prompt).await?;
        }
        Ok(active.session.clone())
    }

    async fn live(&self, id: &SessionId) -> Option<LiveSession> {
        self.active.read().await.get(id).cloned()
    }

    async fn require_session(&self, id: &SessionId) -> SpindleResult<SessionRecord> {
        self.get_session(id)
            .await?
            .ok_or_else(|| SpindleError::NotFound("Session not found".into()))
    }

    async fn record_outbound(&self, thread: &ThreadRef, id: &str) -> SpindleResult<()> {
        self.store
            .record_outbound_message_id(thread.platform, id)
            .await
    }

    async fn emit(&self, id: &SessionId, kind: EventKind, payload: Value) -> SpindleResult<()> {
        // Keep broadcast order identical to the sequence assigned by the store.
        let _publishing = self.publish.lock().await;
        let event = self.store.append_event(id, kind, payload).await?;
        let _ = self.events_tx.send(event);
        Ok(())
    }

    async fn set_state(
        &self,
        session: &mut SessionRecord,
        state: SessionState,
    ) -> SpindleResult<()> {
        let from = session.state;
        if from != state {
            self.store.update_session_state(&session.id, state).await?;
            session.state = state;
            session.updated_at = Utc::now();
            self.emit(
                &session.id,
                EventKind::StateChanged,
                json!({"from":from,"to":state,"state":state}),
            )
            .await?;
        }
        Ok(())
    }

    async fn message(
        &self,
        session: &SessionRecord,
        actor: Actor,
        text: String,
        mentions: Vec<Mention>,
        message_id: String,
        notify: bool,
    ) -> SpindleResult<ContextEntry> {
        let entry = self
            .store
            .append_context(NewContextEntry {
                session_id: session.id.clone(),
                kind: ContextEntryKind::Message,
                actor,
                text,
                mentions,
                im_message_id: Some(message_id),
                metadata: Value::Null,
            })
            .await?;
        let payload = json!({"entry_id":entry.id, "actor":entry.actor, "text":entry.text,
            "mentions":entry.mentions, "im_message_id":entry.im_message_id});
        self.emit(&session.id, EventKind::MessagePosted, payload.clone())
            .await?;
        if notify {
            self.emit(&session.id, EventKind::Mentioned, payload)
                .await?;
        }
        Ok(entry)
    }

    pub async fn post_message(self: &Arc<Self>, req: PostRequest) -> SpindleResult<ContextEntry> {
        let live = self.live(&req.session_id).await;
        let mut active = match &live {
            Some(live) => Some(live.lock().await),
            None => None,
        };
        let session = self.require_session(&req.session_id).await?;
        if session.state == SessionState::Closed {
            return Err(SpindleError::Conflict("Session is closed".into()));
        }
        let sender = req.sender.unwrap_or_else(host);
        let mut mentions = req.mentions;
        if req.mention_worker && !mentions.iter().any(|m| is_worker(&session, m)) {
            mentions.push(Mention {
                id: session.worker_bot_id.clone(),
                name: session.worker_bot_name.clone(),
                is_worker: true,
            });
        }
        if active.as_ref().is_none_or(|a| a.exited)
            && mentions.iter().any(|m| is_worker(&session, m))
        {
            return Err(SpindleError::Conflict("Worker is offline".into()));
        }
        let id = self
            .im
            .post_in_thread(
                &session.thread,
                OutboundMessage {
                    text: req.text.clone(),
                    mentions: mentions.clone(),
                    author_label: Some(sender.name.clone()),
                },
            )
            .await?;
        self.record_outbound(&session.thread, &id).await?;
        let notify = mentions.iter().any(|m| !is_worker(&session, m));
        let entry = self
            .message(&session, sender, req.text, mentions, id, notify)
            .await?;
        if let Some(active) = active.as_deref_mut() {
            self.trigger(active, &entry).await?;
        }
        Ok(entry)
    }

    async fn trigger(
        self: &Arc<Self>,
        active: &mut ActiveSession,
        entry: &ContextEntry,
    ) -> SpindleResult<()> {
        if !active.exited
            && active.session.state != SessionState::Closed
            && entry.mentions.iter().any(|m| is_worker(&active.session, m))
        {
            if active.turn.is_some() {
                active.queued.push_back(entry.text.clone());
            } else {
                self.start_turn(active, entry.text.clone()).await?;
            }
        }
        Ok(())
    }

    pub async fn get_context(&self, query: ContextQuery) -> SpindleResult<Vec<ContextEntry>> {
        self.store
            .list_context(&query.session_id, query.after_entry_id, query.limit)
            .await
    }

    pub async fn query_events(&self, query: EventQuery) -> SpindleResult<Vec<SpindleEvent>> {
        self.store.query_events(query).await
    }

    pub async fn list_sessions(&self, include_closed: bool) -> SpindleResult<Vec<SessionRecord>> {
        self.store.list_sessions(include_closed).await
    }

    pub async fn get_session(&self, id: &SessionId) -> SpindleResult<Option<SessionRecord>> {
        self.store.get_session(id).await
    }

    pub async fn close_session(self: &Arc<Self>, req: CloseRequest) -> SpindleResult<()> {
        let live = self.live(&req.session_id).await;
        let mut active = match &live {
            Some(live) => Some(live.lock().await),
            None => None,
        };
        let mut stored = self.require_session(&req.session_id).await?;
        if stored.state == SessionState::Closed {
            return Ok(());
        }
        let session = if let Some(active) = active.as_deref_mut() {
            if !active.exited {
                active.handle.close().await?;
            }
            active.exited = true;
            active.queued.clear();
            if let Some(turn) = active.turn.take() {
                let _ = turn
                    .card
                    .finish(&active.session.title, &turn.markdown, "closed")
                    .await;
            }
            &mut active.session
        } else {
            &mut stored
        };
        self.set_state(session, SessionState::Closed).await?;
        self.active.write().await.remove(&req.session_id);
        let body = req.summary.as_deref().unwrap_or(crate::copy::text().closed);
        let note = self
            .im
            .post_status_note(&session.thread, &session.title, body)
            .await;
        if let Ok(id) = &note {
            self.record_outbound(&session.thread, id).await?;
        }
        self.emit(
            &session.id,
            EventKind::SessionClosed,
            json!({"summary":req.summary}),
        )
        .await?;
        note.map(|_| ())
    }
}

fn is_worker(session: &SessionRecord, mention: &Mention) -> bool {
    mention.is_worker || mention.id == session.worker_bot_id
}

fn host() -> Actor {
    Actor {
        kind: ActorKind::HostBot,
        id: "host".into(),
        name: "Host".into(),
    }
}

fn worker(session: &SessionRecord) -> Actor {
    Actor {
        kind: ActorKind::WorkerAgent,
        id: session.worker_bot_id.clone(),
        name: session.worker_bot_name.clone(),
    }
}
