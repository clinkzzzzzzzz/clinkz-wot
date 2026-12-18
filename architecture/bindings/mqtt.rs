use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, Waker};

// Only the managed task owns the native SDK after startup. Compiled mappings
// and logical receivers can retain session metadata after the task has exited.
pub struct Broker<S> {
    sdk: Option<S>,
    session: Arc<Session>,
    task: Option<Box<dyn Task>>,
}

#[derive(Default)]
struct Progress {
    driver: Option<Waker>,
    starter: Option<Waker>,
    readiness: Option<Result<()>>,
}

struct Session {
    progress: Mutex<Progress>,
    closing: AtomicBool,
    interests: Correlation<ReceiverId>,
    principal: Name,
    filters: Mutex<Map<Filter>>,
    next: std::sync::atomic::AtomicU64,
    max_filters: usize,
    max_receivers: usize,
}

impl<S> Broker<S> {
    pub fn new(sdk: S, principal: Name, max_filters: usize, max_receivers: usize) -> Self {
        let session = Arc::new(Session {
            progress: Mutex::default(),
            closing: AtomicBool::new(false),
            interests: Correlation::new(|instance, primary, control| {
                let start = primary.form.index;
                let stop = control.form.index;
                let endpoints = instance.td.endpoints();
                endpoints[start].href == endpoints[stop].href
                    && instance.variables.get(&start) == instance.variables.get(&stop)
            }),
            principal,
            filters: Mutex::new(Map::new()),
            next: std::sync::atomic::AtomicU64::new(1),
            max_filters,
            max_receivers,
        });
        Self {
            sdk: Some(sdk),
            session,
            task: None,
        }
    }
}

#[expect(dead_code, reason = "the protocol SDK supplies these events")]
enum Packet {
    Ready(Result<()>),
    Confirmation {
        filter: Name,
        subscription: u64,
        subscribed: bool,
    },
    Message {
        filter: Name,
        subscription: u64,
        occurrence: Occurrence,
        peer: Peer,
    },
}

struct Filter {
    subscription_id: u64,
    receivers: BTreeMap<u64, Membership>,
    state: FilterState,
}

struct Membership {
    // The driver delivers only to members present at receipt. Waiting for
    // the next item never consumes a previous receiver's backlog.
    inbox: Arc<Mutex<Inbox>>,
}

#[derive(Default)]
struct Inbox {
    retired: bool,
    established: bool,
    ready: Option<Outcome<Delivery>>,
    reader: Option<std::task::Waker>,
}

enum FilterState {
    Subscribing,
    Active,
    Unsubscribing,
}

struct Listen {
    broker: Arc<Session>,
    qos: u8,
}

struct ReceiverId {
    filter: Name,
    receiver: u64,
    peer: Peer,
}

impl ClientBinding for Session {
    fn compile(
        self: Arc<Self>,
        interface: &Interface,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ClientMapping>>> {
        use Operation::*;
        if !matches!(
            path.key.op.primary(),
            ObserveProperty | SubscribeEvent | ObserveAllProperties | SubscribeAllEvents
        ) {
            return Ok(None);
        }
        // A one-way topic cannot transport event handshakes or replies.
        let needs_handshake = |item: &description::Interaction| match &item.kind {
            description::Affordance::Event {
                subscription,
                data_response,
                cancellation,
                ..
            } => subscription.is_some() || data_response.is_some() || cancellation.is_some(),
            _ => false,
        };
        if interface
            .interaction(&path.key)
            .is_some_and(needs_handshake)
            || (path.key.op.primary() == SubscribeAllEvents
                && interface.events.values().any(needs_handshake))
        {
            return Ok(None);
        }
        Ok(Some(self))
    }
}

impl ClientMapping for Session {
    fn bind(
        self: Arc<Self>,
        instance: &Instance,
        path: &PreparedForm,
    ) -> Result<Option<ClientRoute>> {
        if !matches!(scheme(instance, path), Some("mqtt" | "mqtts"))
            || instance
                .principal
                .as_ref()
                .is_some_and(|p| p != &self.principal)
            || !self.serves(instance, path)?
        {
            return Ok(None);
        }
        let domain = self.interests.domain();
        if path.key.op.is_control() {
            return Ok(Some(ClientRoute::Control(self, domain)));
        }
        let qos = parse_qos(&instance.td.endpoint(&path.form).terms)?;
        Ok(Some(ClientRoute::Start(
            Arc::new(Listen { broker: self, qos }),
            Some(domain),
        )))
    }
}

fn parse_qos(terms: &Map<Value>) -> Result<u8> {
    todo!("interpret mqv:qos under the active context")
}

impl ClientMethod for Listen {
    fn start(&self, call: Exchange, request: Request) -> BoxFuture<'_, Outcome<Started>> {
        Box::pin(async move {
            let peer = Peer {
                principal: self.broker.principal.clone(),
                endpoint: call.target()?,
            };
            let grant = call.authorize(&peer)?;
            let (source, acknowledgement) = self
                .broker
                .subscribe(&call, request, peer.clone(), grant, self.qos)
                .await?;
            Ok(Started::Subscribed {
                acknowledgement,
                reference: Some(self.broker.interests.capture(ReceiverId {
                    filter: source.filter.clone(),
                    receiver: source.receiver,
                    peer,
                })),
                source: Box::new(source),
            })
        })
    }
}

struct Receiver {
    broker: Arc<Session>,
    filter: Name,
    receiver: u64,
    watch: Option<Watch>,
    inbox: Arc<Mutex<Inbox>>,
}

impl Session {
    fn serves(&self, instance: &Instance, path: &PreparedForm) -> Result<bool> {
        todo!("verify broker, credential association, routing and compatible subscription options")
    }
    async fn subscribe(
        self: &Arc<Self>,
        call: &Exchange,
        request: Request,
        peer: Peer,
        grant: Grant,
        qos: u8,
    ) -> Outcome<(Receiver, Reply)> {
        let filter = self.filter_key(request, peer, grant, qos)?;
        let receiver = self.unique_id()?;
        let inbox = Arc::new(Mutex::new(Inbox::default()));
        {
            let mut groups = self.filters.lock().unwrap();
            if self.closing.load(Ordering::Acquire) {
                return Err(Failure::Retired.into());
            }
            if groups.len() >= self.max_filters && !groups.contains_key(&filter) {
                return Err(Failure::Capacity.into());
            }
            let group = groups.entry(filter.clone()).or_insert_with(|| Filter {
                subscription_id: receiver,
                receivers: BTreeMap::new(),
                state: FilterState::Subscribing,
            });
            if matches!(group.state, FilterState::Unsubscribing) {
                return Err(Failure::Conflict.into());
            }
            if group.receivers.len() >= self.max_receivers {
                return Err(Failure::Capacity.into());
            }
            inbox.lock().unwrap().established = matches!(group.state, FilterState::Active);
            group.receivers.insert(
                receiver,
                Membership {
                    inbox: inbox.clone(),
                },
            );
        }
        // Install the RAII owner before the first await. Cancellation during
        // setup removes exactly this receiver, including before SUBACK.
        let mut handle = Receiver {
            watch: None,
            broker: self.clone(),
            filter,
            receiver,
            inbox,
        };
        let session = Arc::downgrade(self);
        let address = handle.filter.clone();
        let inbox = handle.inbox.clone();
        handle.watch = Some(call.owner.on_retire(move || {
            if let Some(session) = session.upgrade() {
                session.detach(&address, receiver);
            }
            let mut slot = inbox.lock().unwrap();
            slot.retired = true;
            slot.ready = None;
            let reader = slot.reader.take();
            drop(slot);
            if let Some(waker) = reader {
                waker.wake();
            }
        })?);
        call.owner.check()?;
        self.wake_driver();
        let acknowledgement = self.established(&handle, call).await?;
        Ok((handle, acknowledgement))
    }

    fn unique_id(&self) -> Result<u64> {
        use std::sync::atomic::Ordering::Relaxed;
        self.next
            .fetch_update(Relaxed, Relaxed, |n| n.checked_add(1))
            .map_err(|_| Failure::Capacity)
    }
    fn filter_key(&self, request: Request, peer: Peer, grant: Grant, qos: u8) -> Result<Name> {
        todo!("combine filter, authorized scope, QoS and delivery options")
    }
    async fn established(&self, handle: &Receiver, call: &Exchange) -> Outcome<Reply> {
        std::future::poll_fn(|cx| {
            let mut slot = handle.inbox.lock().unwrap();
            if slot.retired {
                return Poll::Ready(Err(Failure::Retired));
            }
            if slot.established {
                return Poll::Ready(Ok(()));
            }
            slot.reader = Some(cx.waker().clone());
            Poll::Pending
        })
        .await?;
        call.owner.check()?;
        Ok(Reply {
            branch: Branch::Primary,
            value: None,
        })
    }

    fn detach(&self, filter: &str, receiver: u64) {
        let mut filters = self.filters.lock().unwrap();
        let Some(group) = filters.get_mut(filter) else {
            return;
        };
        if group.receivers.remove(&receiver).is_some() && group.receivers.is_empty() {
            group.state = FilterState::Unsubscribing;
            drop(filters);
            self.wake_driver();
        }
    }

    /// A late acknowledgement cannot activate or remove a successor.
    /// The SDK adapter correlates packet IDs with the original subscription.
    pub fn confirmed(&self, filter: &str, subscription: u64, subscribed: bool) {
        let mut groups = self.filters.lock().unwrap();
        let Some(group) = groups.get_mut(filter) else {
            return;
        };
        if group.subscription_id != subscription {
            return;
        }
        match (&group.state, subscribed) {
            (FilterState::Subscribing, true) => {
                group.state = FilterState::Active;
                let receivers: Vec<_> = group.receivers.values().map(|m| m.inbox.clone()).collect();
                drop(groups);
                for receiver in receivers {
                    let mut slot = receiver.lock().unwrap();
                    slot.established = true;
                    let reader = slot.reader.take();
                    drop(slot);
                    if let Some(reader) = reader {
                        reader.wake();
                    }
                }
            }
            (FilterState::Unsubscribing, false) => {
                groups.remove(filter);
            }
            _ => {}
        }
    }

    /// Called on native receipt before crossing any deferred delivery queue.
    /// The SDK must supply a trustworthy subscription identity for this mapping.
    pub fn receive(&self, filter: &str, subscription: u64, occurrence: Occurrence, peer: Peer) {
        let recipients: Vec<_> = {
            let groups = self.filters.lock().unwrap();
            let Some(group) = groups.get(filter) else {
                return;
            };
            if group.subscription_id != subscription {
                return;
            }
            group.receivers.values().map(|m| m.inbox.clone()).collect()
        };
        for inbox in recipients {
            let mut slot = inbox.lock().unwrap();
            if slot.retired {
                continue;
            }
            slot.ready = Some(if slot.ready.is_some() {
                Err(Failure::DeliveryGap.into())
            } else {
                Ok(Delivery {
                    peer: peer.clone(),
                    occurrence: occurrence.clone(),
                    respond: None,
                })
            });
            let reader = slot.reader.take();
            drop(slot);
            if let Some(waker) = reader {
                waker.wake();
            }
        }
    }

    async fn ready(&self) -> Result<()> {
        std::future::poll_fn(|cx| {
            let mut progress = self.progress.lock().unwrap();
            if let Some(result) = progress.readiness {
                return Poll::Ready(result);
            }
            progress.starter = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }

    fn signal_start(&self, result: Result<()>) {
        let mut progress = self.progress.lock().unwrap();
        progress.readiness.get_or_insert(result);
        let starter = progress.starter.take();
        drop(progress);
        if let Some(starter) = starter {
            starter.wake();
        }
    }

    async fn drive<S: Send>(&self, mut sdk: S) {
        while let Some(packet) = std::future::poll_fn(|cx| {
            self.progress.lock().unwrap().driver = Some(cx.waker().clone());
            self.poll_sdk(&mut sdk, cx, self.closing.load(Ordering::Acquire))
        })
        .await
        {
            match packet {
                Packet::Ready(result) => self.signal_start(result),
                Packet::Confirmation {
                    filter,
                    subscription,
                    subscribed,
                } => self.confirmed(&filter, subscription, subscribed),
                Packet::Message {
                    filter,
                    subscription,
                    occurrence,
                    peer,
                } => self.receive(&filter, subscription, occurrence, peer),
            }
        }
        self.progress.lock().unwrap().driver = None;
        self.signal_start(Err(Failure::Transport));
    }

    fn poll_sdk<S>(
        &self,
        sdk: &mut S,
        cx: &mut std::task::Context<'_>,
        closing: bool,
    ) -> Poll<Option<Packet>> {
        todo!(
            "translate SDK events, service filters, resolve failures and drain on close before returning None"
        )
    }

    fn wake_driver(&self) {
        let driver = self.progress.lock().unwrap().driver.take();
        if let Some(driver) = driver {
            driver.wake();
        }
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.broker.detach(&self.filter, self.receiver);
    }
}

impl Source for Receiver {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>> {
        Box::pin(std::future::poll_fn(|cx| {
            let mut inbox = self.inbox.lock().unwrap();
            if inbox.retired {
                return std::task::Poll::Ready(Err(Failure::Retired.into()));
            }
            if let Some(item) = inbox.ready.take() {
                return std::task::Poll::Ready(item.map(Some));
            }
            inbox.reader = Some(cx.waker().clone());
            std::task::Poll::Pending
        }))
    }
}

impl Control for Session {
    fn run(
        &self,
        call: Exchange,
        reference: Continuation,
        input: Option<Value>,
    ) -> BoxFuture<'_, Outcome<Controlled>> {
        Box::pin(async move {
            let original = self.interests.recover(reference)?;
            // The original membership fixes the physical target even when
            // the starting Form expanded URI variables at invocation time.
            if input.is_some() {
                return Err(Failure::Unsupported.into());
            }
            call.authorize(&original.peer)?;
            self.detach(&original.filter, original.receiver);
            Ok(Controlled::Stopped) // local detach, the session owns UNSUBACK
        })
    }
}

// The binding capability is private. Only the supervisor can publish it.
impl<S: Send + Sync + 'static> Facility for Broker<S> {
    fn start(&mut self, executor: Arc<dyn Executor>) -> BoxFuture<'_, Result<Capabilities>> {
        Box::pin(async move {
            if self.session.max_receivers == 0 || self.session.max_filters == 0 {
                return Err(Failure::Capacity);
            }
            let sdk = self.sdk.take().ok_or(Failure::Conflict)?;
            let session = self.session.clone();
            self.task = Some(executor.spawn(Box::pin(async move {
                session.drive(sdk).await;
            }))?);
            self.session.ready().await?;
            Ok(Capabilities {
                client: Some(self.session.clone()),
                server: None,
            })
        })
    }
    fn close(&self) {
        if self.task.is_some() {
            self.session.closing.store(true, Ordering::Release);
            self.session.wake_driver();
        }
    }
    fn join(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if let Some(task) = &mut self.task {
                task.join().await?;
            }
            self.task = None;
            Ok(())
        })
    }
}
