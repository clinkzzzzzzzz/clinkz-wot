use super::*;

// Broker. The session driver owns protocol progress, pending acknowledgements
// and physical filters. A Source owns one logical receiver, never the session.
pub struct Broker<S> {
    pub session: Arc<S>,
    pub principal: Name,
    filters: Mutex<Map<Filter>>,
    next: std::sync::atomic::AtomicU64,
    max_filters: usize,
    max_receivers: usize,
}

impl<S> Broker<S> {
    pub fn new(session: Arc<S>, principal: Name, max_filters: usize, max_receivers: usize) -> Self {
        Self {
            session,
            principal,
            filters: Mutex::new(Map::new()),
            next: std::sync::atomic::AtomicU64::new(1),
            max_filters,
            max_receivers,
        }
    }
}

struct Filter {
    subscription_id: u64,
    receivers: BTreeMap<u64, Membership>,
    state: FilterState,
}

struct Membership {
    registration: u64,
    // The driver delivers only to members present at receipt. Waiting for
    // the next item never consumes a previous receiver's backlog.
    inbox: Arc<Mutex<Inbox>>,
}

#[derive(Default)]
struct Inbox {
    ready: Option<Outcome<Delivery>>,
    reader: Option<std::task::Waker>,
}

enum FilterState {
    Subscribing,
    Active,
    Unsubscribing,
}

struct Listen<S> {
    broker: Arc<Broker<S>>,
    qos: u8,
}

impl<S: Send + Sync + 'static> ClientBinding for Broker<S> {
    fn compile(self: Arc<Self>, offer: &Offer<'_>) -> Result<Option<Selection>> {
        use Operation::*;
        if !matches!(
            scheme(offer.primary, offer.base_scheme),
            Some("mqtt" | "mqtts")
        ) || !matches!(
            offer.primary.key.op,
            ObserveProperty | SubscribeEvent | ObserveAllProperties | SubscribeAllEvents
        ) {
            return Ok(None);
        }
        // This mapping delivers one-way messages. It cannot implement
        // Event dataResponse without a second, correlated return channel.
        let requires_reply = |item: &description::Interaction| {
            matches!(
                item.kind,
                description::Affordance::Event {
                    data_response: Some(_),
                    ..
                }
            )
        };
        if offer
            .interface
            .interaction(&offer.primary.key)
            .is_some_and(requires_reply)
            || (offer.primary.key.op == SubscribeAllEvents
                && offer.interface.events.values().any(requires_reply))
        {
            return Ok(None);
        }
        let qos = parse_qos(&offer.primary.form.terms)?;
        let mut controls = BTreeMap::new();
        for (&op, choices) in offer.controls {
            let Some(index) = choices
                .iter()
                .position(|p| p.form.href == offer.primary.form.href)
            else {
                return Ok(None);
            };
            controls.insert(op, index);
        }
        Ok(Some(Selection {
            method: Arc::new(Listen {
                broker: self.clone(),
                qos,
            }),
            controls,
        }))
    }
}

fn parse_qos(terms: &Map<Value>) -> Result<u8> {
    todo!("interpret mqv:qos under the active context")
}

impl<S: Send + Sync + 'static> ClientMethod for Listen<S> {
    fn check_instance(
        &self,
        td: &ThingDescription,
        primary: &PreparedForm,
        controls: &BTreeMap<Operation, Arc<PreparedForm>>,
    ) -> Result<()> {
        todo!("verify endpoint, session identity and subscription options")
    }

    fn start(&self, call: Exchange, request: Request) -> BoxFuture<'_, Outcome<Started>> {
        Box::pin(async move {
            let peer = Peer {
                principal: self.broker.principal.clone(),
                endpoint: call.target()?,
            };
            let grant = call.authorize(&peer)?;
            let (source, acknowledgement) = self
                .broker
                .subscribe(&call, request, peer, grant, self.qos)
                .await?;
            Ok(Started::Subscribed {
                acknowledgement,
                source: Box::new(source),
            })
        })
    }
}

struct Receiver<S> {
    broker: Arc<Broker<S>>,
    filter: Name,
    receiver: u64,
    inbox: Arc<Mutex<Inbox>>,
}

impl<S> Broker<S> {
    async fn subscribe(
        self: &Arc<Self>,
        call: &Exchange,
        request: Request,
        peer: Peer,
        grant: Grant,
        qos: u8,
    ) -> Outcome<(Receiver<S>, Reply)> {
        let filter = self.filter_key(request, peer, grant, qos)?;
        let receiver = self.unique_id()?;
        let inbox = Arc::new(Mutex::new(Inbox::default()));
        {
            let mut groups = self.filters.lock().unwrap();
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
            group.receivers.insert(
                receiver,
                Membership {
                    registration: call.activity.registration(),
                    inbox: inbox.clone(),
                },
            );
        }
        // Install the RAII owner before the first await. Cancellation during
        // setup removes exactly this receiver, including before SUBACK.
        let handle = Receiver {
            broker: self.clone(),
            filter,
            receiver,
            inbox,
        };
        call.activity.check()?;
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
    async fn established(&self, handle: &Receiver<S>, call: &Exchange) -> Outcome<Reply> {
        todo!("await the session's per-filter SUBACK or an already active membership")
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
            (FilterState::Subscribing, true) => group.state = FilterState::Active,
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

    fn wake_driver(&self) {
        todo!("wake the session task to process removals")
    }
}

impl<S> Drop for Receiver<S> {
    fn drop(&mut self) {
        self.broker.detach(&self.filter, self.receiver);
    }
}

impl<S: Send + Sync + 'static> Source for Receiver<S> {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>> {
        Box::pin(std::future::poll_fn(|cx| {
            let mut inbox = self.inbox.lock().unwrap();
            if let Some(item) = inbox.ready.take() {
                return std::task::Poll::Ready(item.map(Some));
            }
            inbox.reader = Some(cx.waker().clone());
            std::task::Poll::Pending
        }))
    }
    fn stop(
        self: Box<Self>,
        control: Option<Exchange>,
        input: Option<Value>,
    ) -> BoxFuture<'static, Outcome<()>> {
        Box::pin(async move {
            if let Some(call) = control {
                call.authorize(&Peer {
                    principal: self.broker.principal.clone(),
                    endpoint: call.target()?,
                })?;
            }
            self.broker.detach(&self.filter, self.receiver);
            todo!("resolve local detach or await the last membership's UNSUBACK")
        })
    }
}
impl<S: Send + Sync + 'static> Driver for Broker<S> {
    fn start(self: Arc<Self>, executor: &dyn Executor) -> Result<()> {
        if self.max_receivers == 0 {
            return Err(Failure::Capacity);
        }
        executor.spawn(Box::pin(async move {
            let session = &self.session;
            todo!("drive the SDK, correlate acknowledgements by subscription ID and signal completion on exit")
        }))
    }

    fn revoke(&self, registration: u64) {
        let mut revoked = vec![];
        {
            let mut filters = self.filters.lock().unwrap();
            for group in filters.values_mut() {
                group.receivers.retain(|_, member| {
                    if member.registration != registration {
                        return true;
                    }
                    revoked.push(member.inbox.clone());
                    false
                });
                if group.receivers.is_empty() {
                    group.state = FilterState::Unsubscribing;
                }
            }
        }
        for inbox in revoked {
            let mut slot = inbox.lock().unwrap();
            slot.ready = Some(Err(Failure::Retired.into()));
            let reader = slot.reader.take();
            drop(slot);
            if let Some(waker) = reader {
                waker.wake();
            }
        }
        self.wake_driver();
    }

    fn close(&self) {
        todo!("stop joining new filters and wake the session to drain")
    }
    fn join(&self) -> BoxFuture<'_, Result<()>> {
        todo!("wait for session exit")
    }
}
