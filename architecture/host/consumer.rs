use super::binding::*;
use super::preparation::{BoundControl, Method, PreparedConsumer};
use super::runtime::{Exchange, Preparation, Purpose, Registration};
use super::*;

pub struct Consumer {
    pub(crate) preparation: Arc<Preparation>,
    pub(crate) bindings: Vec<Arc<dyn ClientBinding>>,
}

pub struct ConsumedThing {
    methods: BTreeMap<Key, Method>,
    owner: Arc<Registration>,
}

impl Consumer {
    pub fn consume(&self, td: ThingDescription) -> Result<ConsumedThing> {
        self.prepare(&td)?.attach(td)
    }
}

impl PreparedConsumer {
    pub fn attach(&self, instance: impl Into<Instance>) -> Result<ConsumedThing> {
        let mut instance = instance.into();
        let methods = self.select(&mut instance)?;
        let owner = self.deployment.register(instance)?;
        owner.activate()?;
        Ok(ConsumedThing { methods, owner })
    }
}

pub enum Response {
    Finished(Reply),
    Accepted {
        acknowledgement: Reply,
        invocation: Option<Invocation>,
    },
    Subscribed {
        acknowledgement: Reply,
        subscription: Subscription,
    },
}

impl ConsumedThing {
    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }

    pub async fn read(&self, property: Name, options: Options) -> Outcome<Reply> {
        self.finite(Request::Read(property), options).await
    }

    pub async fn write(&self, property: Name, value: Value, options: Options) -> Outcome<Reply> {
        self.finite(Request::Write(property, value), options).await
    }

    async fn finite(&self, request: Request, options: Options) -> Outcome<Reply> {
        match self.execute(request, options).await? {
            Response::Finished(reply) => Ok(reply),
            _ => unreachable!("a binding returned continuing work for a finite operation"),
        }
    }

    pub async fn execute(&self, request: Request, options: Options) -> Outcome<Response> {
        let method = self
            .methods
            .get(&request.key())
            .ok_or(Failure::Unsupported)?;
        let call = Exchange::new(&self.owner, method.primary.clone(), options)?;
        method
            .primary
            .validate_request(self.description().interface(), &request)?;
        let started = method.client.start(call, request).await?;
        let control = |op| method.controls.get(&op).cloned();
        Ok(match started {
            Started::Finished(reply) => Response::Finished(reply),
            Started::Accepted {
                acknowledgement,
                reference,
            } => Response::Accepted {
                acknowledgement,
                invocation: reference.map(|reference| Invocation {
                    owner: self.owner.clone(),
                    reference,
                    query: control(Operation::QueryAction),
                    cancel: control(Operation::CancelAction),
                }),
            },
            Started::Subscribed {
                acknowledgement,
                source,
                reference,
            } => Response::Subscribed {
                acknowledgement,
                subscription: Subscription {
                    owner: self.owner.clone(),
                    source,
                    path: method.primary.clone(),
                    stop: method.controls.values().next().cloned().map(|stop| {
                        (
                            stop,
                            reference.expect("a controlled subscription supplies its reference"),
                        )
                    }),
                },
            },
        })
    }

    pub fn revoke(&self) {
        self.owner.revoke();
    }
}

impl Drop for ConsumedThing {
    fn drop(&mut self) {
        self.revoke();
    }
}

/// Query and cancellation are independent. Dropping the handle relinquishes
/// control without implicitly instructing the remote Thing to cancel the job.
pub struct Invocation {
    owner: Arc<Registration>,
    reference: Continuation,
    query: Option<BoundControl>,
    cancel: Option<BoundControl>,
}

impl Invocation {
    pub fn can_query(&self) -> bool {
        self.query.is_some()
    }
    pub fn can_cancel(&self) -> bool {
        self.cancel.is_some()
    }

    async fn control(
        &self,
        control: Option<&BoundControl>,
        options: Options,
    ) -> Outcome<Controlled> {
        let route = control.ok_or(Failure::Unsupported)?;
        let call = Exchange::new(&self.owner, route.path.clone(), options)?;
        route.method.run(call, self.reference.clone(), None).await
    }
    pub async fn query(&self, options: Options) -> Outcome<Status> {
        match self.control(self.query.as_ref(), options).await? {
            Controlled::Status(status) => Ok(status),
            _ => unreachable!("query returns status"),
        }
    }
    pub async fn cancel(&self, options: Options) -> Outcome<Reply> {
        match self.control(self.cancel.as_ref(), options).await? {
            Controlled::Cancellation(reply) => Ok(reply),
            _ => unreachable!("cancel returns a reply"),
        }
    }
}

pub struct Subscription {
    owner: Arc<Registration>,
    source: Box<dyn Source>,
    path: Arc<PreparedForm>,
    stop: Option<(BoundControl, Continuation)>,
}

pub struct Notification {
    pub occurrence: Occurrence,
    pub reply: Option<EventReply>,
}

pub struct EventReply {
    owner: Arc<Registration>,
    path: Arc<PreparedForm>,
    member: Name,
    original: Box<dyn Respond>,
}

impl EventReply {
    pub async fn send(self, value: Value) -> Outcome<()> {
        self.owner.check()?;
        let interface = self.owner.description().interface();
        let event = interface
            .events
            .get(&self.member)
            .ok_or(Failure::InvalidData)?;
        let description::Affordance::Event {
            data_response: Some(schema),
            ..
        } = &event.kind
        else {
            return Err(Failure::Unsupported.into());
        };
        schema.check(data::Direction::ToThing, &value)?;
        let grant = self
            .owner
            .authorize(Purpose::Send, &self.path, self.original.destination())?;
        self.original.send(grant, value).await
    }
}

impl Subscription {
    pub async fn next(&mut self) -> Outcome<Option<Notification>> {
        self.owner.check()?;
        let Some(item) = self.source.next().await? else {
            return Ok(None);
        };
        let event = matches!(
            self.path.key.op,
            Operation::SubscribeEvent | Operation::SubscribeAllEvents
        );
        self.owner
            .description()
            .interface()
            .check_occurrence(event, &item.occurrence)?;
        self.owner
            .authorize(Purpose::Disclose, &self.path, &item.peer)?;
        let reply = item.respond.map(|original| EventReply {
            owner: self.owner.clone(),
            path: self.path.clone(),
            member: item.occurrence.member.clone(),
            original,
        });
        Ok(Some(Notification {
            occurrence: item.occurrence,
            reply,
        }))
    }

    /// Stop is consuming. Dropping the source detaches local interest even
    /// if validation fails, the remote operation fails or this future is dropped.
    pub async fn stop(self, input: Option<Value>, options: Options) -> Outcome<()> {
        if let Some((route, reference)) = self.stop {
            route
                .path
                .validate_stop(self.owner.description().interface(), input.as_ref())?;
            let call = Exchange::new(&self.owner, route.path, options)?;
            match route.method.run(call, reference, input).await? {
                Controlled::Stopped => (),
                _ => unreachable!("stop returns termination status"),
            }
        } else if input.is_some() {
            return Err(Failure::Unsupported.into());
        }
        drop(self.source);
        Ok(())
    }
}
