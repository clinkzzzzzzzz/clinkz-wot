use super::binding::*;
use super::preparation::PreparedConsumer;
use super::runtime::{Exchange, Preparation, Purpose, Registration};
use super::*;

pub struct Consumer {
    pub(crate) preparation: Arc<Preparation>,
    pub(crate) bindings: Vec<Arc<dyn ClientBinding>>,
}

pub struct ConsumedThing {
    definition: Arc<PreparedConsumer>,
    owner: Arc<Registration>,
}

impl Consumer {
    pub fn consume(&self, td: ThingDescription) -> Result<ConsumedThing> {
        self.prepare(&td)?.attach(td)
    }
}

impl PreparedConsumer {
    pub fn attach(self: &Arc<Self>, td: ThingDescription) -> Result<ConsumedThing> {
        if !Arc::ptr_eq(&self.interface, &td.interface)
            || self.base_scheme.as_deref() != td.identity().base_scheme()
        {
            return Err(Failure::Conflict);
        }
        for method in self.methods.values() {
            method
                .client
                .check_instance(&td, &method.primary, &method.controls)?;
        }
        let owner = self.deployment.register(td)?;
        owner.activate()?;
        Ok(ConsumedThing {
            definition: self.clone(),
            owner,
        })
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
        &self.owner.td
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
            .definition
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
                action,
            } => Response::Accepted {
                acknowledgement,
                invocation: action.map(|action| Invocation {
                    owner: self.owner.clone(),
                    action,
                    query: control(Operation::QueryAction),
                    cancel: control(Operation::CancelAction),
                }),
            },
            Started::Subscribed {
                acknowledgement,
                source,
            } => Response::Subscribed {
                acknowledgement,
                subscription: Subscription {
                    owner: self.owner.clone(),
                    source,
                    path: method.primary.clone(),
                    stop: method.controls.values().next().cloned(),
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
    action: Arc<dyn RemoteAction>,
    query: Option<Arc<PreparedForm>>,
    cancel: Option<Arc<PreparedForm>>,
}

impl Invocation {
    pub fn can_query(&self) -> bool {
        self.query.is_some()
    }
    pub fn can_cancel(&self) -> bool {
        self.cancel.is_some()
    }

    pub async fn query(&self, options: Options) -> Outcome<Status> {
        let path = self.query.clone().ok_or(Failure::Unsupported)?;
        self.action
            .query(Exchange::new(&self.owner, path, options)?)
            .await
    }

    pub async fn cancel(&self, options: Options) -> Outcome<Reply> {
        let path = self.cancel.clone().ok_or(Failure::Unsupported)?;
        self.action
            .cancel(Exchange::new(&self.owner, path, options)?)
            .await
    }
}

pub struct Subscription {
    owner: Arc<Registration>,
    source: Box<dyn Source>,
    path: Arc<PreparedForm>,
    stop: Option<Arc<PreparedForm>>,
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
        let interface = self.owner.td.interface();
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
            .td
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

    /// Consume local interest immediately. A binding with implicit termination
    /// receives no control form. Its driver owns any remaining physical cleanup.
    pub async fn stop(self, input: Option<Value>, options: Options) -> Outcome<()> {
        if let Some(path) = &self.stop {
            path.validate_stop(self.owner.td.interface(), input.as_ref())?;
        } else if input.is_some() {
            return Err(Failure::Unsupported.into());
        }
        let control = self
            .stop
            .map(|path| Exchange::new(&self.owner, path, options))
            .transpose()?;
        self.source.stop(control, input).await
    }
}
