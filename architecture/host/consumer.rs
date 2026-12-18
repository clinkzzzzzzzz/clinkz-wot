use super::binding::*;
use super::preparation::{Method, PreparedConsumer};
use super::runtime::{Access, Exchange, Preparation, Purpose, Revoker};
use super::*;

pub struct Consumer {
    pub(crate) preparation: Arc<Preparation>,
    pub(crate) bindings: Vec<Arc<Compiler<dyn ClientBinding>>>,
}

pub struct ConsumedThing {
    methods: BTreeMap<Key, Method>,
    owner: Arc<Access>,
}

impl Consumer {
    pub fn consume(&self, td: ThingDescription) -> Result<ConsumedThing> {
        self.prepare(&td)?.attach(td)
    }
}

impl PreparedConsumer {
    pub fn attach(&self, instance: impl Into<TargetConfig>) -> Result<ConsumedThing> {
        let mut instance = instance.into();
        let methods = self.select(&mut instance)?;
        let owner = self.deployment.attach(instance)?;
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
        acknowledgement: Option<Reply>,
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

    fn prepare_call(&self, request: &Request, options: Options) -> Result<(&Method, Exchange)> {
        let method = self
            .methods
            .get(&request.key())
            .ok_or(Failure::Unsupported)?;
        let call = Exchange::new(&self.owner, method.primary.clone(), options)?;
        method
            .primary
            .validate_request(self.description().interface(), request)?;
        Ok((method, call))
    }

    /// Optional read representation. The ordinary structured read remains available.
    pub async fn open(&self, property: Name, options: Options) -> Outcome<data::Stream> {
        let (method, call) = self
            .prepare_call(&Request::Read(property), options)
            .map_err(Error::before)?;
        method.client.open(call).await
    }

    pub async fn execute(&self, request: Request, options: Options) -> Outcome<Response> {
        let (method, call) = self
            .prepare_call(&request, options)
            .map_err(Error::before)?;
        let started = method.client.start(call, request).await?;
        let path = |op| method.controls.get(&op).cloned();
        Ok(match started {
            Started::Finished(reply) => Response::Finished(reply),
            Started::Accepted {
                acknowledgement,
                control,
            } => Response::Accepted {
                acknowledgement,
                invocation: control.map(|control| Invocation {
                    owner: self.owner.clone(),
                    control,
                    query: path(Operation::QueryAction),
                    cancel: path(Operation::CancelAction),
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

    /// Keep this weak capability if a continuing interaction is handed off.
    /// Drop of the original handle only releases its methods and target share.
    pub fn revoker(&self) -> Revoker {
        self.owner.revoker()
    }
    pub fn revoke(&self) {
        self.owner.revoke();
    }
}

/// The adapter owns the original invocation token. Dropping control does
/// not instruct the remote Thing to cancel. Each later use needs a new grant.
pub struct Invocation {
    owner: Arc<Access>,
    control: Box<dyn ActionControl>,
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
    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }

    fn call(&self, path: &Option<Arc<PreparedForm>>, options: Options) -> Result<Exchange> {
        Exchange::new(
            &self.owner,
            path.clone().ok_or(Failure::Unsupported)?,
            options,
        )
    }

    pub async fn query(&self, options: Options) -> Outcome<QueryResult> {
        let call = self.call(&self.query, options).map_err(Error::before)?;
        self.control.query(call).await
    }
    pub async fn cancel(&self, options: Options) -> Outcome<Reply> {
        let call = self.call(&self.cancel, options).map_err(Error::before)?;
        self.control.cancel(call).await
    }
}

pub struct Subscription {
    owner: Arc<Access>,
    source: Box<dyn Source>,
    path: Arc<PreparedForm>,
    stop: Option<Arc<PreparedForm>>,
}

pub struct StopReport {
    pub termination: Termination,
    pub reply: Option<Reply>,
}

pub struct Notification {
    pub occurrence: Occurrence,
    pub reply: Option<EventReply>,
}

pub struct EventReply {
    owner: Arc<Access>,
    path: Arc<PreparedForm>,
    member: Name,
    original: Box<dyn Respond>,
}

impl EventReply {
    fn grant(&self, value: &Value) -> Result<runtime::Grant> {
        self.owner.check()?;
        let interface = self.owner.description().interface();
        let event = interface
            .events
            .get(&self.member)
            .ok_or(Failure::InvalidData)?;
        let description::AffordanceKind::Event {
            data_response: Some(schema),
            ..
        } = &event.kind
        else {
            return Err(Failure::Unsupported);
        };
        schema.check(data::Direction::ToThing, value)?;
        self.owner
            .authorize(Purpose::Send, &self.path, self.original.destination())
    }
    pub async fn send(self, value: Value) -> Outcome<()> {
        let grant = self.grant(&value).map_err(Error::before)?;
        self.original.send(grant, value).await
    }
}

impl Subscription {
    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }
    pub fn termination(&self) -> Termination {
        self.source.termination()
    }

    pub async fn next(&mut self) -> Outcome<Option<Notification>> {
        self.owner.check().map_err(Error::before)?;
        let Some(item) = self.source.next().await? else {
            return Ok(None);
        };
        let event = matches!(
            self.path.key.op,
            Operation::SubscribeEvent | Operation::SubscribeAllEvents
        );
        if !self
            .path
            .declaration()
            .delivers(&item.occurrence.member, event)
        {
            return Err(Error::accepted(Failure::InvalidData));
        }
        self.description()
            .interface()
            .check_occurrence(event, &item.occurrence)
            .map_err(Error::accepted)?;
        self.owner
            .authorize(Purpose::Disclose, &self.path, &item.peer)
            .map_err(Error::accepted)?;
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

    /// Invalid input leaves the receiver untouched. After failure or
    /// interruption inspect termination() and retain this handle to resume
    /// where supported. Drop always abandons local interest.
    pub async fn stop(&mut self, input: Option<Value>, options: Options) -> Outcome<StopReport> {
        let path = self
            .stop
            .as_ref()
            .ok_or_else(|| Error::before(Failure::Unsupported))?;
        path.validate_stop(self.description().interface(), input.as_ref())
            .map_err(Error::before)?;
        let call = Exchange::new(&self.owner, path.clone(), options).map_err(Error::before)?;
        let reply = self.source.stop(call, input).await?;
        Ok(StopReport {
            termination: self.termination(),
            reply,
        })
    }
}
