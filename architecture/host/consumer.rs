use super::binding::*;
use super::preparation::{Method, PreparedConsumer, Selection};
use super::runtime::{Access, Preparation};
use super::*;
use data::Payload;

pub struct Consumer {
    pub(crate) preparation: Arc<Preparation>,
    pub(crate) reusable: bool,
    pub(crate) bindings: Vec<Arc<dyn ClientBinding>>,
}

pub struct ConsumedThing {
    selected: Arc<Selection>,
    owner: Arc<Access>,
}

impl Consumer {
    pub fn consume(&self, td: ThingDescription) -> Result<ConsumedThing> {
        self.consume_fixed(td.fixed())
    }
    pub fn consume_fixed(&self, target: Fixed) -> Result<ConsumedThing> {
        self.activate(self.select(Arc::new(target))?)
    }

    /// Install an exact selection. If any provider can change its answer,
    /// reconsider every provider, including earlier refusals.
    pub fn attach(&self, prepared: &PreparedConsumer) -> Result<ConsumedThing> {
        self.preparation.accepts(&prepared.scope)?;
        let selected = if self.reusable {
            prepared.selected.clone()
        } else {
            self.select(prepared.selected.target.clone())?
        };
        self.activate(selected)
    }
    fn activate(&self, selected: Arc<Selection>) -> Result<ConsumedThing> {
        let owner = self.preparation.scope.stage(selected.target.clone())?;
        owner.activate()?;
        Ok(ConsumedThing { selected, owner })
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
            _ => Err(Error::accepted(Failure::InvalidData)),
        }
    }

    fn prepare_call(&self, request: &Request, options: Options) -> Result<(&Method, Exchange)> {
        let method = self
            .selected
            .methods
            .get(&request.key())
            .ok_or(Failure::Unsupported)?;
        let call = Exchange::new(&self.owner, method.primary.clone(), options)?;
        method.primary.validate_request(request)?;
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
        let started = method.client.start(call, &request).await?;
        let op = method.primary.key.op;
        let subscription = op.subscription();
        let path = |op| method.controls.iter().find(|p| p.key.op == op).cloned();
        let check = |reply: &Reply, payload: Payload<'_>| {
            method
                .primary
                .validate_reply(payload, reply)
                .and_then(|_| self.owner.check())
                .map_err(|cause| reply.response.failed(cause))
        };
        match started {
            Started::Finished(reply) => {
                check(&reply, Payload::Finished(&request))?;
                if subscription
                    && !matches!(
                        reply.response.branch(),
                        Branch::Additional { success: false, .. }
                    )
                {
                    return Err(reply.response.failed(Failure::InvalidData));
                }
                Ok(Response::Finished(reply))
            }
            Started::Accepted {
                acknowledgement,
                control,
            } => {
                if op != Operation::InvokeAction
                    || (control.is_none() && !method.controls.is_empty())
                    || matches!(
                        acknowledgement.response.branch(),
                        Branch::Additional { success: false, .. }
                    )
                    || !method.primary.accepts_continuation(true)
                {
                    return Err(acknowledgement.response.failed(Failure::InvalidData));
                }
                check(&acknowledgement, Payload::Acknowledgement)?;
                Ok(Response::Accepted {
                    acknowledgement,
                    invocation: control.map(|control| Invocation {
                        owner: self.owner.clone(),
                        control,
                        query: path(Operation::QueryAction),
                        cancel: path(Operation::CancelAction),
                    }),
                })
            }
            Started::Subscribed {
                acknowledgement,
                source,
            } => {
                if !subscription
                    || acknowledgement.as_ref().is_some_and(|a| {
                        matches!(
                            a.response.branch(),
                            Branch::Additional { success: false, .. }
                        )
                    })
                {
                    return Err(acknowledgement.as_ref().map_or_else(
                        || Error::accepted(Failure::InvalidData),
                        |a| a.response.failed(Failure::InvalidData),
                    ));
                }
                if let Some(reply) = &acknowledgement {
                    check(reply, Payload::Acknowledgement)?;
                } else {
                    self.owner.check().map_err(Error::accepted)?;
                }
                Ok(Response::Subscribed {
                    acknowledgement,
                    subscription: Subscription {
                        owner: self.owner.clone(),
                        source,
                        path: method.primary.clone(),
                        stop: method.controls.first().cloned(),
                    },
                })
            }
        }
    }

    /// Keep this weak capability if a continuing interaction is handed off.
    /// Drop of the original handle only releases its methods and target share.
    pub fn revoker(&mut self) -> Revoker {
        self.owner.revoker()
    }
    pub fn revoke(&mut self) {
        self.owner.revoke();
    }
}

/// The adapter owns the original invocation token. Dropping control does
/// not instruct the remote Thing to cancel. Each later use must satisfy its own security requirements.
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
        let path = call.path.clone();
        let result = self.control.query(call).await?;
        path.validate_reply(Payload::Query(result.status.as_ref()), &result.reply)
            .and_then(|_| self.owner.check())
            .map_err(|e| result.reply.response.failed(e))?;
        Ok(result)
    }
    pub async fn cancel(&self, options: Options) -> Outcome<Reply> {
        let call = self.call(&self.cancel, options).map_err(Error::before)?;
        let path = call.path.clone();
        let reply = self.control.cancel(call).await?;
        path.validate_reply(Payload::Control, &reply)
            .and_then(|_| self.owner.check())
            .map_err(|e| reply.response.failed(e))?;
        Ok(reply)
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
    pub peer: Peer,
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
    pub fn form(&self) -> description::Form<'_> {
        self.path.form()
    }
    pub async fn send(self, value: Value) -> Outcome<()> {
        let schema = self
            .path
            .event_response(&self.member)
            .map_err(Error::before)?;
        schema
            .check(data::Direction::ToThing, &value)
            .map_err(Error::before)?;
        self.owner.check().map_err(Error::before)?;
        self.original.send(value).await
    }
}

impl PreparedForm {
    pub(super) fn event_response(&self, member: &str) -> Result<&description::Schema> {
        if !self.declaration().delivers(member, true) {
            return Err(Failure::InvalidData);
        }
        match self.td.events().get(member).map(|a| &a.kind) {
            Some(description::AffordanceKind::Event {
                data_response: Some(schema),
                ..
            }) => Ok(schema),
            _ => Err(Failure::Unsupported),
        }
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
            .structure()
            .check_occurrence(event, &item.occurrence)
            .map_err(Error::accepted)?;
        if item.respond.is_some() {
            self.path
                .event_response(&item.occurrence.member)
                .map_err(Error::accepted)?;
        }
        self.owner.check().map_err(Error::accepted)?;
        let reply = item.respond.map(|original| EventReply {
            owner: self.owner.clone(),
            path: self.path.clone(),
            member: item.occurrence.member.clone(),
            original,
        });
        Ok(Some(Notification {
            peer: item.peer,
            occurrence: item.occurrence,
            reply,
        }))
    }

    /// Unlike stop, observing previously accepted teardown needs no new
    /// Exchange. This may remain available after local retirement.
    pub async fn settle(&mut self) -> Outcome<Termination> {
        if matches!(
            self.termination(),
            Termination::Pending | Termination::Uncertain
        ) {
            self.source.settle().await?;
        }
        Ok(self.termination())
    }

    /// Invalid input leaves the receiver untouched. After failure or
    /// interruption inspect termination() and retain this handle to resume
    /// where supported. Drop always abandons local interest.
    pub async fn stop(&mut self, input: Option<Value>, options: Options) -> Outcome<StopReport> {
        let path = self
            .stop
            .as_ref()
            .ok_or_else(|| Error::before(Failure::Unsupported))?;
        path.validate_stop(input.as_ref()).map_err(Error::before)?;
        let call = Exchange::new(&self.owner, path.clone(), options).map_err(Error::before)?;
        let reply = self.source.stop(call, input).await?;
        if let Some(v) = &reply {
            path.validate_reply(Payload::Control, v)
                .and_then(|_| self.owner.check())
                .map_err(|cause| v.response.failed(cause))?;
        }
        Ok(StopReport {
            termination: self.termination(),
            reply,
        })
    }
}
