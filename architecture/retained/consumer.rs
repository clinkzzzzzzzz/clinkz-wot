use super::binding::*;
use super::preparation::{Installed, Method, PreparedConsumer, Selection};
use super::runtime::{Access, Preparation};
use super::*;
use crate::ReplyKind;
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

    /// Install from the saved inputs. If any provider can change its answer,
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
    /// No valid acknowledgement. The independent reference can be used to
    /// resolve the attempt within this attachment. Never repeat implicitly.
    Recovery {
        failure: Error,
        invocation: Invocation,
    },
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

    /// Inspect before invoking when cancellation during a stalled query matters.
    pub fn progress(&self, action: &str) -> Option<crate::Controls> {
        self.selected
            .methods
            .get(&Key::named(Operation::InvokeAction, action.into()))
            .map(|m| m.progress)
    }

    pub fn selected(&self, key: &Key) -> Option<&Installed> {
        let method = self.selected.methods.get(&key.related(key.op.primary()))?;
        if key.op.is_control() {
            method
                .controls
                .iter()
                .find(|p| p.key() == key)
                .map(AsRef::as_ref)
        } else {
            Some(&method.primary)
        }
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
        let call = method.primary.call(&self.owner, options)?;
        method.primary.path.validate_request(request)?;
        Ok((method, call))
    }

    /// Optional read representation. The ordinary structured read remains available.
    pub async fn open(&self, property: Name, options: Options) -> Outcome<data::Stream> {
        let (method, call) = self
            .prepare_call(&Request::Read(property), options)
            .map_err(Error::before)?;
        let path = &method.primary.path;
        let stream = method
            .client
            .open(call)
            .await
            .map_err(|e| path.check_error(e))?;
        if !stream.belongs_to(&self.owner) || !path.owns(stream.response()) {
            return Err(Error::accepted(Failure::InvalidData));
        }
        self.owner
            .check()
            .map_err(|cause| stream.response().failed(cause))?;
        Ok(stream)
    }

    pub async fn execute(&self, request: Request, options: Options) -> Outcome<Response> {
        let (method, call) = self
            .prepare_call(&request, options)
            .map_err(Error::before)?;
        let origin = &method.primary.path;
        let started = method
            .client
            .start(call, &request)
            .await
            .map_err(|e| origin.check_error(e))?;
        let op = method.primary.key().op;
        let answers = if op.subscription() {
            Answers::Continue
        } else if origin.accepts_continuation(true) {
            Answers::Either
        } else {
            Answers::Finish
        };
        let path = |op| method.controls.iter().find(|p| p.key().op == op).cloned();
        let check = |reply: &Reply, payload: Payload<'_>| {
            method
                .primary
                .path
                .validate_reply(payload, reply)
                .and_then(|_| self.owner.check())
                .map_err(|cause| origin.invalid(&reply.response, cause))
        };
        match started {
            Started::Finished(reply) => {
                check(&reply, Payload::Finished(&request))?;
                if !ReplyKind::Finished.allowed(op, answers, reply.response.branch()) {
                    return Err(reply.response.failed(Failure::InvalidData));
                }
                Ok(Response::Finished(reply))
            }
            Started::Accepted {
                acknowledgement,
                control,
            } => {
                let acknowledgement = acknowledgement.map_err(|e| origin.check_error(e));
                let id = match &acknowledgement {
                    Ok(reply) => &reply.response,
                    Err(error) => {
                        if error.dispatch != crate::Dispatch::Accepted {
                            return Err(error.clone());
                        }
                        error.response.as_ref().ok_or_else(|| error.clone())?
                    }
                };
                if !origin.owns(id)
                    || (control.is_none() && !method.controls.is_empty())
                    || !ReplyKind::Accepted.allowed(op, answers, id.branch())
                {
                    return Err(origin.invalid(id, Failure::InvalidData));
                }
                let invoke = |control| Invocation {
                    owner: self.owner.clone(),
                    start: method.primary.clone(),
                    progress: method.progress,
                    control,
                    query: path(Operation::QueryAction),
                    cancel: path(Operation::CancelAction),
                };
                let evidence = id.clone();
                let checked = acknowledgement.and_then(|reply| {
                    method
                        .primary
                        .path
                        .validate_reply(Payload::Acknowledgement, &reply)
                        .map_err(|cause| reply.response.failed(cause))?;
                    Ok(reply)
                });
                self.owner.check().map_err(|e| evidence.failed(e))?;
                match (checked, control) {
                    (Err(failure), Some(Control::Independent(handle)))
                        if !method.controls.is_empty() && failure.cause.permits_recovery() =>
                    {
                        Ok(Response::Recovery {
                            failure,
                            invocation: invoke(handle),
                        })
                    }
                    (Err(failure), _) => Err(failure),
                    (Ok(acknowledgement), control) => Ok(Response::Accepted {
                        acknowledgement,
                        invocation: control.map(|c| match c {
                            Control::Independent(handle) | Control::WithAcknowledgement(handle) => {
                                invoke(handle)
                            }
                        }),
                    }),
                }
            }
            Started::Subscribed {
                acknowledgement,
                source,
            } => {
                let branch = acknowledgement
                    .as_ref()
                    .map_or(Branch::Primary, |v| v.response.branch());
                if source.termination() != Termination::Receiving
                    || !ReplyKind::Subscribed.allowed(op, answers, branch)
                {
                    return Err(acknowledgement.as_ref().map_or_else(
                        || Error::accepted(Failure::InvalidData),
                        |a| origin.invalid(&a.response, Failure::InvalidData),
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
    progress: crate::Controls,
    control: Box<dyn ActionControl>,
    start: Arc<Installed>,
    query: Option<Arc<Installed>>,
    cancel: Option<Arc<Installed>>,
}

impl Invocation {
    /// The original mapping's promise travels with delegated control.
    pub fn progress(&self) -> crate::Controls {
        self.progress
    }

    pub fn can_query(&self) -> bool {
        self.query.is_some()
    }
    pub fn can_cancel(&self) -> bool {
        self.cancel.is_some()
    }
    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }

    pub fn start(&self) -> &Installed {
        &self.start
    }
    pub fn query_path(&self) -> Option<&Installed> {
        self.query.as_deref()
    }
    pub fn cancel_path(&self) -> Option<&Installed> {
        self.cancel.as_deref()
    }

    fn call(&self, path: &Option<Arc<Installed>>, options: Options) -> Result<Exchange> {
        path.as_ref()
            .ok_or(Failure::Unsupported)?
            .call(&self.owner, options)
    }

    pub async fn query(&self, options: Options) -> Outcome<QueryResult> {
        let call = self.call(&self.query, options).map_err(Error::before)?;
        let path = call.path.clone();
        let result = self
            .control
            .query(call)
            .await
            .map_err(|e| path.check_error(e))?;
        path.validate_reply(Payload::Query(result.status.as_ref()), &result.reply)
            .and_then(|_| self.owner.check())
            .map_err(|e| path.invalid(&result.reply.response, e))?;
        Ok(result)
    }
    pub async fn cancel(&self, options: Options) -> Outcome<Reply> {
        let call = self.call(&self.cancel, options).map_err(Error::before)?;
        let path = call.path.clone();
        let reply = self
            .control
            .cancel(call)
            .await
            .map_err(|e| path.check_error(e))?;
        path.validate_reply(Payload::Control, &reply)
            .and_then(|_| self.owner.check())
            .map_err(|e| path.invalid(&reply.response, e))?;
        Ok(reply)
    }
}

pub struct Subscription {
    owner: Arc<Access>,
    source: Box<dyn Source>,
    path: Arc<Installed>,
    stop: Option<Arc<Installed>>,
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
        self.original
            .send(value)
            .await
            .map_err(|e| e.checked(|_| false))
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
    pub fn start(&self) -> &Installed {
        &self.path
    }
    pub fn stop_path(&self) -> Option<&Installed> {
        self.stop.as_deref()
    }
    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }
    pub fn termination(&self) -> Termination {
        self.source.termination()
    }

    pub async fn next(&mut self) -> Outcome<Option<Notification>> {
        self.owner.check().map_err(Error::before)?;
        if self.termination() != Termination::Receiving {
            return Ok(None);
        }
        let Some(item) = self
            .source
            .next()
            .await
            .map_err(|e| self.path.path.check_error(e))?
        else {
            return Ok(None);
        };
        if self.termination() != Termination::Receiving {
            return Err(Error::accepted(Failure::InvalidData));
        }
        let event = matches!(
            self.path.key().op,
            Operation::SubscribeEvent | Operation::SubscribeAllEvents
        );
        if !self
            .path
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
                .path
                .event_response(&item.occurrence.member)
                .map_err(Error::accepted)?;
        }
        self.owner.check().map_err(Error::accepted)?;
        let reply = item.respond.map(|original| EventReply {
            owner: self.owner.clone(),
            path: self.path.path.clone(),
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
            self.source
                .settle()
                .await
                .map_err(|e| e.checked(|_| false))?;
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
        path.path
            .validate_stop(input.as_ref())
            .map_err(Error::before)?;
        let call = path.call(&self.owner, options).map_err(Error::before)?;
        let reply = self
            .source
            .stop(call, input)
            .await
            .map_err(|e| path.path.check_error(e))?;
        if let Some(v) = &reply {
            path.path
                .validate_reply(Payload::Control, v)
                .and_then(|_| self.owner.check())
                .map_err(|cause| path.path.invalid(&v.response, cause))?;
        }
        Ok(StopReport {
            termination: self.termination(),
            reply,
        })
    }
}
