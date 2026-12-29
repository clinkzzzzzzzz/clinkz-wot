use super::binding::*;
use super::preparation::PreparedProducer;
use super::runtime::{Access, Preparation};
use super::*;

pub struct Producer {
    pub(crate) preparation: Arc<Preparation>,
    pub(crate) reusable: bool,
    pub(crate) bindings: Vec<Arc<dyn ServerBinding>>,
}

pub trait Behavior: Send + Sync {
    /// Declare all possible successful outcomes and commit to the complete
    /// inputs and response branches. Stable while prepared or installed.
    fn answers(&self, path: &PreparedForm) -> Option<Answers>;

    /// Required once per observable member, even for Thing-wide subscriptions.
    /// List canonical ordinary declarations (member scope shadows Thing).
    /// Some(empty) explicitly declares a single source. None declines.
    fn source(&self, _member: &Scope) -> Option<Vec<Name>> {
        None
    }
    fn handle<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
        request: &'a Request,
        options: Options,
    ) -> BoxFuture<'a, Result<Handled>>;
}

/// The application side of one proposed route. Each source names a member
/// and the exact declarations that distinguish its published occurrences.
pub struct Offer {
    pub answers: Answers,
    pub sources: Map<Vec<Name>>,
}

impl Offer {
    pub(super) fn for_path(
        path: &PreparedForm,
        behavior: &dyn Behavior,
        sources: &mut BTreeMap<Scope, Vec<Name>>,
        mut step: impl FnMut() -> Result<()>,
    ) -> Result<Self> {
        let answers = behavior.answers(path).ok_or(Failure::Unsupported)?;
        let op = path.key().op;
        if !answers.possible(op) || !path.accepts_continuation(answers.continues()) {
            return Err(Failure::Unsupported);
        }
        let mut offer = Self {
            answers,
            sources: Map::new(),
        };
        if op.subscription() {
            let event = matches!(
                op,
                Operation::SubscribeEvent | Operation::SubscribeAllEvents
            );
            let td = path.description();
            let members = if event { td.events() } else { td.properties() };
            let mut include = |member: &Name,
                               item: &description::InteractionAffordance|
             -> Result<()> {
                step()?;
                if matches!(&item.kind,description::AffordanceKind::Property{schema,..} if schema.write_only)
                {
                    return Ok(());
                }
                let scope = if event {
                    Scope::Event(member.clone())
                } else {
                    Scope::Property(member.clone())
                };
                let names = match sources.entry(scope.clone()) {
                    std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
                    std::collections::btree_map::Entry::Vacant(e) => {
                        let names = behavior.source(&scope).ok_or(Failure::Unsupported)?;
                        let mut unique = std::collections::BTreeSet::new();
                        for name in &names {
                            td.variable(&scope, name)?;
                            if !unique.insert(name) {
                                return Err(Failure::Conflict);
                            }
                        }
                        e.insert(names)
                    }
                };
                offer.sources.insert(member.clone(), names.clone());
                Ok(())
            };
            if let Some(member) = &path.key().name {
                include(
                    member,
                    members.get(member).ok_or(Failure::InvalidDescription)?,
                )?;
            } else {
                for (member, item) in members {
                    include(member, item)?;
                }
            }
        }
        Ok(offer)
    }
}

pub enum Handled {
    Finished(Reply),
    Accepted {
        acknowledgement: Reply,
        job: Option<Arc<dyn Job>>,
    },
    Subscribed {
        acknowledgement: Reply,
        interest: Arc<dyn Interest>,
    },
}

pub trait Job: Send + Sync {
    fn query<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
        options: Options,
    ) -> BoxFuture<'a, Result<QueryResult>>;
    fn cancel<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
        options: Options,
    ) -> BoxFuture<'a, Result<Reply>>;
}

pub trait Interest: Send + Sync {
    fn stop<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
        options: Options,
        input: Option<Value>,
    ) -> BoxFuture<'a, Result<Reply>>;
}

/// A binding correlates incoming controls with the original registration,
/// principal and native invocation or subscription, never a new name lookup.
pub enum Incoming {
    Start(Request),
    Query(Arc<dyn Job>),
    Cancel(Arc<dyn Job>),
    Stop(Arc<dyn Interest>, Option<Value>),
}

pub enum Answer {
    Start(Handled),
    Status(QueryResult),
    Control(Reply),
}

/// Owns exactly one native reply opportunity. A binding retains an accepted
/// Job or Interest under its protocol identifier before publishing that ID.
pub trait ReturnPath: Send {
    fn deliver(self: Box<Self>, origin: Origin, answer: Answer) -> BoxFuture<'static, Outcome<()>>;
}

/// A failed local handler may already have affected equipment. A failed
/// return path describes a separate handoff, after the handler completed.
pub enum DispatchError {
    Rejected(Failure),
    Handler(Failure),
    InvalidReply {
        selected: Option<ResponseId>,
        cause: Failure,
    },
    Withheld {
        selected: ResponseId,
        cause: Failure,
    },
    Delivery {
        selected: ResponseId,
        error: Error,
    },
}

pub struct Ingress {
    owner: Arc<Access>,
    path: Arc<PreparedForm>,
    answers: Answers,
    behavior: Arc<dyn Behavior>,
}

impl Ingress {
    pub fn path(&self) -> &PreparedForm {
        &self.path
    }
    pub fn check_admission(&self) -> Result<()> {
        self.owner.check()
    }

    pub fn origin(&self) -> Origin {
        self.owner.origin()
    }
    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }

    pub async fn dispatch(
        &self,
        peer: Peer,
        request: Incoming,
        options: Options,
        reply: Box<dyn ReturnPath>,
    ) -> std::result::Result<(), DispatchError> {
        use DispatchError::*;
        use data::Payload;
        let call = Exchange::new(&self.owner, self.path.clone(), options).map_err(Rejected)?;
        let td = self.description().structure();
        let path = &self.path;
        match &request {
            Incoming::Start(r) => path.validate_request(r).map_err(Rejected)?,
            Incoming::Stop(_, input) => path.validate_stop(input.as_ref()).map_err(Rejected)?,
            Incoming::Query(_) if path.key.op == Operation::QueryAction => (),
            Incoming::Cancel(_) if path.key.op == Operation::CancelAction => (),
            _ => return Err(Rejected(Failure::InvalidData)),
        }
        call.admit().map_err(Rejected)?;
        let answer = match &request {
            Incoming::Start(r) => Answer::Start(
                self.behavior
                    .handle(&peer, path, r, call.options)
                    .await
                    .map_err(Handler)?,
            ),
            Incoming::Query(job) => Answer::Status(
                job.query(&peer, path, call.options)
                    .await
                    .map_err(Handler)?,
            ),
            Incoming::Cancel(job) => Answer::Control(
                job.cancel(&peer, path, call.options)
                    .await
                    .map_err(Handler)?,
            ),
            Incoming::Stop(interest, input) => Answer::Control(
                interest
                    .stop(&peer, path, call.options, input.clone())
                    .await
                    .map_err(Handler)?,
            ),
        };
        let (payload, result) = match (&request, &answer) {
            (Incoming::Start(r), Answer::Start(Handled::Finished(v))) => (Payload::Finished(r), v),
            (
                _,
                Answer::Start(
                    Handled::Accepted {
                        acknowledgement, ..
                    }
                    | Handled::Subscribed {
                        acknowledgement, ..
                    },
                ),
            ) => (Payload::Acknowledgement, acknowledgement),
            (_, Answer::Status(q)) => (Payload::Query(q.status.as_ref()), &q.reply),
            (_, Answer::Control(v)) => (Payload::Control, v),
            _ => unreachable!("a start response belongs to its start request"),
        };
        let selected = result.response.clone();
        let kind = match &answer {
            Answer::Start(Handled::Accepted { .. }) => crate::ReplyKind::Accepted,
            Answer::Start(Handled::Subscribed { .. }) => crate::ReplyKind::Subscribed,
            Answer::Start(Handled::Finished(_)) => crate::ReplyKind::Finished,
            Answer::Status(q) => crate::ReplyKind::Query(q.status.as_ref().map(|s| s.state)),
            Answer::Control(_) => crate::ReplyKind::Control,
        };
        let missing = matches!(answer, Answer::Start(Handled::Accepted { job: None, .. }))
            && path
                .key
                .op
                .controls()
                .iter()
                .any(|&op| td.operations.contains_key(&path.key.related(op)));
        if missing || !kind.allowed(path.key.op, self.answers, selected.branch()) {
            return Err(InvalidReply {
                selected: path.owns(&selected).then_some(selected),
                cause: Failure::InvalidData,
            });
        }
        path.validate_reply(payload, result)
            .map_err(|cause| InvalidReply {
                selected: path.owns(&selected).then(|| selected.clone()),
                cause,
            })?;
        self.owner.check().map_err(|cause| Withheld {
            selected: selected.clone(),
            cause,
        })?;
        reply
            .deliver(self.origin(), answer)
            .await
            .map_err(|error| Delivery {
                error: error.checked(|id| path.owns(id) && id.branch() == selected.branch()),
                selected,
            })
    }
}

/// The callback is specific to one emission. An Event can elicit multiple
/// application replies from different recipients.
pub trait Responses: Send + Sync {
    fn received(&self, subscriber: &Peer, response: Outcome<Value>);
}

#[derive(Clone)]
pub struct Publication {
    owner: Arc<Access>,
    path: Arc<PreparedForm>,
    occurrence: Arc<Occurrence>,
    responses: Option<Arc<dyn Responses>>,
}

impl Publication {
    pub fn path(&self) -> &PreparedForm {
        &self.path
    }
    pub fn occurrence(&self) -> &Occurrence {
        &self.occurrence
    }
    pub fn origin(&self) -> Origin {
        self.owner.origin()
    }
    /// The binding calls this for each known response or delivery failure.
    /// There may be no way to enumerate missing responses.
    pub fn received(&self, peer: &Peer, response: Outcome<Value>) {
        let Some(sink) = &self.responses else {
            return;
        };
        let checked = response
            .map_err(|e| e.checked(|_| false))
            .and_then(|value| {
                let schema = self
                    .path
                    .event_response(&self.occurrence.member)
                    .map_err(Error::accepted)?;
                schema
                    .check(data::Direction::ToThing, &value)
                    .map_err(Error::accepted)?;
                self.owner.check().map_err(Error::accepted)?;
                Ok(value)
            });
        sink.received(peer, checked);
    }

    /// Check immediately before committing each new local delivery. The
    /// publisher owns enforcement for its actual audience and any later retry.
    pub fn admit(&self) -> Result<()> {
        self.owner.check()
    }
}

pub struct ExposedThing {
    owner: Arc<Access>,
    sources: Arc<BTreeMap<Scope, Vec<Name>>>,
    mounts: Vec<(Arc<PreparedForm>, Box<dyn Mount>)>,
}

impl Producer {
    pub async fn expose(
        &self,
        td: ThingDescription,
        behavior: Arc<dyn Behavior>,
    ) -> Result<ExposedThing> {
        let selected = self.prepare(&td, behavior)?;
        self.install(&selected).await
    }
    pub async fn expose_prepared(&self, prepared: &PreparedProducer) -> Result<ExposedThing> {
        self.preparation.accepts(&prepared.scope)?;
        if self.reusable {
            self.install(prepared).await
        } else {
            self.expose(prepared.target.td.clone(), prepared.behavior.clone())
                .await
        }
    }

    async fn install(&self, prepared: &PreparedProducer) -> Result<ExposedThing> {
        let scope = &self.preparation.scope;
        let owner = scope.stage(prepared.target.clone())?;
        let mut mounts = Vec::with_capacity(prepared.routes.len());
        for route in &prepared.routes {
            scope.check()?;
            let ingress = Ingress {
                answers: route.answers,
                owner: owner.clone(),
                path: route.path.clone(),
                behavior: prepared.behavior.clone(),
            };
            let mount = route.server.mount(ingress).await.inspect_err(|&cause| {
                self.preparation.refused(
                    Role::Producer,
                    route.path.declaration(),
                    runtime::Obligation::Reservation,
                    cause,
                );
            })?;
            mounts.push((route.path.clone(), mount));
        }
        // Before activation, dispatch refuses every route. Early return drops
        // the provisional mounts without touching any previously exposed Thing.
        owner.activate()?;
        Ok(ExposedThing {
            owner,
            mounts,
            sources: prepared.sources.clone(),
        })
    }
}

pub struct Receipt {
    pub path: Arc<PreparedForm>,
    pub queued: Outcome<()>,
}

impl ExposedThing {
    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }

    pub fn property_changed(&self, name: Name, value: Value) -> Result<Vec<Receipt>> {
        self.publish(
            false,
            Occurrence {
                member: name,
                resource: Map::new(),
                data: Some(value),
            },
            None,
        )
    }

    pub fn emit(
        &self,
        name: Name,
        data: Option<Value>,
        responses: Option<Arc<dyn Responses>>,
    ) -> Result<Vec<Receipt>> {
        self.publish(
            true,
            Occurrence {
                member: name,
                resource: Map::new(),
                data,
            },
            responses,
        )
    }

    pub fn publish(
        &self,
        event: bool,
        occurrence: Occurrence,
        responses: Option<Arc<dyn Responses>>,
    ) -> Result<Vec<Receipt>> {
        self.owner.check()?;
        self.owner
            .description()
            .structure()
            .check_occurrence(event, &occurrence)?;
        let scope = if event {
            Scope::Event(occurrence.member.clone())
        } else {
            Scope::Property(occurrence.member.clone())
        };
        let required = self.sources.get(&scope).ok_or(Failure::Unsupported)?;
        if required.len() != occurrence.resource.len()
            || required
                .iter()
                .any(|n| !occurrence.resource.contains_key(n))
        {
            return Err(Failure::InvalidData);
        }
        if responses.is_some()
            && !matches!(
                self.description().affordance(&scope).map(|a| &a.kind),
                Some(description::AffordanceKind::Event {
                    data_response: Some(_),
                    ..
                })
            )
        {
            return Err(Failure::InvalidData);
        }
        let occurrence = Arc::new(occurrence);
        let mut receipts = vec![];
        for (path, mount) in &self.mounts {
            if path.declaration().delivers(&occurrence.member, event) {
                receipts.push(Receipt {
                    path: path.clone(),
                    queued: mount
                        .publish(Publication {
                            owner: self.owner.clone(),
                            path: path.clone(),
                            occurrence: occurrence.clone(),
                            responses: responses.clone(),
                        })
                        .map_err(|e| e.checked(|_| false)),
                });
            }
        }
        if receipts.is_empty() {
            return Err(Failure::Unsupported);
        }
        Ok(receipts)
    }

    pub fn withdraw(self) {
        drop(self);
    }
}

impl Drop for ExposedThing {
    fn drop(&mut self) {
        self.owner.revoke();
        self.mounts.clear(); // each mount releases exactly its own reservation
    }
}
