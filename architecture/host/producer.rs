use super::binding::*;
use super::preparation::{PreparedProducer, Route};
use super::runtime::{Access, Preparation};
use super::*;

pub struct Producer {
    pub(crate) preparation: Arc<Preparation>,
    pub(crate) reusable: bool,
    pub(crate) bindings: Vec<Arc<dyn ServerBinding>>,
}

pub trait Behavior: Send + Sync {
    /// Commit to the operation, including declared inputs and responses.
    fn supports(&self, path: &PreparedForm) -> bool;
    fn handle<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
        request: &'a Request,
        options: Options,
    ) -> BoxFuture<'a, Result<Handled>>;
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
    ) -> BoxFuture<'a, Result<QueryResult>>;
    fn cancel<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
    ) -> BoxFuture<'a, Result<Reply>>;
}

pub trait Interest: Send + Sync {
    fn stop<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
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
        selected: ResponseId,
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
    continues: bool,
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
            Incoming::Query(job) => Answer::Status(job.query(&peer, path).await.map_err(Handler)?),
            Incoming::Cancel(job) => {
                Answer::Control(job.cancel(&peer, path).await.map_err(Handler)?)
            }
            Incoming::Stop(interest, input) => Answer::Control(
                interest
                    .stop(&peer, path, input.clone())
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
        let negative = matches!(selected.branch(), Branch::Additional { success: false, .. });
        let subscription = path.key.op.subscription();
        let valid = match &answer {
            Answer::Start(Handled::Accepted { job, .. }) => {
                self.continues
                    && !negative
                    && path.key.op == Operation::InvokeAction
                    && (job.is_some()
                        || !path
                            .key
                            .op
                            .controls()
                            .iter()
                            .any(|&op| td.operations.contains_key(&path.key.related(op))))
            }
            Answer::Start(Handled::Subscribed { .. }) => {
                self.continues && !negative && subscription
            }
            Answer::Start(Handled::Finished(_)) => !subscription || negative,
            _ => true,
        };
        if !valid {
            return Err(InvalidReply {
                selected,
                cause: Failure::InvalidData,
            });
        }
        path.validate_reply(payload, result)
            .map_err(|cause| InvalidReply {
                selected: selected.clone(),
                cause,
            })?;
        self.owner.check().map_err(|cause| Withheld {
            selected: selected.clone(),
            cause,
        })?;
        reply
            .deliver(self.origin(), answer)
            .await
            .map_err(|error| Delivery { selected, error })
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
        let checked = response.and_then(|value| {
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
    mounts: Vec<(Arc<PreparedForm>, Box<dyn Mount>)>,
}

impl Producer {
    pub async fn expose(
        &self,
        td: ThingDescription,
        behavior: Arc<dyn Behavior>,
    ) -> Result<ExposedThing> {
        let selected = self.prepare(&td)?;
        self.install(selected.target, selected.routes, behavior)
            .await
    }
    pub async fn expose_prepared(
        &self,
        prepared: &PreparedProducer,
        behavior: Arc<dyn Behavior>,
    ) -> Result<ExposedThing> {
        self.preparation.accepts(&prepared.scope)?;
        let routes = if self.reusable {
            prepared.routes.clone()
        } else {
            self.select(&prepared.target.td)?
        };
        self.install(prepared.target.clone(), routes, behavior)
            .await
    }

    async fn install(
        &self,
        target: Arc<Fixed>,
        routes: Arc<[Route]>,
        behavior: Arc<dyn Behavior>,
    ) -> Result<ExposedThing> {
        let scope = &self.preparation.scope;
        let owner = scope.stage(target)?;
        if routes.iter().any(|r| !behavior.supports(&r.path)) {
            return Err(Failure::Unsupported);
        }
        let mut mounts = Vec::with_capacity(routes.len());
        for route in routes.iter() {
            scope.check()?;
            let ingress = Ingress {
                continues: route.server.continues(),
                owner: owner.clone(),
                path: route.path.clone(),
                behavior: behavior.clone(),
            };
            mounts.push((route.path.clone(), route.server.mount(ingress).await?));
        }
        // Before activation, dispatch refuses every route. Early return drops
        // the provisional mounts without touching any previously exposed Thing.
        owner.activate()?;
        Ok(ExposedThing { owner, mounts })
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
        self.publish(true, Occurrence { member: name, data }, responses)
    }

    fn publish(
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
        let occurrence = Arc::new(occurrence);
        let mut receipts = vec![];
        for (path, mount) in &self.mounts {
            if path.declaration().delivers(&occurrence.member, event) {
                receipts.push(Receipt {
                    path: path.clone(),
                    queued: mount.publish(Publication {
                        owner: self.owner.clone(),
                        path: path.clone(),
                        occurrence: occurrence.clone(),
                        responses: responses.clone(),
                    }),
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
