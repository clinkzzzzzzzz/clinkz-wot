use super::binding::*;
use super::preparation::PreparedProducer;
use super::runtime::{Peer, Preparation, Purpose, Registration};
use super::*;

pub struct Producer {
    pub(crate) preparation: Arc<Preparation>,
    pub(crate) bindings: Vec<Arc<dyn ServerBinding>>,
}

pub trait Behavior: Send + Sync {
    fn supports(&self, key: &Key) -> bool;
    fn handle(
        &self,
        caller: &Peer,
        request: Request,
        options: Options,
    ) -> BoxFuture<'_, Result<Handled>>;
}

pub enum Handled {
    Finished(Reply),
    Accepted {
        acknowledgement: Reply,
        job: Option<Arc<dyn Job>>,
    },
    Subscribed {
        acknowledgement: Reply,
        interest: Box<dyn Interest>,
    },
}

pub trait Job: Send + Sync {
    fn query(&self) -> BoxFuture<'_, Result<Status>>;
    fn cancel(&self) -> BoxFuture<'_, Result<Reply>>;
}

pub trait Interest: Send + Sync {
    fn stop(self: Box<Self>, input: Option<Value>) -> BoxFuture<'static, Result<Reply>>;
}

/// A binding correlates incoming controls with the original registration,
/// principal and native invocation or subscription, never a new name lookup.
pub enum Incoming {
    Start(Request),
    Query(Arc<dyn Job>),
    Cancel(Arc<dyn Job>),
    Stop(Box<dyn Interest>, Option<Value>),
}

pub enum Answer {
    Start(Handled),
    Status(Status),
    Control(Reply),
}

/// Owns exactly one native reply opportunity. A binding retains an accepted
/// Job or Interest under its protocol identifier before publishing that ID.
pub trait ReturnPath: Send {
    fn deliver(
        self: Box<Self>,
        owner: Arc<Registration>,
        answer: Answer,
    ) -> BoxFuture<'static, Outcome<()>>;
}

pub struct Ingress {
    owner: Arc<Registration>,
    pub path: Arc<PreparedForm>,
    behavior: Arc<dyn Behavior>,
}

impl Ingress {
    pub fn check_admission(&self) -> Result<()> {
        self.owner.admit(self.path.key.op.is_control())
    }

    pub fn registration(&self) -> super::runtime::RegistrationId {
        self.owner.id()
    }
    pub fn description(&self) -> &ThingDescription {
        &self.owner.td
    }

    pub async fn dispatch(
        &self,
        peer: Peer,
        request: Incoming,
        options: Options,
        reply: Box<dyn ReturnPath>,
    ) -> Outcome<()> {
        self.owner.admit(self.path.key.op.is_control())?;
        self.owner.authorize(Purpose::Handle, &self.path, &peer)?;
        let answer = match request {
            Incoming::Start(request) => {
                self.path
                    .validate_request(self.owner.td.interface(), &request)?;
                Answer::Start(self.behavior.handle(&peer, request, options).await?)
            }
            Incoming::Query(job) => Answer::Status(job.query().await?),
            Incoming::Cancel(job) => Answer::Control(job.cancel().await?),
            Incoming::Stop(interest, input) => {
                self.path
                    .validate_stop(self.owner.td.interface(), input.as_ref())?;
                Answer::Control(interest.stop(input).await?)
            }
        };
        self.owner
            .authorize(Purpose::Disclose, &self.path, &peer)
            .map_err(|cause| Error {
                cause,
                effect: Effect::Unknown,
                branch: None,
            })?;
        reply.deliver(self.owner.clone(), answer).await
    }
}

/// The callback is specific to one emission. An Event can elicit multiple
/// application replies from different recipients.
pub trait Responses: Send + Sync {
    fn received(&self, subscriber: &Peer, response: Outcome<Value>);
}

#[derive(Clone)]
pub struct Publication {
    pub owner: Arc<Registration>,
    pub path: Arc<PreparedForm>,
    pub occurrence: Arc<Occurrence>,
    pub responses: Option<Arc<dyn Responses>>,
}

impl Publication {
    pub fn authorize(&self, destination: &Peer) -> Result<super::runtime::Grant> {
        self.owner
            .authorize(Purpose::Disclose, &self.path, destination)
    }
}

pub struct ExposedThing {
    owner: Arc<Registration>,
    definition: Arc<PreparedProducer>,
    mounts: Vec<Box<dyn Mount>>,
}

impl Producer {
    pub fn describe(
        &self,
        processor: &Processor,
        model: &ThingModel,
        identity: description::Identity,
        mut instance: description::InstanceSpec,
    ) -> Result<ThingDescription> {
        for publisher in &self.bindings {
            instance
                .communication
                .push(publisher.describe(model, &identity)?);
        }
        processor
            .instantiate(model, instance)?
            .with_identity(identity)
    }

    pub async fn expose(
        &self,
        td: ThingDescription,
        behavior: Arc<dyn Behavior>,
    ) -> Result<ExposedThing> {
        self.prepare(&td)?.expose(td, behavior).await
    }
}

impl PreparedProducer {
    pub async fn expose(
        self: &Arc<Self>,
        td: ThingDescription,
        behavior: Arc<dyn Behavior>,
    ) -> Result<ExposedThing> {
        if !Arc::ptr_eq(&self.interface, &td.interface)
            || self.base_scheme.as_deref() != td.identity().base_scheme()
        {
            return Err(Failure::Conflict);
        }
        let owner = self.deployment.register(td)?;
        let mut mounts = Vec::with_capacity(self.routes.len());
        if self
            .routes
            .iter()
            .any(|(path, _)| !behavior.supports(&path.key))
        {
            return Err(Failure::Unsupported);
        }
        for (path, server) in &self.routes {
            let ingress = Ingress {
                owner: owner.clone(),
                path: path.clone(),
                behavior: behavior.clone(),
            };
            mounts.push(server.mount(ingress).await?);
        }
        // Before activation, dispatch refuses every route. Early return drops
        // the provisional mounts without touching any previously exposed Thing.
        owner.activate()?;
        Ok(ExposedThing {
            owner,
            definition: self.clone(),
            mounts,
        })
    }
}

impl ExposedThing {
    pub fn description(&self) -> &ThingDescription {
        &self.owner.td
    }

    pub fn property_changed(&self, name: Name, value: Value) -> Result<Vec<Result<()>>> {
        self.publish(
            Operation::ObserveProperty,
            Operation::ObserveAllProperties,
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
    ) -> Result<Vec<Result<()>>> {
        self.publish(
            Operation::SubscribeEvent,
            Operation::SubscribeAllEvents,
            Occurrence { member: name, data },
            responses,
        )
    }

    fn publish(
        &self,
        single: Operation,
        group: Operation,
        occurrence: Occurrence,
        responses: Option<Arc<dyn Responses>>,
    ) -> Result<Vec<Result<()>>> {
        self.owner.admit(false)?;
        self.owner
            .td
            .interface()
            .check_occurrence(single == Operation::SubscribeEvent, &occurrence)?;
        let occurrence = Arc::new(occurrence);
        let mut receipts = vec![];
        for ((path, _), mount) in self.definition.routes.iter().zip(&self.mounts) {
            if path.key.op == group
                || (path.key.op == single && path.key.name.as_ref() == Some(&occurrence.member))
            {
                receipts.push(mount.publish(Publication {
                    owner: self.owner.clone(),
                    path: path.clone(),
                    occurrence: occurrence.clone(),
                    responses: responses.clone(),
                }));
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
