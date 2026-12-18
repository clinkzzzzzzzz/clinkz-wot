use super::binding::*;
use super::description::{Interface, ThingDescription};
use super::*;
use std::sync::{
    Weak,
    atomic::{AtomicBool, Ordering},
};
/// An authenticated inbound principal or the application's outbound identity.
#[derive(Clone)]
pub struct Peer {
    pub principal: Name,
    pub endpoint: Name,
}

pub struct Grant {
    pub credentials: Map<Name>, // references into the binding's credential provider
}

pub enum Purpose {
    Send,
    Handle,
    Disclose,
}

pub trait Security: Send + Sync {
    /// Qualify the actual endpoint and credential association. A Consumer
    /// needs one supported conjunction. Publishers honor the full formula.
    /// Eligibility grants no permission to send, handle or disclose.
    fn supports(&self, role: Role, instance: &TargetConfig, path: &PreparedForm) -> Result<bool>;
    fn authorize(
        &self,
        purpose: Purpose,
        origin: Origin,
        instance: &TargetConfig,
        path: &PreparedForm,
        peer: &Peer,
    ) -> Result<Grant>;
}

pub struct Builder {
    preparation: Arc<Preparation>,
    clients: Vec<Arc<Compiler<dyn ClientBinding>>>,
    servers: Vec<Arc<Compiler<dyn ServerBinding>>>,
}

pub(crate) struct Preparation {
    pub deployment: Arc<Deployment>,
    pub codecs: Vec<Arc<dyn Codec>>,
}

impl Builder {
    pub fn new(security: Arc<dyn Security>, codecs: Vec<Arc<dyn Codec>>) -> Self {
        let deployment = Arc::new(Deployment {
            security,
            closed: AtomicBool::new(false),
        });
        Self {
            preparation: Arc::new(Preparation { deployment, codecs }),
            clients: vec![],
            servers: vec![],
        }
    }

    pub fn client(self, client: impl ClientBinding + 'static) -> Self {
        let shared = Arc::new(client);
        self.client_compiler(move |_, _| Ok(Some(shared.clone())))
    }
    pub fn client_compiler(
        mut self,
        compile: impl Fn(&Interface, &PreparedForm) -> Result<Option<Arc<dyn ClientBinding>>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.clients.push(Arc::new(compile));
        self
    }

    pub fn server(self, server: impl ServerBinding + 'static) -> Self {
        let shared = Arc::new(server);
        self.server_compiler(move |_, _| Ok(Some(shared.clone())))
    }
    pub fn server_compiler(
        mut self,
        compile: impl Fn(&Interface, &PreparedForm) -> Result<Option<Arc<dyn ServerBinding>>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.servers.push(Arc::new(compile));
        self
    }

    /// Existing SDKs keep their own progress and shutdown arrangements.
    pub fn build(self) -> Servient {
        let consumer = (!self.clients.is_empty()).then(|| Consumer {
            preparation: self.preparation.clone(),
            bindings: self.clients,
        });
        let producer = (!self.servers.is_empty()).then(|| Producer {
            preparation: self.preparation.clone(),
            bindings: self.servers,
        });
        Servient {
            deployment: self.preparation.deployment.clone(),
            consumer,
            producer,
            cleanup: Shutdown::default(),
        }
    }

    pub fn supervise(self, services: Vec<Box<dyn Managed>>) -> Startup {
        Startup {
            builder: Some(self),
            services,
            cleanup: Shutdown::default(),
        }
    }
}

/// Optional deployment integration. A service brings its own execution
/// facilities. Construction is inert. Record partial resources before awaiting
/// readiness and install only usable adapters into the supplied builder.
pub trait Managed: Send + Sync {
    fn start(&mut self, builder: Builder) -> BoxFuture<'_, Result<Builder>>;
    /// Signal closure synchronously, including after partial start. Native
    /// cleanup must survive observer Drop while the external runtime progresses.
    fn close(&self);
    /// Resume after interruption or failure. Success means resources released
    /// even when callers retain inert client handles.
    fn join(&mut self) -> BoxFuture<'_, Result<()>>;
}

pub struct Startup {
    builder: Option<Builder>,
    services: Vec<Box<dyn Managed>>,
    cleanup: Shutdown,
}

pub struct StartError {
    pub cause: Failure,
    pub rollback: Option<Failure>,
}

impl Startup {
    /// One attempt. Cancelling the future keeps the partially started service
    /// here. The caller can still await rollback, or Drop to request closure.
    pub async fn start(&mut self) -> std::result::Result<Servient, StartError> {
        let mut builder = self.builder.take().ok_or(StartError {
            cause: Failure::Conflict,
            rollback: None,
        })?;
        for service in std::mem::take(&mut self.services) {
            self.cleanup.pending.push(service);
            let current = self.cleanup.pending.last_mut().unwrap();
            builder = match current.start(builder).await {
                Ok(ready) => ready,
                Err(cause) => {
                    let rollback = self.cleanup.finish().await.err();
                    return Err(StartError { cause, rollback });
                }
            };
        }
        let mut servient = builder.build();
        servient.cleanup = std::mem::take(&mut self.cleanup);
        Ok(servient)
    }

    pub async fn rollback(&mut self) -> Result<()> {
        self.builder = None;
        self.cleanup.finish().await
    }
}

#[derive(Default)]
struct Shutdown {
    pending: Vec<Box<dyn Managed>>,
    closing: bool,
}

impl Shutdown {
    fn close(&mut self) {
        if !self.closing {
            self.closing = true;
            for service in self.pending.iter().rev() {
                service.close();
            }
        }
    }

    async fn finish(&mut self) -> Result<()> {
        self.close();
        let mut result = Ok(());
        for i in (0..self.pending.len()).rev() {
            match self.pending[i].join().await {
                Ok(()) => {
                    self.pending.remove(i);
                }
                Err(error) => result = result.and(Err(error)),
            }
        }
        result
    }
}

impl Drop for Shutdown {
    fn drop(&mut self) {
        self.close();
    }
}

pub struct Servient {
    deployment: Arc<Deployment>,
    consumer: Option<Consumer>,
    producer: Option<Producer>,
    cleanup: Shutdown,
}

impl Servient {
    pub fn consumer(&self) -> Option<&Consumer> {
        self.consumer.as_ref()
    }
    pub fn producer(&self) -> Option<&Producer> {
        self.producer.as_ref()
    }

    fn close(&mut self) {
        self.deployment.closed.store(true, Ordering::Release);
        self.cleanup.close();
    }

    /// Joins supervised services. The application owns its tasks, mounts
    /// and external SDKs. Retry on the same Servient after interruption.
    pub async fn shutdown(&mut self) -> Result<()> {
        self.close();
        self.cleanup.finish().await
    }
}

impl Drop for Servient {
    fn drop(&mut self) {
        self.close();
    }
}

pub(crate) struct Deployment {
    pub security: Arc<dyn Security>,
    closed: AtomicBool,
}

impl Deployment {
    fn check(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            Err(Failure::Retired)
        } else {
            Ok(())
        }
    }

    pub(crate) fn attach(self: &Arc<Self>, target: TargetConfig) -> Result<Arc<Access>> {
        self.check()?;
        Ok(Arc::new(Access {
            target,
            deployment: self.clone(),
            active: AtomicBool::new(false),
        }))
    }
}

/// Opaque equality for local policy and original return paths. Weak pointers
/// cannot keep a target or its credentials alive. No global ID allocator.
#[derive(Clone)]
pub struct Origin(Weak<Access>);
impl PartialEq for Origin {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}
impl Eq for Origin {}

/// Only the application holding this capability or the originating handle
/// may revoke a Consumer attachment. Deployment shutdown covers all of them.
#[derive(Clone)]
pub struct Revoker(Weak<Access>);
impl Revoker {
    pub fn revoke(&self) {
        if let Some(owner) = self.0.upgrade() {
            owner.revoke();
        }
    }
}

pub(crate) struct Access {
    target: TargetConfig,
    deployment: Arc<Deployment>,
    active: AtomicBool,
}

impl Access {
    pub(crate) fn origin(self: &Arc<Self>) -> Origin {
        Origin(Arc::downgrade(self))
    }
    pub(crate) fn revoker(self: &Arc<Self>) -> Revoker {
        Revoker(Arc::downgrade(self))
    }
    pub(crate) fn description(&self) -> &ThingDescription {
        &self.target.td
    }

    // Called once before the owner is returned. Never reactivate on reuse.
    pub(crate) fn activate(&self) -> Result<()> {
        self.deployment.check()?;
        self.active.store(true, Ordering::Release);
        Ok(())
    }
    pub(crate) fn check(&self) -> Result<()> {
        if !self.active.load(Ordering::Acquire) {
            return Err(Failure::Retired);
        }
        self.deployment.check()
    }
    pub(crate) fn revoke(&self) {
        self.active.store(false, Ordering::Release);
    }

    /// The final successful check accepts this local step. Revocation rejects
    /// subsequent admissions. Already accepted effects can still run later.
    pub(crate) fn authorize(
        self: &Arc<Self>,
        purpose: Purpose,
        path: &PreparedForm,
        peer: &Peer,
    ) -> Result<Grant> {
        self.check()?;
        let grant =
            self.deployment
                .security
                .authorize(purpose, self.origin(), &self.target, path, peer)?;
        self.check()?;
        Ok(grant)
    }
}

pub struct Exchange {
    pub(crate) owner: Arc<Access>,
    pub path: Arc<PreparedForm>,
    pub options: Options,
}

impl Exchange {
    pub(crate) fn new(
        owner: &Arc<Access>,
        path: Arc<PreparedForm>,
        mut options: Options,
    ) -> Result<Self> {
        if options.deadline <= std::time::Instant::now() {
            return Err(Failure::Deadline);
        }
        owner.check()?;
        if let Some(fixed) = owner.target.variables.get(&path.form.index) {
            for (name, value) in fixed {
                match options.variables.get(name) {
                    Some(actual) if actual != value => return Err(Failure::InvalidData),
                    Some(_) => (),
                    None => {
                        options.variables.insert(name.clone(), value.clone());
                    }
                }
            }
        }
        validate_variables(
            owner.description().interface(),
            &path.key,
            &options.variables,
        )?;
        Ok(Self {
            owner: owner.clone(),
            path,
            options,
        })
    }

    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }

    pub fn principal(&self) -> Option<&Name> {
        self.owner.target.principal.as_ref()
    }

    pub fn disclose(&self, peer: &Peer) -> Result<()> {
        self.owner
            .authorize(Purpose::Disclose, &self.path, peer)
            .map(drop)
    }

    pub fn target(&self) -> Result<Name> {
        let metadata = self.owner.description().metadata();
        let base = metadata
            .base
            .as_deref()
            .or(metadata.retrieved_from.as_deref());
        resolve(
            base,
            &self.owner.description().endpoint(&self.path.form).href,
            &self.options.variables,
        )
    }

    pub fn authorize(&self, destination: &Peer) -> Result<Grant> {
        if self.options.deadline <= std::time::Instant::now() {
            return Err(Failure::Deadline);
        }
        self.owner.authorize(Purpose::Send, &self.path, destination)
    }
}

fn resolve(base: Option<&str>, href: &str, variables: &Map<Value>) -> Result<Name> {
    todo!("expand RFC 6570 variables and resolve against the applicable base")
}

pub(crate) fn validate_variables(
    interface: &Interface,
    key: &Key,
    values: &Map<Value>,
) -> Result<()> {
    for name in values.keys() {
        let schema = interface.variable(key, name).ok_or(Failure::InvalidData)?;
        schema.check(super::data::Direction::ToThing, &values[name])?;
    }
    Ok(())
}
