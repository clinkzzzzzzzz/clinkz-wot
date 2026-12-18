use super::binding::*;
use super::description::{Interface, ThingDescription};
use super::*;
use std::sync::{
    Mutex,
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
    fn supports(&self, role: Role, instance: &Instance, path: &PreparedForm) -> Result<bool>;
    fn authorize(
        &self,
        purpose: Purpose,
        registration: RegistrationId,
        instance: &Instance,
        path: &PreparedForm,
        peer: &Peer,
    ) -> Result<Grant>;
}

pub struct Builder {
    preparation: Arc<Preparation>,
    clients: Vec<Arc<dyn ClientBinding>>,
    servers: Vec<Arc<dyn ServerBinding>>,
    managed: Vec<(Box<dyn Facility>, Arc<dyn Executor>)>,
}

/// Only role preparation needs to discover codecs.
pub(crate) struct Preparation {
    pub deployment: Arc<Deployment>,
    pub codecs: Vec<Arc<dyn Codec>>,
}

impl Builder {
    pub fn new(security: Arc<dyn Security>, codecs: Vec<Arc<dyn Codec>>) -> Self {
        let deployment = Arc::new(Deployment {
            security,
            draining: AtomicBool::new(false),
            lifetime: Lifetime::default(),
        });
        Self {
            preparation: Arc::new(Preparation { deployment, codecs }),
            clients: vec![],
            servers: vec![],
            managed: vec![],
        }
    }

    /// Direct bindings own their progress or use an externally managed SDK.
    pub fn client(mut self, client: impl ClientBinding + 'static) -> Self {
        self.clients.push(Arc::new(client));
        self
    }
    pub fn server(mut self, server: impl ServerBinding + 'static) -> Self {
        self.servers.push(Arc::new(server));
        self
    }
    pub fn manage(
        mut self,
        facility: impl Facility + 'static,
        executor: Arc<dyn Executor>,
    ) -> Self {
        self.managed.push((Box::new(facility), executor));
        self
    }

    pub async fn start(mut self) -> std::result::Result<Servient, StartError> {
        let mut cleanup = Shutdown::default();
        for (facility, executor) in self.managed {
            cleanup.pending.push(facility);
            let current = cleanup.pending.last_mut().unwrap();
            match current.start(executor).await {
                Ok(bindings) => {
                    self.clients.extend(bindings.client);
                    self.servers.extend(bindings.server);
                }
                Err(cause) => {
                    drop((self.clients, self.servers));
                    let incomplete = cleanup.finish().await.err().map(|error| (error, cleanup));
                    return Err(StartError { cause, incomplete });
                }
            }
        }
        let consumer = (!self.clients.is_empty()).then(|| Consumer {
            preparation: self.preparation.clone(),
            bindings: self.clients,
        });
        let producer = (!self.servers.is_empty()).then(|| Producer {
            preparation: self.preparation.clone(),
            bindings: self.servers,
        });
        Ok(Servient {
            deployment: self.preparation.deployment.clone(),
            consumer,
            producer,
            cleanup,
        })
    }
}

pub struct StartError {
    pub cause: Failure,
    /// Retry finish before reusing resources whose release is uncertain.
    pub incomplete: Option<(Failure, Shutdown)>,
}

#[derive(Default)]
pub struct Shutdown {
    pending: Vec<Box<dyn Facility>>,
    closing: bool,
}

impl Shutdown {
    fn close(&mut self) {
        if !self.closing {
            self.closing = true;
            for facility in self.pending.iter().rev() {
                facility.close();
            }
        }
    }

    pub async fn finish(&mut self) -> Result<()> {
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

    /// Proposed graceful path. Existing handles can still stop and cancel.
    pub fn drain(&self) {
        self.deployment.draining.store(true, Ordering::Release);
    }

    fn close(&mut self) {
        self.deployment.lifetime.close();
        self.cleanup.close();
    }

    /// Joins supervised facilities. The application owns its tasks, mounts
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

// Only live resources needing a synchronous retirement signal install hooks.
// Remove on detach. Invoke outside the lock, including on deployment closure.
type Detach = Arc<dyn Fn() + Send + Sync>;
#[derive(Default)]
struct Lifetime {
    closed: AtomicBool,
    hooks: Mutex<BTreeMap<usize, Detach>>,
}

impl Lifetime {
    fn check(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            Err(Failure::Retired)
        } else {
            Ok(())
        }
    }
    fn watch(&self, id: usize, detach: Detach) -> Result<()> {
        let mut hooks = self.hooks.lock().unwrap();
        self.check()?;
        hooks.insert(id, detach);
        Ok(())
    }
    fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let hooks = std::mem::take(&mut *self.hooks.lock().unwrap());
        for detach in hooks.into_values() {
            detach();
        }
    }
}

pub(crate) struct Deployment {
    pub security: Arc<dyn Security>,
    draining: AtomicBool,
    lifetime: Lifetime,
}

impl Deployment {
    fn admit(&self, control: bool) -> Result<()> {
        self.lifetime.check()?;
        if !control && self.draining.load(Ordering::Acquire) {
            return Err(Failure::Retired);
        }
        Ok(())
    }
    pub(crate) fn register(self: &Arc<Self>, instance: Instance) -> Result<Arc<Registration>> {
        self.admit(false)?;
        Ok(Arc::new(Registration {
            instance,
            deployment: self.clone(),
            active: AtomicBool::new(false),
            lifetime: Lifetime::default(),
        }))
    }
}

/// Opaque identity scoped to the original allocation, including across Servients.
#[derive(Clone)]
pub struct RegistrationId(std::sync::Weak<Registration>);
impl PartialEq for RegistrationId {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}
impl Eq for RegistrationId {}

pub struct Registration {
    pub instance: Instance,
    deployment: Arc<Deployment>,
    active: AtomicBool,
    lifetime: Lifetime,
}

impl Registration {
    pub fn id(self: &Arc<Self>) -> RegistrationId {
        RegistrationId(Arc::downgrade(self))
    }
    pub fn description(&self) -> &ThingDescription {
        &self.instance.td
    }

    pub(crate) fn activate(&self) -> Result<()> {
        self.deployment.admit(false)?;
        self.active.store(true, Ordering::Release);
        Ok(())
    }

    pub(crate) fn admit(&self, control: bool) -> Result<()> {
        self.deployment.admit(control)?;
        if !self.active.load(Ordering::Acquire) {
            return Err(Failure::Retired);
        }
        self.lifetime.check()
    }
    pub fn check(&self) -> Result<()> {
        self.admit(true)
    }
    pub(crate) fn revoke(&self) {
        self.lifetime.close();
    }

    /// The same idempotent detach may run on either closure. Capture the
    /// specific receiver or job, without a strong reference to this owner.
    pub fn on_retire(self: &Arc<Self>, detach: impl Fn() + Send + Sync + 'static) -> Result<Watch> {
        let detach: Detach = Arc::new(detach);
        let watch = Watch {
            owner: self.clone(),
            detach: detach.clone(),
        };
        let id = watch.id();
        self.lifetime.watch(id, detach.clone())?;
        self.deployment.lifetime.watch(id, detach)?;
        Ok(watch)
    }

    /// Reject withdrawal observed during policy evaluation. A grant permits
    /// local acceptance at this check. Already accepted effects may run later.
    pub fn authorize(
        self: &Arc<Self>,
        purpose: Purpose,
        path: &PreparedForm,
        peer: &Peer,
    ) -> Result<Grant> {
        self.check()?;
        let grant =
            self.deployment
                .security
                .authorize(purpose, self.id(), &self.instance, path, peer)?;
        self.check()?;
        Ok(grant)
    }
}

pub struct Watch {
    owner: Arc<Registration>,
    detach: Detach,
}
impl Watch {
    fn id(&self) -> usize {
        // The watch keeps this allocation alive until both entries are gone.
        Arc::as_ptr(&self.detach) as *const () as usize
    }
}
impl Drop for Watch {
    fn drop(&mut self) {
        for lifetime in [&self.owner.lifetime, &self.owner.deployment.lifetime] {
            let removed = lifetime.hooks.lock().unwrap().remove(&self.id());
            drop(removed);
        }
    }
}

pub struct Exchange {
    pub owner: Arc<Registration>,
    pub path: Arc<PreparedForm>,
    pub options: Options,
}

impl Exchange {
    pub(crate) fn new(
        owner: &Arc<Registration>,
        path: Arc<PreparedForm>,
        mut options: Options,
    ) -> Result<Self> {
        if options.deadline <= std::time::Instant::now() {
            return Err(Failure::Deadline);
        }
        owner.admit(path.key.op.is_control())?;
        if let Some(fixed) = owner.instance.variables.get(&path.form.index) {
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

    pub fn target(&self) -> Result<Name> {
        let identity = self.owner.description().identity();
        let base = identity
            .base
            .as_deref()
            .or(identity.retrieved_from.as_deref());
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
