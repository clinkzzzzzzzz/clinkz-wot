//! Configured roles share closure. No local caller identities or policy service.
use super::binding::*;
use super::*;
use std::sync::{
    Weak,
    atomic::{AtomicBool, Ordering},
};

/// Inbound facts supplied by the trusted mapping. Distinguish the authenticated
/// entity from any unverified end-user name carried in application data.
#[derive(Clone)]
pub enum Peer {
    Anonymous {
        endpoint: Name,
    },
    Authenticated {
        endpoint: Name,
        issuer: Name,
        subject: Name,
    },
}

pub struct Builder {
    preparation: Preparation,
    clients: Vec<Arc<dyn ClientBinding>>,
    servers: Vec<Arc<dyn ServerBinding>>,
}

/// A single bounded diagnostic. Form is the TD occurrence index. For group
/// failures this locates a representative, not necessarily a unique culprit.
#[derive(Clone, Copy, Debug)]
pub struct Refusal {
    pub role: crate::Role,
    pub operation: Operation,
    pub form: usize,
    pub obligation: Obligation,
    pub cause: Failure,
}

#[derive(Clone, Copy, Debug)]
pub enum Obligation {
    Family,
    Behavior,
    Provider,
    Correlation,
    Reservation,
}

pub(crate) struct Preparation {
    pub steps: usize,
    pub report: Option<Arc<dyn Fn(Refusal) + Send + Sync>>,
    pub scope: Arc<Run>,
    pub codecs: Vec<Arc<dyn Codec>>,
}

impl Builder {
    pub fn new(codecs: Vec<Arc<dyn Codec>>) -> Self {
        let scope = Arc::new(Run {
            closed: AtomicBool::new(false),
        });
        Self {
            preparation: Preparation {
                scope,
                codecs,
                steps: 65_536,
                report: None,
            },
            clients: vec![],
            servers: vec![],
        }
    }
    /// One fresh allowance per complete selection. This bounds search units,
    /// not time, document processing, byte storage or provider internals.
    pub fn selection_limit(mut self, steps: usize) -> Self {
        self.preparation.steps = steps;
        self
    }
    pub fn on_refusal(mut self, report: impl Fn(Refusal) + Send + Sync + 'static) -> Self {
        self.preparation.report = Some(Arc::new(report));
        self
    }
    pub fn client(mut self, binding: impl ClientBinding + 'static) -> Self {
        self.clients.push(Arc::new(binding));
        self
    }
    pub fn server(mut self, binding: impl ServerBinding + 'static) -> Self {
        self.servers.push(Arc::new(binding));
        self
    }

    /// Existing SDKs keep their own progress and shutdown arrangements.
    pub fn build(self) -> Servient {
        let preparation = Arc::new(self.preparation);
        let consumer = (!self.clients.is_empty()).then(|| Consumer {
            preparation: preparation.clone(),
            reusable: self.clients.iter().all(|b| b.reusable()),
            bindings: self.clients,
        });
        let producer = (!self.servers.is_empty()).then(|| Producer {
            preparation: preparation.clone(),
            reusable: self.servers.iter().all(|b| b.reusable()),
            bindings: self.servers,
        });
        Servient {
            scope: preparation.scope.clone(),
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
            self.cleanup.pending.push(Joining {
                service,
                joined: false,
            });
            let current = self.cleanup.pending.last_mut().unwrap();
            builder = match current.service.start(builder).await {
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

struct Joining {
    service: Box<dyn Managed>,
    joined: bool,
}

#[derive(Default)]
struct Shutdown {
    pending: Vec<Joining>,
    closing: bool,
}

impl Shutdown {
    fn close(&mut self) {
        if !self.closing {
            self.closing = true;
            for service in self.pending.iter().rev() {
                service.service.close();
            }
        }
    }

    async fn finish(&mut self) -> Result<()> {
        self.close();
        // A client may need its driver's join to be polled. Signal every
        // closure first, then poll all joins. A cancelled wait preserves each
        // completed flag in the owner and drops only the borrowed observers.
        let mut result = Ok(());
        {
            let mut joins: Vec<_> = self
                .pending
                .iter_mut()
                .rev()
                .filter(|entry| !entry.joined)
                .map(|entry| (&mut entry.joined, entry.service.join()))
                .collect();
            std::future::poll_fn(|cx| {
                joins.retain_mut(|(joined, join)| {
                    match join.as_mut().poll(cx) {
                        std::task::Poll::Pending => return true,
                        std::task::Poll::Ready(Ok(())) => **joined = true,
                        std::task::Poll::Ready(Err(e)) => result = result.and(Err(e)),
                    }
                    false
                });
                if joins.is_empty() {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
        }
        self.pending.retain(|entry| !entry.joined);
        result
    }
}

impl Drop for Shutdown {
    fn drop(&mut self) {
        self.close();
    }
}

pub struct Servient {
    scope: Arc<Run>,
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
        self.scope.closed.store(true, Ordering::Release);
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

/// Shared even by continuations that outlive their initiating handle.
pub(crate) struct Run {
    closed: AtomicBool,
}

impl Run {
    pub(crate) fn check(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            Err(Failure::Retired)
        } else {
            Ok(())
        }
    }
    pub(crate) fn stage(self: &Arc<Self>, target: Arc<Fixed>) -> Result<Arc<Access>> {
        self.check()?;
        Ok(Arc::new(Access {
            target,
            scope: self.clone(),
            active: AtomicBool::new(false),
        }))
    }
}

/// Opaque equality for original registrations and return paths. Weak pointers
/// cannot keep a target alive. No global ID allocator.
#[derive(Clone)]
pub struct Origin(Weak<Access>);
impl PartialEq for Origin {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}
impl Eq for Origin {}

/// Only the application holding this capability or the originating handle
/// may revoke a Consumer attachment. Servient shutdown covers all of them.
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
    pub(super) target: Arc<Fixed>,
    scope: Arc<Run>,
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
        self.scope.check()?;
        self.active.store(true, Ordering::Release);
        Ok(())
    }
    pub(crate) fn check(&self) -> Result<()> {
        if !self.active.load(Ordering::Acquire) {
            return Err(Failure::Retired);
        }
        self.scope.check()
    }
    pub(crate) fn revoke(&self) {
        self.active.store(false, Ordering::Release);
    }
}

/// The binding gets the actual merged ordinary operands. Credential slots,
/// expansion and destination trust stay with the selected mapping.
pub struct Exchange {
    pub(crate) owner: Arc<Access>,
    pub(crate) path: Arc<PreparedForm>,
    pub(crate) options: Options,
}

impl Exchange {
    pub(crate) fn new(
        owner: &Arc<Access>,
        path: Arc<PreparedForm>,
        mut options: Options,
    ) -> Result<Self> {
        owner.check()?;
        if options.deadline <= std::time::Instant::now() {
            return Err(Failure::Deadline);
        }
        owner.target.merge(path.form(), &mut options.variables)?;
        Ok(Self {
            owner: owner.clone(),
            path,
            options,
        })
    }
    pub fn path(&self) -> &PreparedForm {
        &self.path
    }
    pub fn options(&self) -> &Options {
        &self.options
    }
    pub fn description(&self) -> &ThingDescription {
        self.owner.description()
    }
    /// Last successful check accepts this local step. Later retirement does
    /// not recall a committed step, wake a pending future or cancel on wire.
    pub fn admit(&self) -> Result<()> {
        if self.options.deadline <= std::time::Instant::now() {
            return Err(Failure::Deadline);
        }
        self.owner.check()
    }
}
