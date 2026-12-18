use super::binding::*;
use super::description::{Form, Interface, ThingDescription};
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
    /// Select a supported conjunction for a Consumer. A Producer must
    /// preserve and honor the complete advertised formula or decline.
    /// Static eligibility does not authorize an individual operation.
    fn select(&self, role: Role, interface: &Interface, form: &Form) -> Result<Option<Vec<Name>>>;
    fn authorize(
        &self,
        purpose: Purpose,
        registration: u64,
        td: &ThingDescription,
        path: &PreparedForm,
        peer: &Peer,
    ) -> Result<Grant>;
}

pub struct Builder {
    pub executor: Arc<dyn Executor>,
    pub security: Arc<dyn Security>,
    pub codecs: Vec<Arc<dyn Codec>>,
    pub drivers: Vec<Arc<dyn Driver>>,
    pub clients: Vec<Arc<dyn ClientBinding>>,
    pub servers: Vec<Arc<dyn ServerBinding>>,
    pub max_active: usize,
    pub max_controls: usize,
}

pub struct Servient {
    runtime: Arc<Runtime>,
    consumer: Option<Consumer>,
    producer: Option<Producer>,
}

impl Builder {
    pub fn start(self) -> Result<Servient> {
        for (i, driver) in self.drivers.iter().enumerate() {
            if let Err(error) = driver.clone().start(self.executor.as_ref()) {
                for started in self.drivers[..=i].iter().rev() {
                    started.close();
                }
                return Err(error);
            }
        }
        let runtime = Arc::new(Runtime {
            security: self.security,
            codecs: self.codecs,
            drivers: self.drivers,
            max_active: self.max_active,
            max_controls: self.max_controls,
            executor: self.executor,
            state: Mutex::new(State {
                open: true,
                next: 1,
                active: 0,
                controls: 0,
            }),
        });
        let consumer = (!self.clients.is_empty()).then(|| Consumer {
            runtime: runtime.clone(),
            bindings: self.clients,
        });
        let producer = (!self.servers.is_empty()).then(|| Producer {
            runtime: runtime.clone(),
            bindings: self.servers,
        });
        Ok(Servient {
            runtime,
            consumer,
            producer,
        })
    }
}

impl Servient {
    pub fn executor(&self) -> &dyn Executor {
        self.runtime.executor.as_ref()
    }
    pub fn consumer(&self) -> Option<&Consumer> {
        self.consumer.as_ref()
    }
    pub fn producer(&self) -> Option<&Producer> {
        self.producer.as_ref()
    }

    /// Stop new work, ask each driver to release its resources and join all
    /// drivers. Suspended application futures may still hold local activities.
    pub async fn shutdown(self) -> Result<usize> {
        self.runtime.close();
        let mut result = Ok(());
        for driver in &self.runtime.drivers {
            result = result.and(driver.join().await);
        }
        result?;
        let state = self.runtime.state.lock().unwrap();
        Ok(state.active + state.controls)
    }
}

impl Drop for Servient {
    fn drop(&mut self) {
        self.runtime.close();
    }
}

struct State {
    open: bool,
    next: u64,
    active: usize,
    controls: usize,
}

pub(crate) struct Runtime {
    pub security: Arc<dyn Security>,
    pub codecs: Vec<Arc<dyn Codec>>,
    drivers: Vec<Arc<dyn Driver>>,
    max_active: usize,
    max_controls: usize,
    executor: Arc<dyn Executor>,
    state: Mutex<State>,
}

impl Runtime {
    fn close(&self) {
        {
            let mut state = self.state.lock().unwrap();
            if !state.open {
                return;
            }
            state.open = false;
        }
        for driver in self.drivers.iter().rev() {
            driver.close();
        }
    }

    pub fn register(self: &Arc<Self>, td: ThingDescription) -> Result<Arc<Registration>> {
        let mut state = self.state.lock().unwrap();
        if !state.open {
            return Err(Failure::Retired);
        }
        let id = state.next;
        state.next = id.checked_add(1).ok_or(Failure::Capacity)?;
        Ok(Arc::new(Registration {
            id,
            td,
            runtime: self.clone(),
            open: AtomicBool::new(false),
        }))
    }
}

/// One incarnation. A new registration for the same Thing never reuses this
/// identity. There is no table of inactive tasks or per-Thing call slots.
pub(crate) struct Registration {
    pub id: u64,
    pub td: ThingDescription,
    runtime: Arc<Runtime>,
    open: AtomicBool,
}

impl Registration {
    pub fn activate(&self) -> Result<()> {
        let state = self.runtime.state.lock().unwrap();
        if !state.open {
            return Err(Failure::Retired);
        }
        self.open.store(true, Ordering::Release);
        Ok(())
    }

    pub fn check(&self) -> Result<()> {
        if self.runtime.state.lock().unwrap().open && self.open.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(Failure::Retired)
        }
    }

    pub fn revoke(&self) {
        if self.open.swap(false, Ordering::AcqRel) {
            for driver in &self.runtime.drivers {
                driver.revoke(self.id);
            }
        }
    }

    pub fn enter(self: &Arc<Self>, control: bool) -> Result<Arc<Activity>> {
        let mut state = self.runtime.state.lock().unwrap();
        if !state.open || !self.open.load(Ordering::Acquire) {
            return Err(Failure::Retired);
        }
        // A full set of running calls must leave room for controls.
        let (used, limit) = if control {
            (&mut state.controls, self.runtime.max_controls)
        } else {
            (&mut state.active, self.runtime.max_active)
        };
        if *used >= limit {
            return Err(Failure::Capacity);
        }
        *used += 1;
        Ok(Arc::new(Activity {
            owner: self.clone(),
            control,
        }))
    }
}

pub struct Activity {
    owner: Arc<Registration>,
    control: bool,
}

impl Activity {
    pub fn registration(&self) -> u64 {
        self.owner.id
    }
    pub fn description(&self) -> &ThingDescription {
        &self.owner.td
    }
    pub fn check(&self) -> Result<()> {
        self.owner.check()
    }

    /// Called at the actual destination, including redirects, callbacks and
    /// control resources learned after invocation. Grants are never cached here.
    pub fn authorize(&self, purpose: Purpose, path: &PreparedForm, peer: &Peer) -> Result<Grant> {
        self.check()?;
        let grant = self.owner.runtime.security.authorize(
            purpose,
            self.owner.id,
            &self.owner.td,
            path,
            peer,
        )?;
        self.check()?;
        Ok(grant)
    }
}

impl Drop for Activity {
    fn drop(&mut self) {
        let mut state = self.owner.runtime.state.lock().unwrap();
        if self.control {
            state.controls -= 1;
        } else {
            state.active -= 1;
        }
    }
}

pub struct Exchange {
    pub activity: Arc<Activity>,
    pub path: Arc<PreparedForm>,
    pub options: Options,
}

impl Exchange {
    pub(crate) fn new(
        owner: &Arc<Registration>,
        path: Arc<PreparedForm>,
        options: Options,
    ) -> Result<Self> {
        if options.deadline <= std::time::Instant::now() {
            return Err(Failure::Deadline);
        }
        validate_variables(owner.td.interface(), &path, &options.variables)?;
        Ok(Self {
            activity: owner.enter(path.key.op.is_control())?,
            path,
            options,
        })
    }

    pub fn target(&self) -> Result<Name> {
        let identity = self.activity.description().identity();
        let base = identity
            .base
            .as_deref()
            .or(identity.retrieved_from.as_deref());
        resolve(base, &self.path.form.href, &self.options.variables)
    }

    pub fn authorize(&self, destination: &Peer) -> Result<Grant> {
        if self.options.deadline <= std::time::Instant::now() {
            return Err(Failure::Deadline);
        }
        self.activity
            .authorize(Purpose::Send, &self.path, destination)
    }
}

fn resolve(base: Option<&str>, href: &str, variables: &Map<Value>) -> Result<Name> {
    todo!("expand RFC 6570 variables and resolve against the applicable base")
}

fn validate_variables(
    interface: &Interface,
    path: &PreparedForm,
    values: &Map<Value>,
) -> Result<()> {
    for name in values.keys() {
        let schema = interface
            .variable(&path.key, name)
            .ok_or(Failure::InvalidData)?;
        schema.check(super::data::Direction::ToThing, &values[name])?;
    }
    Ok(())
}
