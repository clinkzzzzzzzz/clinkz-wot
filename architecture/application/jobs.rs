//! Optional integration supplied by this application. Its service accepts the
//! entire returned HTTP status URI as the key of a job. This is a private
//! profile agreement. Generic HTTP and arbitrary RPC Forms have no such link.
use super::*;
use adapters::StatusResource;
use std::sync::Mutex;
use wot::host::{
    Instance, Status,
    binding::*,
    description::Interface,
    producer::{Incoming, Ingress, Job},
    runtime::{Exchange, Grant, Purpose, Registration, RegistrationId, Watch},
};

pub struct JobProfile {
    service: Name,
    actions: Arc<Correlation<StatusResource>>,
}

impl JobProfile {
    pub fn new(profile: Name, invoke: Name, service: Name, cancel: Name) -> Self {
        let query = service.clone();
        let actions = Arc::new(Correlation::new(move |instance, start, control| {
            let td = &instance.td;
            let endpoint = &td.endpoint(&control.form).href;
            td.interface().profiles.contains(&profile)
                && td.endpoint(&start.form).href == invoke
                && match control.key.op {
                    Operation::QueryAction => endpoint == &query,
                    Operation::CancelAction => endpoint == &cancel,
                    _ => false,
                }
        }));
        Self { service, actions }
    }

    pub fn install<P: Send + Sync + 'static>(
        &self,
        config: Builder,
        pool: Arc<P>,
        principal: Name,
        rpc: Arc<dyn Rpc>,
    ) -> Builder {
        let http = Http {
            pool,
            principal: principal.clone(),
            actions: Some(self.actions.clone()),
        };
        let query = Query {
            rpc,
            actions: self.actions.clone(),
            service: self.service.clone(),
            principal,
        };
        config.client(http).client(query)
    }
}

/// The SDK adapter uses the selected Query representation, including
/// validation of the final Action output, and reports the actual effect.
pub trait Rpc: Send + Sync {
    fn status<'a>(
        &'a self,
        call: &'a Exchange,
        grant: Grant,
        job_uri: Name,
    ) -> BoxFuture<'a, Outcome<Status>>;
}

struct Query {
    rpc: Arc<dyn Rpc>,
    actions: Arc<Correlation<StatusResource>>,
    service: Name,
    principal: Name,
}

impl ClientBinding for Query {
    fn compile(
        self: Arc<Self>,
        _: &Interface,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ClientMapping>>> {
        if path.key.op != Operation::QueryAction {
            return Ok(None);
        }
        Ok(Some(self))
    }
}

impl ClientMapping for Query {
    fn bind(
        self: Arc<Self>,
        instance: &Instance,
        path: &PreparedForm,
    ) -> Result<Option<ClientRoute>> {
        if instance.td.endpoint(&path.form).href != self.service {
            return Ok(None);
        }
        let domain = self.actions.domain();
        Ok(Some(ClientRoute::Control(self, domain)))
    }
}

impl Control for Query {
    fn run(
        &self,
        call: Exchange,
        reference: Continuation,
        _: Option<Value>,
    ) -> BoxFuture<'_, Outcome<Controlled>> {
        Box::pin(async move {
            let job = self.actions.recover(reference)?;
            let peer = Peer {
                principal: call
                    .owner
                    .instance
                    .principal
                    .clone()
                    .unwrap_or_else(|| self.principal.clone()),
                endpoint: self.service.clone(),
            };
            let grant = call.authorize(&peer)?;
            let status = self.rpc.status(&call, grant, job.uri.clone()).await?;
            call.owner
                .authorize(Purpose::Disclose, &call.path, &peer)
                .map_err(|cause| wot::host::Error {
                    cause,
                    effect: wot::Effect::Confirmed,
                    branch: None,
                })?;
            Ok(Controlled::Status(status))
        })
    }
}

// On the Producer side the cooperating publishers share this application
// directory. Each server mapping offers its domain when binding the route.
pub struct Jobs {
    profile: JobProfile,
    entries: Mutex<Map<Entry>>,
}

struct Entry {
    owner: RegistrationId,
    principal: Name,
    action: Name,
    job: Arc<dyn Job>,
    _retirement: Watch,
}

impl Jobs {
    pub fn new(profile: JobProfile) -> Arc<Self> {
        Arc::new(Self {
            profile,
            entries: Mutex::new(Map::new()),
        })
    }
    pub fn route(&self, method: Arc<dyn ServerMethod>) -> ServerRoute {
        ServerRoute {
            method,
            domain: Some(self.profile.actions.domain()),
        }
    }

    /// The invoking publisher supplies a fresh, never-reused status URI.
    /// Retain the accepted job before disclosing the URI in its ReturnPath.
    pub fn retain(
        self: &Arc<Self>,
        uri: Name,
        owner: &Arc<Registration>,
        principal: Name,
        action: Name,
        job: Arc<dyn Job>,
    ) -> Result<()> {
        let directory = Arc::downgrade(self);
        let key = uri.clone();
        let mut entries = self.entries.lock().unwrap();
        if entries.contains_key(&uri) {
            return Err(Failure::Conflict);
        }
        let watch = owner.on_retire(move || {
            if let Some(directory) = directory.upgrade() {
                directory.forget(&key);
            }
        })?;
        entries.insert(
            uri,
            Entry {
                owner: owner.id(),
                principal,
                action,
                job,
                _retirement: watch,
            },
        );
        Ok(())
    }

    /// Both publishers use the authenticated principal in the same namespace.
    pub fn resolve(&self, ingress: &Ingress, principal: &Name, uri: &str) -> Result<Incoming> {
        let entries = self.entries.lock().unwrap();
        let entry = entries.get(uri).ok_or(Failure::Retired)?;
        let key = &ingress.path.key;
        if entry.owner != ingress.registration()
            || &entry.principal != principal
            || key.name.as_ref() != Some(&entry.action)
        {
            return Err(Failure::Denied);
        }
        match key.op {
            Operation::QueryAction => Ok(Incoming::Query(entry.job.clone())),
            Operation::CancelAction => Ok(Incoming::Cancel(entry.job.clone())),
            _ => Err(Failure::Unsupported),
        }
    }

    /// Expiry or retirement removes local access. Physical cancellation is separate.
    pub fn forget(&self, uri: &str) {
        let removed = self.entries.lock().unwrap().remove(uri);
        drop(removed);
    }
}
