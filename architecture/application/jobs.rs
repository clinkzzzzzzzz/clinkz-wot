//! Private agreement between an HTTP invocation, an RPC query and an
//! HTTP cancellation. All three use the exact returned job URI as identity.
use super::*;
use adapters::ActionProfile;
use std::sync::Mutex;
use wot::host::{
    Error, QueryResult, TargetConfig,
    binding::*,
    data::Payload,
    producer::{Incoming, Ingress, Job},
    runtime::{Exchange, Grant, Origin},
};

/// Each adapter qualifies its own vocabulary, credentials and representations.
pub trait Rpc: Send + Sync {
    fn supports(&self, target: &TargetConfig, query: &PreparedForm) -> bool;
    fn status<'a>(
        &'a self,
        call: &'a Exchange,
        grant: Grant,
        job_uri: Name,
    ) -> BoxFuture<'a, Outcome<QueryResult>>;
}

pub trait HttpCancel: Send + Sync {
    fn supports(&self, target: &TargetConfig, cancel: &PreparedForm) -> bool;
    fn delete<'a>(
        &'a self,
        call: &'a Exchange,
        peer: Peer,
        grant: Grant,
    ) -> BoxFuture<'a, Outcome<Reply>>;
}

pub struct JobProfile {
    pub profile: Name,
    pub invoke: Name,
    pub query: Name,
    pub cancel: Name,
    pub rpc: Arc<dyn Rpc>,
    pub http: Arc<dyn HttpCancel>,
}

impl ActionProfile for JobProfile {
    fn accepts(&self, target: &TargetConfig, start: &PreparedForm) -> bool {
        target.td.interface().profiles.contains(&self.profile)
            && target.td.endpoint(&start.form).href == self.invoke
    }

    fn supports(
        &self,
        target: &TargetConfig,
        start: &PreparedForm,
        control: &PreparedForm,
    ) -> bool {
        let endpoint = &target.td.endpoint(&control.form).href;
        self.accepts(target, start)
            && match control.key.op {
                Operation::QueryAction => {
                    endpoint == &self.query && self.rpc.supports(target, control)
                }
                Operation::CancelAction => {
                    endpoint == &self.cancel && self.http.supports(target, control)
                }
                _ => false,
            }
    }

    fn retain(self: Arc<Self>, uri: Name, principal: Name) -> Box<dyn ActionControl> {
        Box::new(RemoteJob {
            profile: self,
            uri,
            principal,
        })
    }
}

struct RemoteJob {
    profile: Arc<JobProfile>,
    uri: Name,
    principal: Name,
}

impl ActionControl for RemoteJob {
    fn query(&self, call: Exchange) -> BoxFuture<'_, Outcome<QueryResult>> {
        Box::pin(async move {
            // RPC service is the destination. The status URI is an operand.
            let peer = Peer {
                principal: self.principal.clone(),
                endpoint: call.target().map_err(Error::before)?,
            };
            let grant = call.authorize(&peer).map_err(Error::before)?;
            let result = self
                .profile
                .rpc
                .status(&call, grant, self.uri.clone())
                .await?;
            let id = result.reply.response;
            call.path
                .validate_reply(
                    call.description().interface(),
                    Payload::Query(result.status.as_ref()),
                    &result.reply,
                )
                .and_then(|_| call.disclose(&peer))
                .map_err(|cause| id.failed(cause))?;
            Ok(result)
        })
    }

    fn cancel(&self, call: Exchange) -> BoxFuture<'_, Outcome<Reply>> {
        Box::pin(async move {
            // This profile authorizes DELETE at the returned URI itself.
            let peer = Peer {
                principal: self.principal.clone(),
                endpoint: self.uri.clone(),
            };
            let grant = call.authorize(&peer).map_err(Error::before)?;
            let reply = self.profile.http.delete(&call, peer.clone(), grant).await?;
            call.path
                .validate_reply(call.description().interface(), Payload::Control, &reply)
                .and_then(|_| call.disclose(&peer))
                .map_err(|cause| reply.response.failed(cause))?;
            Ok(reply)
        })
    }
}

// Cooperating server methods return clones of this same Arc as their resolver.
// The application, independently of the Consumer, owns expiry and job storage.
impl Resolver for Jobs {
    fn connects(
        &self,
        target: &TargetConfig,
        start: &PreparedForm,
        control: &PreparedForm,
    ) -> bool {
        let endpoint = &target.td.endpoint(&control.form).href;
        self.profile.accepts(target, start)
            && match control.key.op {
                Operation::QueryAction => endpoint == &self.profile.query,
                Operation::CancelAction => endpoint == &self.profile.cancel,
                _ => false,
            }
    }
}

pub struct Jobs {
    profile: Arc<JobProfile>,
    entries: Mutex<Map<Entry>>,
}

struct Entry {
    owner: Origin,
    principal: Name,
    action: Name,
    job: Arc<dyn Job>,
}

impl Jobs {
    pub fn new(profile: Arc<JobProfile>) -> Arc<Self> {
        Arc::new(Self {
            profile,
            entries: Mutex::new(Map::new()),
        })
    }
    /// The invoking publisher supplies a fresh, never-reused status URI.
    /// Retain the accepted job before disclosing the URI in its ReturnPath.
    pub fn retain(
        self: &Arc<Self>,
        uri: Name,
        owner: Origin,
        principal: Name,
        action: Name,
        job: Arc<dyn Job>,
    ) -> Result<()> {
        let mut entries = self.entries.lock().unwrap();
        if entries.contains_key(&uri) {
            return Err(Failure::Conflict);
        }
        entries.insert(
            uri,
            Entry {
                owner,
                principal,
                action,
                job,
            },
        );
        Ok(())
    }

    /// Both publishers use the authenticated principal in the same namespace.
    pub fn resolve(&self, ingress: &Ingress, principal: &Name, uri: &str) -> Result<Incoming> {
        let entries = self.entries.lock().unwrap();
        let entry = entries.get(uri).ok_or(Failure::Retired)?;
        let key = &ingress.path.key;
        if entry.owner != ingress.origin()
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

    /// The application expires entries or removes them on withdrawal. Physical cancellation is separate.
    pub fn forget(&self, uri: &str) {
        let removed = self.entries.lock().unwrap().remove(uri);
        drop(removed);
    }
}
