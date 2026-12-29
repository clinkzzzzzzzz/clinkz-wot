//! Private agreement between an HTTP invocation, an RPC query and an
//! HTTP cancellation. All three use the exact returned job URI as identity.
use super::*;
use adapters::ActionProfile;
use std::sync::Mutex;
use wot::retained::{
    Exchange, Origin, QueryResult,
    binding::*,
    producer::{Incoming, Ingress, Job},
};

/// Both services qualify the actual account and protect their own handoff.
/// The RPC target is the selected query Form. The URI is just an operand.
pub trait Rpc: Send + Sync {
    fn supports(&self, query: &PreparedForm, account: &Name) -> Result<bool>;
    fn status<'a>(
        &'a self,
        call: &'a Exchange,
        account: &'a Name,
        job_uri: &'a Name,
    ) -> BoxFuture<'a, Outcome<QueryResult>>;
}

/// DELETE addresses the returned URI. Require an allowed audience and
/// correlation with the invocation before applying credentials or sending.
pub trait HttpCancel: Send + Sync {
    fn supports(&self, cancel: &PreparedForm, account: &Name) -> Result<bool>;
    fn delete<'a>(
        &'a self,
        call: &'a Exchange,
        account: &'a Name,
        job_uri: &'a Name,
    ) -> BoxFuture<'a, Outcome<Reply>>;
}

pub struct JobProfile {
    /// This private convention authenticates the returned location separately
    /// from the body. Verify the actual association before retaining it.
    pub verify_location: fn(&Exchange, &str, &str) -> Result<()>,
    pub profile: Name,
    pub invoke: Name,
    pub query: Name,
    pub cancel: Name,
    pub rpc: Arc<dyn Rpc>,
    pub http: Arc<dyn HttpCancel>,
}

impl JobProfile {
    fn accepts(&self, start: &PreparedForm) -> bool {
        start.description().profiles().contains(&self.profile)
            && start.form().href() == self.invoke.as_ref()
            && start.form().variables().is_empty()
    }
}

impl ActionProfile for JobProfile {
    fn supports(&self, family: &Family<'_>, account: &Name) -> Result<bool> {
        if !self.accepts(family.start) {
            return Ok(false);
        }
        for path in family.controls {
            if !path.form().variables().is_empty() {
                return Ok(false);
            }
            let address = path.form().href();
            let ok = match path.key().op {
                Operation::QueryAction => {
                    address == self.query.as_ref() && self.rpc.supports(path, account)?
                }
                Operation::CancelAction => {
                    address == self.cancel.as_ref() && self.http.supports(path, account)?
                }
                _ => false,
            };
            if !ok {
                return Ok(false);
            }
        }
        Ok(true)
    }
    fn retain(
        self: Arc<Self>,
        call: &Exchange,
        uri: Name,
        account: Name,
        _: Option<&Reply>,
    ) -> Result<Control> {
        (self.verify_location)(call, &account, &uri)?;
        Ok(Control::Independent(Box::new(RemoteJob {
            profile: self,
            uri,
            account,
        })))
    }
}

struct RemoteJob {
    profile: Arc<JobProfile>,
    uri: Name,
    account: Name,
}
impl ActionControl for RemoteJob {
    fn query(&self, call: Exchange) -> BoxFuture<'_, Outcome<QueryResult>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
            self.profile
                .rpc
                .status(&call, &self.account, &self.uri)
                .await
        })
    }
    fn cancel(&self, call: Exchange) -> BoxFuture<'_, Outcome<Reply>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
            self.profile
                .http
                .delete(&call, &self.account, &self.uri)
                .await
        })
    }
}

// Cooperating server methods return clones of this same Arc as their resolver.
// The application, independently of the Consumer, owns expiry and job storage.
impl Resolver for Jobs {
    fn connects(&self, start: &PreparedForm, control: &PreparedForm) -> bool {
        let endpoint = control.form().href();
        self.profile.accepts(start)
            && control.form().variables().is_empty()
            && match control.key().op {
                Operation::QueryAction => endpoint == self.profile.query.as_ref(),
                Operation::CancelAction => endpoint == self.profile.cancel.as_ref(),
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
    principal: (Name, Name),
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
        peer: &Peer,
        action: Name,
        job: Arc<dyn Job>,
    ) -> Result<()> {
        let Peer::Authenticated {
            issuer, subject, ..
        } = peer
        else {
            return Err(Failure::Denied);
        };
        let mut entries = self.entries.lock().unwrap();
        if entries.contains_key(&uri) {
            return Err(Failure::Conflict);
        }
        entries.insert(
            uri,
            Entry {
                owner,
                principal: (issuer.clone(), subject.clone()),
                action,
                job,
            },
        );
        Ok(())
    }

    /// Both publishers use the authenticated principal in the same namespace.
    pub fn resolve(&self, ingress: &Ingress, peer: &Peer, uri: &str) -> Result<Incoming> {
        let entries = self.entries.lock().unwrap();
        let entry = entries.get(uri).ok_or(Failure::Retired)?;
        let key = ingress.path().key();
        let Peer::Authenticated {
            issuer, subject, ..
        } = peer
        else {
            return Err(Failure::Denied);
        };
        if entry.owner != ingress.origin()
            || &entry.principal.0 != issuer
            || &entry.principal.1 != subject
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
