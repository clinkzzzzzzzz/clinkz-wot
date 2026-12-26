use super::*;

/// An explicit profile relates the original returned job URI to all proposed
/// controls. It must qualify the tuple under the same service association.
pub trait ActionProfile: Send + Sync {
    fn supports(&self, family: &Family<'_>, account: &Name) -> Result<bool>;
    /// Check the actual account, original invocation, response evidence and
    /// audience. Only issue Independent when the body is unnecessary proof.
    fn retain(
        self: Arc<Self>,
        call: &Exchange,
        uri: Name,
        account: Name,
        acknowledgement: Option<&Reply>,
    ) -> Result<Control>;
}

pub struct Http<P> {
    pub pool: Arc<P>,
    pub actions: Option<Arc<dyn ActionProfile>>,
}

/// The configured pool owns account selection and credential custody.
/// Qualification includes the Form's complete security expression, scopes,
/// protected slots, audience, representations, operation and fixed variables.
/// None means unsupported. Never downgrade a denial to a different mechanism.
pub trait Pool: Send + Sync {
    fn qualify(&self, family: &Family<'_>, method: &str) -> Result<Option<Arc<dyn HttpService>>>;
}

/// A bound service can retain shared compiled templates or a native client.
/// Expand against this individual, apply protected values privately, and
/// enforce the actual destination and deadline again on redirects and retries.
pub trait HttpService: Send + Sync {
    fn account(&self) -> &Name;
    fn input(&self, _path: &PreparedForm, _name: &str) -> Input {
        Input::Optional
    }
    fn confines(
        &self,
        _path: &PreparedForm,
        _scope: &Scope,
        _name: &str,
        _value: &Value,
    ) -> Result<bool> {
        Ok(false)
    }
    /// Explicit GET profile using one comma-separated ordinary variable.
    fn member_variable(&self) -> Option<Name> {
        None
    }
    fn exchange<'a>(
        &'a self,
        call: &'a Exchange,
        payload: HttpPayload,
    ) -> BoxFuture<'a, Outcome<HttpReply>>;
}

/// The only request representation. Expand a derived selector as one
/// ordinary variable using the agreed URI template rules.
pub enum HttpPayload {
    Empty,
    Body(Vec<u8>),
    Members { variable: Name, value: Name },
}

/// Resolve against the actual response URI. Independent requires authenticated
/// association with this request, a permitted audience and intact evidence
/// even when the body fails. The profile must agree separately.
pub enum Location {
    Independent(Name),
    WithBody(Name),
}

pub struct HttpReply {
    pub accepted: bool,
    pub status_resource: Option<Location>,
    pub alternative: Option<usize>, // classified before collecting the body
    pub body: Result<Option<Vec<u8>>>,
}

struct HttpMethod {
    service: Arc<dyn HttpService>,
    selector: Option<Name>,
    actions: Option<Arc<dyn ActionProfile>>,
}

fn uses_codecs(path: &PreparedForm) -> bool {
    use Operation::*;
    path.has_codecs(
        matches!(
            path.key().op,
            WriteProperty | WriteAllProperties | WriteMultipleProperties | InvokeAction
        ),
        !matches!(
            path.key().op,
            WriteProperty | WriteAllProperties | WriteMultipleProperties
        ),
    )
}

fn default_method(op: Operation) -> Option<Name> {
    use Operation::*;
    Some(
        match op {
            ReadProperty | ReadAllProperties | ReadMultipleProperties => "GET",
            WriteProperty | WriteAllProperties | WriteMultipleProperties => "PUT",
            InvokeAction => "POST",
            _ => return None,
        }
        .into(),
    )
}

fn method(path: &PreparedForm) -> Result<Option<Name>> {
    let f = path.form();
    if f.subprotocol.is_some() || !uses_codecs(path) || !matches!(f.scheme(), "http" | "https") {
        return Ok(None);
    }
    let Some(default) = default_method(path.key().op) else {
        return Ok(None);
    };
    match f.expanded().get("http://www.w3.org/2011/http#methodName") {
        Some(Value::Text(name)) if f.operations.len() == 1 => {
            if matches!(name.as_ref(), "GET" | "HEAD")
                && matches!(
                    path.key().op,
                    Operation::WriteProperty
                        | Operation::WriteMultipleProperties
                        | Operation::WriteAllProperties
                        | Operation::InvokeAction
                )
            {
                return Ok(None);
            }
            Ok(Some(name.clone()))
        }
        None => Ok(Some(default)),
        _ => Err(Failure::InvalidDescription),
    }
}

fn may_continue(path: &PreparedForm) -> bool {
    path.key().op == Operation::InvokeAction
        && !matches!(
            path.form().affordance().map(|a| &a.kind),
            Some(description::AffordanceKind::Action {
                synchronous: Some(true),
                ..
            })
        )
}

impl<P: Pool + 'static> ClientBinding for Http<P> {
    fn qualify(self: Arc<Self>, family: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>> {
        let Some(method) = method(family.start)? else {
            return Ok(None);
        };
        let Some(service) = self.pool.qualify(&family, &method)? else {
            return Ok(None);
        };
        let selector = if family.start.key().op == Operation::ReadMultipleProperties {
            match (&*method, service.member_variable()) {
                ("POST", None)
                    if family.start.form().variables().is_empty()
                        && family.start.has_codecs(true, true) =>
                {
                    None
                }
                ("GET", Some(name)) if family.start.form().variables().contains(&name) => {
                    let (scope, schema) =
                        family.start.description().variable(&Scope::Thing, &name)?;
                    if family.fixed.get(&scope, &name).is_some()
                        || !schema.plain_string()
                        || family
                            .start
                            .description()
                            .properties()
                            .keys()
                            .any(|n| n.is_empty() || n.contains(','))
                    {
                        return Ok(None);
                    }
                    Some(name)
                }
                _ => return Ok(None),
            }
        } else {
            None
        };
        let actions = if may_continue(family.start) {
            let Some(profile) = &self.actions else {
                return Ok(None);
            };
            if !profile.supports(&family, service.account())? {
                return Ok(None);
            }
            Some(profile.clone())
        } else if family.controls.is_empty() {
            None
        } else {
            return Ok(None);
        };
        Ok(Some(Arc::new(HttpMethod {
            service,
            actions,
            selector,
        })))
    }
}

impl ClientMethod for HttpMethod {
    fn input(&self, path: &PreparedForm, name: &str) -> Input {
        if self.selector.as_deref() == Some(name) {
            Input::Derived
        } else {
            self.service.input(path, name)
        }
    }
    fn confines(
        &self,
        path: &PreparedForm,
        scope: &Scope,
        name: &str,
        value: &Value,
    ) -> Result<bool> {
        self.service.confines(path, scope, name, value)
    }
    fn start<'a>(
        &'a self,
        call: Exchange,
        request: &'a Request,
    ) -> BoxFuture<'a, Outcome<Started>> {
        Box::pin(async move {
            let repr = call.path().request();
            let encode = |value: &Value| {
                repr.encode(value)
                    .map(HttpPayload::Body)
                    .map_err(Error::before)
            };
            let payload = match request {
                Request::Write(_, v) | Request::Invoke { input: Some(v), .. } => encode(v)?,
                Request::WriteProperties { values, .. } => encode(&Value::Object(values.clone()))?,
                Request::ReadProperties(Members::Selected(names)) => match &self.selector {
                    Some(variable) => {
                        if names.is_empty() || names.iter().any(|n| n.is_empty() || n.contains(','))
                        {
                            return Err(Error::before(Failure::InvalidData));
                        }
                        let value = names
                            .iter()
                            .map(AsRef::as_ref)
                            .collect::<Vec<&str>>()
                            .join(",");
                        HttpPayload::Members {
                            variable: variable.clone(),
                            value: value.into(),
                        }
                    }
                    None => encode(&Value::Array(
                        names.iter().cloned().map(Value::Text).collect(),
                    ))?,
                },
                _ => HttpPayload::Empty,
            };
            call.admit().map_err(Error::before)?;
            let reply = self.service.exchange(&call, payload).await?;
            let id = call
                .path()
                .response(reply.alternative)
                .map_err(Error::accepted)?;
            let decoded = call.path().decode_reply(
                reply.alternative,
                reply.body.as_ref().map(|v| v.as_deref()).map_err(|e| *e),
            );
            if !reply.accepted {
                return Ok(Started::Finished(decoded?));
            }
            if matches!(id.branch(), Branch::Additional { success: false, .. }) {
                return Err(id.failed(Failure::InvalidData));
            }
            let (Some(profile), Some(location)) = (&self.actions, reply.status_resource) else {
                return Err(decoded
                    .err()
                    .unwrap_or_else(|| id.failed(Failure::InvalidData)));
            };
            let (uri, independent) = match location {
                Location::Independent(uri) => (uri, true),
                Location::WithBody(uri) => (uri, false),
            };
            if !independent && let Err(failure) = &decoded {
                return Err(failure.clone());
            }
            let control = profile
                .clone()
                .retain(
                    &call,
                    uri,
                    self.service.account().clone(),
                    decoded.as_ref().ok(),
                )
                .map_err(|cause| id.failed(cause))?;
            Ok(Started::Accepted {
                acknowledgement: decoded,
                control: Some(match control {
                    Control::Independent(c) if !independent => Control::WithAcknowledgement(c),
                    control => control,
                }),
            })
        })
    }
}

/// The listener qualifies the complete served address and security domain.
/// It authenticates the actual request before dispatch, retains the original
/// return path and protects the reply. This example serves static URIs only.
pub trait HttpServer: Send + Sync {
    fn qualify(&self, path: &PreparedForm, method: &str) -> Result<Option<Name>>;
}

// Server. A pool and a listener need not be owned by the same adapter.
pub struct Listener<R> {
    pub sdk: R,
    routes: Mutex<BTreeMap<(Name, Name), Arc<Ingress>>>,
}

impl<R> Listener<R> {
    pub fn new(sdk: R) -> Self {
        Self {
            sdk,
            routes: Mutex::new(BTreeMap::new()),
        }
    }

    // Capture the recipient before waiting for a request body. Replacement
    // cannot retarget an accepted request to a different application.
    pub fn route(&self, method: Name, uri: Name) -> Result<Arc<Ingress>> {
        let ingress = self
            .routes
            .lock()
            .unwrap()
            .get(&(method, uri))
            .cloned()
            .ok_or(Failure::Retired)?;
        ingress.check_admission()?;
        Ok(ingress)
    }
}

pub struct HttpPublisher<R> {
    pub router: Arc<Listener<R>>,
}
struct LocalRoute<R> {
    router: Arc<Listener<R>>,
    key: (Name, Name),
}

impl<R: HttpServer + 'static> ServerBinding for HttpPublisher<R> {
    fn qualify(
        self: Arc<Self>,
        path: &PreparedForm,
        offer: &Offer,
    ) -> Result<Option<Arc<dyn ServerMethod>>> {
        if offer.answers.continues() || !path.form().variables().is_empty() {
            return Ok(None);
        }
        let Some(method) = method(path)? else {
            return Ok(None);
        };
        if path.key().op == Operation::ReadMultipleProperties
            && (method.as_ref() != "POST" || !path.has_codecs(true, true))
        {
            return Ok(None);
        }
        let Some(uri) = self.router.sdk.qualify(path, &method)? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(LocalRoute {
            router: self.router.clone(),
            key: (method, uri),
        })))
    }
}

impl<R: Send + Sync + 'static> ServerMethod for LocalRoute<R> {
    fn mount(&self, ingress: Ingress) -> BoxFuture<'_, Result<Box<dyn Mount>>> {
        Box::pin(async move {
            let key = self.key.clone();
            let origin = ingress.origin();
            let mut routes = self.router.routes.lock().unwrap();
            if routes.contains_key(&key) {
                return Err(Failure::Conflict);
            }
            routes.insert(key.clone(), Arc::new(ingress));
            Ok(Box::new(HttpMount {
                router: self.router.clone(),
                key,
                origin,
            }) as Box<dyn Mount>)
        })
    }
}

struct HttpMount<R> {
    router: Arc<Listener<R>>,
    key: (Name, Name),
    origin: Origin,
}

impl<R> Drop for HttpMount<R> {
    fn drop(&mut self) {
        let mut routes = self.router.routes.lock().unwrap();
        if routes
            .get(&self.key)
            .is_some_and(|r| r.origin() == self.origin)
        {
            let removed = routes.remove(&self.key);
            drop(routes);
            drop(removed);
        }
    }
}

impl<R: Send + Sync> Mount for HttpMount<R> {}
