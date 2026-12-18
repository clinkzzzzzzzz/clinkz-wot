use super::*;

/// Only a configured profile can interpret a returned status URI and link
/// other Forms to it. A plain HTTP SDK knows nothing about a job service.
pub trait ActionProfile: Send + Sync {
    fn accepts(&self, target: &TargetConfig, start: &PreparedForm) -> bool;
    fn supports(&self, target: &TargetConfig, start: &PreparedForm, control: &PreparedForm)
    -> bool;
    fn retain(self: Arc<Self>, uri: Name, principal: Name) -> Box<dyn ActionControl>;
}

pub struct Http<Pool> {
    pub pool: Arc<Pool>,
    pub principal: Name,
    pub actions: Option<Arc<dyn ActionProfile>>,
}

struct HttpMethod<P> {
    client: Arc<Http<P>>,
    method: Name,
    asynchronous: bool,
}

fn uses_codecs(path: &PreparedForm) -> bool {
    use Operation::*;
    path.has_codecs(
        matches!(
            path.key.op,
            WriteProperty | WriteAllProperties | WriteMultipleProperties | InvokeAction
        ),
        !matches!(
            path.key.op,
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

fn method(instance: &TargetConfig, path: &PreparedForm, default: &Name) -> Result<Name> {
    match instance
        .td
        .endpoint(&path.form)
        .terms
        .get("http://www.w3.org/2011/http#methodName")
    {
        Some(Value::Text(name)) => Ok(name.clone()),
        None => Ok(default.clone()),
        _ => Err(Failure::InvalidDescription),
    }
}

impl<P: Send + Sync + 'static> ClientBinding for Http<P> {
    fn bind(
        self: Arc<Self>,
        target: &TargetConfig,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ClientMethod>>> {
        if path.form.subprotocol.is_some()
            || !uses_codecs(path)
            || !matches!(scheme(target, path), Some("http" | "https"))
        {
            return Ok(None);
        }
        let Some(default) = default_method(path.key.op) else {
            return Ok(None);
        };
        let method = method(target, path, &default)?;
        let asynchronous = path.key.op == Operation::InvokeAction
            && !matches!(
                target.td.interface().interaction(&path.key).unwrap().kind,
                description::AffordanceKind::Action {
                    synchronous: Some(true),
                    ..
                }
            );
        if asynchronous
            && !self
                .actions
                .as_ref()
                .is_some_and(|a| a.accepts(target, path))
        {
            return Ok(None);
        }
        Ok(Some(Arc::new(HttpMethod {
            client: self,
            method,
            asynchronous,
        })))
    }
}

struct HttpReply {
    accepted: bool,
    status_resource: Option<Name>, // resolved against the actual response URI
    alternative: Option<usize>,    // matched from status, headers and Form terms
    body: Result<Option<Vec<u8>>>,
}

impl<P: Send + Sync + 'static> ClientMethod for HttpMethod<P> {
    fn supports_control(
        &self,
        target: &TargetConfig,
        start: &PreparedForm,
        control: &PreparedForm,
    ) -> Result<bool> {
        Ok(self.asynchronous
            && self
                .client
                .actions
                .as_ref()
                .is_some_and(|a| a.supports(target, start, control)))
    }

    fn start(&self, call: Exchange, request: Request) -> BoxFuture<'_, Outcome<Started>> {
        Box::pin(async move {
            let peer = Peer {
                principal: call
                    .principal()
                    .cloned()
                    .unwrap_or_else(|| self.client.principal.clone()),
                endpoint: call.target().map_err(Error::before)?,
            };
            let repr = &call.path.request;
            let bytes = match &request {
                Request::Write(_, v) | Request::Invoke { input: Some(v), .. } => {
                    Some(repr.encode(v))
                }
                Request::WriteProperties { values, .. } => {
                    Some(repr.encode(&Value::Object(values.clone())))
                }
                _ => None,
            }
            .transpose()
            .map_err(Error::before)?;
            let grant = call.authorize(&peer).map_err(Error::before)?;
            let reply = self.exchange(&call, &peer, grant, &request, bytes).await?;
            let continuing = self.asynchronous && reply.accepted;
            let payload = if continuing {
                data::Payload::Acknowledgement
            } else {
                data::Payload::Finished(&request)
            };
            let value = call.path.reply(
                call.description().interface(),
                payload,
                reply.alternative,
                reply.body.as_ref().map(|b| b.as_deref()).map_err(|e| *e),
            )?;
            call.disclose(&peer)
                .map_err(|cause| value.response.failed(cause))?;
            if continuing {
                let uri = reply
                    .status_resource
                    .ok_or_else(|| value.response.failed(Failure::InvalidData))?;
                let profile = self.client.actions.clone().expect("qualified profile");
                Ok(Started::Accepted {
                    acknowledgement: value,
                    control: Some(profile.retain(uri, peer.principal)),
                })
            } else {
                Ok(Started::Finished(value))
            }
        })
    }
}

impl<P> HttpMethod<P> {
    async fn exchange(
        &self,
        call: &Exchange,
        peer: &Peer,
        grant: Grant,
        request: &Request,
        body: Option<Vec<u8>>,
    ) -> Outcome<HttpReply> {
        let (pool, method) = (&self.client.pool, &self.method);
        todo!(
            "apply grant and deadline through SDK, classify response before bounded body collection"
        )
    }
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
    pub origin: Name,
}
struct LocalRoute<R> {
    router: Arc<Listener<R>>,
    key: (Name, Name),
}

impl<R: Send + Sync + 'static> ServerBinding for HttpPublisher<R> {
    fn bind(
        self: Arc<Self>,
        instance: &TargetConfig,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ServerMethod>>> {
        let interface = instance.td.interface();
        if !uses_codecs(path) {
            return Ok(None);
        }
        if path.form.subprotocol.is_some() {
            return Ok(None);
        }
        if path.key.op == Operation::InvokeAction
            && !matches!(
                interface.interaction(&path.key).unwrap().kind,
                description::AffordanceKind::Action {
                    synchronous: Some(true),
                    ..
                }
            )
        {
            return Ok(None);
        }
        let Some(default) = default_method(path.key.op) else {
            return Ok(None);
        };
        if !matches!(scheme(instance, path), Some("http" | "https")) {
            return Ok(None);
        }
        let Some(uri) = local_uri(&self.origin, instance, path)? else {
            return Ok(None);
        };
        let key = (method(instance, path, &default)?, uri);
        Ok(Some(Arc::new(LocalRoute {
            router: self.router.clone(),
            key,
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

fn local_uri(origin: &str, instance: &TargetConfig, path: &PreparedForm) -> Result<Option<Name>> {
    todo!("resolve a static served URI and require this listener's origin")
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
