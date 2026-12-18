use super::*;

/// A profile supplies this relationship to all participating bindings.
pub struct StatusResource {
    pub uri: Name,
}

pub struct Http<Pool> {
    pub pool: Arc<Pool>,
    pub principal: Name,
    pub actions: Option<Arc<Correlation<StatusResource>>>,
}

struct HttpMethod<P> {
    client: Arc<Http<P>>,
    method: Name,
    asynchronous: bool,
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

fn method(instance: &Instance, path: &PreparedForm, default: &Name) -> Result<Name> {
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
    fn compile(
        self: Arc<Self>,
        interface: &Interface,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ClientMapping>>> {
        if path.form.subprotocol.is_some() {
            return Ok(None);
        }
        let asynchronous = path.key.op.primary() == Operation::InvokeAction
            && !matches!(
                interface.interaction(&path.key).unwrap().kind,
                description::Affordance::Action {
                    synchronous: Some(true),
                    ..
                }
            );
        if asynchronous && self.actions.is_none() {
            return Ok(None);
        }
        let method = match path.key.op {
            Operation::QueryAction if asynchronous => "GET".into(),
            Operation::CancelAction if asynchronous => "DELETE".into(),
            op => match default_method(op) {
                Some(method) => method,
                None => return Ok(None),
            },
        };
        Ok(Some(Arc::new(HttpMethod {
            client: self,
            method,
            asynchronous,
        })))
    }
}

impl<P: Send + Sync + 'static> ClientMapping for HttpMethod<P> {
    fn bind(
        self: Arc<Self>,
        instance: &Instance,
        path: &PreparedForm,
    ) -> Result<Option<ClientRoute>> {
        if !matches!(scheme(instance, path), Some("http" | "https")) {
            return Ok(None);
        }
        let method = method(instance, path, &self.method)?;
        if self.asynchronous && !uses_status_resource(instance, path, &method) {
            return Ok(None);
        }
        let bound = if self.method == method {
            self
        } else {
            Arc::new(Self {
                client: self.client.clone(),
                method,
                asynchronous: self.asynchronous,
            })
        };
        let domain = bound.asynchronous.then(|| bound.actions().domain());
        Ok(Some(if path.key.op.is_control() {
            ClientRoute::Control(bound, domain.unwrap())
        } else {
            ClientRoute::Start(bound, domain)
        }))
    }
}

fn uses_status_resource(instance: &Instance, path: &PreparedForm, method: &str) -> bool {
    todo!("verify this endpoint's profile, method and status-resource rules")
}

struct HttpReply {
    accepted: bool,
    status_resource: Option<Name>, // resolved using the actual response URI
    alternative: Option<usize>,    // matched from status, headers and form terms
    body: Result<Option<Vec<u8>>>,
    effect: Effect,
}

impl<P: Send + Sync + 'static> ClientMethod for HttpMethod<P> {
    fn start(&self, call: Exchange, request: Request) -> BoxFuture<'_, Outcome<Started>> {
        Box::pin(async move {
            let peer = Peer {
                principal: call
                    .owner
                    .instance
                    .principal
                    .clone()
                    .unwrap_or_else(|| self.client.principal.clone()),
                endpoint: call.target()?,
            };
            let bytes = match &request {
                Request::Write(_, v) | Request::Invoke { input: Some(v), .. } => {
                    let repr = &call.path.request;
                    Some(repr.codec.encode(v, &repr.media_type)?)
                }
                Request::WriteProperties { values, .. } => {
                    let repr = &call.path.request;
                    Some(
                        repr.codec
                            .encode(&Value::Object(values.clone()), &repr.media_type)?,
                    )
                }
                _ => None,
            };
            let grant = call.authorize(&peer)?;
            let reply = self.exchange(&call, &peer, grant, &request, bytes).await?;
            // The pool may reuse the connection once the body has been
            // collected or discarded. The application owns the decoded data.
            let value = call.path.reply(
                call.owner.description().interface(),
                &request,
                reply.alternative,
                reply.body.as_ref().map(|b| b.as_deref()).map_err(|e| *e),
                reply.effect,
            )?;
            call.owner
                .authorize(Purpose::Disclose, &call.path, &peer)
                .map_err(|cause| Error {
                    cause,
                    effect: reply.effect,
                    branch: Some(value.branch),
                })?;
            if self.asynchronous && reply.accepted {
                let uri = reply.status_resource.ok_or(Error {
                    cause: Failure::InvalidData,
                    effect: reply.effect,
                    branch: Some(value.branch),
                })?;
                Ok(Started::Accepted {
                    acknowledgement: value,
                    reference: Some(self.actions().capture(StatusResource { uri })),
                })
            } else {
                Ok(Started::Finished(value))
            }
        })
    }
}

impl<P> HttpMethod<P> {
    fn actions(&self) -> &Correlation<StatusResource> {
        self.client
            .actions
            .as_deref()
            .expect("qualified asynchronous profile")
    }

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
            "use the SDK, apply the grant, enforce deadline and body limit, classify before buffering"
        )
    }
}

impl<P: Send + Sync> Control for HttpMethod<P> {
    fn run(
        &self,
        call: Exchange,
        reference: Continuation,
        _: Option<Value>,
    ) -> BoxFuture<'_, Outcome<Controlled>> {
        Box::pin(async move {
            let status = self.actions().recover(reference)?;
            let peer = Peer {
                principal: call
                    .owner
                    .instance
                    .principal
                    .clone()
                    .unwrap_or_else(|| self.client.principal.clone()),
                endpoint: status.uri.clone(),
            };
            let grant = call.authorize(&peer)?;
            let response = self.control(&call, &peer, grant).await?;
            call.owner
                .authorize(Purpose::Disclose, &call.path, &peer)
                .map_err(|cause| Error {
                    cause,
                    effect: Effect::Unknown,
                    branch: None,
                })?;
            Ok(response)
        })
    }
}

impl<P> HttpMethod<P> {
    async fn control(&self, call: &Exchange, peer: &Peer, grant: Grant) -> Outcome<Controlled> {
        let request = (
            &self.client.pool,
            &self.method,
            &peer.endpoint,
            grant,
            &call.path,
        );
        todo!(
            "issue the profile operation with its own response mapping and validate any final Action output"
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
struct Route<R> {
    router: Arc<Listener<R>>,
    origin: Name,
    method: Name,
}

impl<R: Send + Sync + 'static> ServerBinding for HttpPublisher<R> {
    fn describe(&self, model: &ThingModel, identity: &Identity) -> Result<Map<Value>> {
        todo!("derive offered forms from model terms and the listener's assigned origin")
    }

    fn compile(
        &self,
        interface: &Interface,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ServerMapping>>> {
        if path.form.subprotocol.is_some() {
            return Ok(None);
        }
        if path.key.op == Operation::InvokeAction
            && !matches!(
                interface.interaction(&path.key).unwrap().kind,
                description::Affordance::Action {
                    synchronous: Some(true),
                    ..
                }
            )
        {
            return Ok(None);
        }
        let Some(method) = default_method(path.key.op) else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Route {
            router: self.router.clone(),
            origin: self.origin.clone(),
            method,
        })))
    }
}

struct LocalRoute<R> {
    router: Arc<Listener<R>>,
    key: (Name, Name),
}

impl<R: Send + Sync + 'static> ServerMapping for Route<R> {
    fn bind(
        self: Arc<Self>,
        instance: &Instance,
        path: &PreparedForm,
    ) -> Result<Option<ServerRoute>> {
        if !matches!(scheme(instance, path), Some("http" | "https")) {
            return Ok(None);
        }
        let Some(uri) = local_uri(&self.origin, instance, path)? else {
            return Ok(None);
        };
        let key = (method(instance, path, &self.method)?, uri);
        Ok(Some(ServerRoute {
            method: Arc::new(LocalRoute {
                router: self.router.clone(),
                key,
            }),
            domain: None, // this publisher only serves finite interactions
        }))
    }
}

impl<R: Send + Sync + 'static> ServerMethod for LocalRoute<R> {
    fn mount(&self, ingress: Ingress) -> BoxFuture<'_, Result<Box<dyn Mount>>> {
        Box::pin(async move {
            let key = self.key.clone();
            let registration = ingress.registration();
            let mut routes = self.router.routes.lock().unwrap();
            if routes.contains_key(&key) {
                return Err(Failure::Conflict);
            }
            routes.insert(key.clone(), Arc::new(ingress));
            Ok(Box::new(HttpMount {
                router: self.router.clone(),
                key,
                registration,
            }) as Box<dyn Mount>)
        })
    }
}

fn local_uri(origin: &str, instance: &Instance, path: &PreparedForm) -> Result<Option<Name>> {
    todo!("resolve a static served URI and require this listener's origin")
}

struct HttpMount<R> {
    router: Arc<Listener<R>>,
    key: (Name, Name),
    registration: RegistrationId,
}

impl<R> Drop for HttpMount<R> {
    fn drop(&mut self) {
        let mut routes = self.router.routes.lock().unwrap();
        if routes
            .get(&self.key)
            .is_some_and(|r| r.registration() == self.registration)
        {
            let removed = routes.remove(&self.key);
            drop(routes);
            drop(removed);
        }
    }
}

impl<R: Send + Sync> Mount for HttpMount<R> {
    fn publish(&self, _: Publication) -> Result<()> {
        Err(Failure::Unsupported)
    }
}
