use super::*;

// HTTP. A compiled method retains a pool reference and the mapping choices.
// The concrete URI, credentials and body are determined per exchange.
pub struct Http<Pool> {
    pub pool: Arc<Pool>,
    pub principal: Name,
}

struct HttpMethod<P> {
    pool: Arc<P>,
    principal: Name,
    method: Name,
    asynchronous: bool,
}

fn method(path: &PreparedForm) -> Result<Option<Name>> {
    use Operation::*;
    let default = match path.key.op {
        ReadProperty | ReadAllProperties | ReadMultipleProperties => "GET",
        WriteProperty | WriteAllProperties | WriteMultipleProperties => "PUT",
        InvokeAction => "POST",
        _ => return Ok(None),
    };
    match path
        .form
        .terms
        .get("http://www.w3.org/2011/http#methodName")
    {
        Some(Value::Text(name)) => Ok(Some(name.clone())),
        None => Ok(Some(default.into())),
        _ => Err(Failure::InvalidDescription),
    }
}

impl<P: Send + Sync + 'static> ClientBinding for Http<P> {
    fn compile(self: Arc<Self>, offer: &Offer<'_>) -> Result<Option<Selection>> {
        if !matches!(
            scheme(offer.primary, offer.base_scheme),
            Some("http" | "https")
        ) {
            return Ok(None);
        }
        if offer.primary.form.subprotocol.is_some() {
            return Ok(None);
        }
        let mut controls = BTreeMap::new();
        let mut asynchronous = false;
        if offer.primary.key.op == Operation::InvokeAction {
            let action = offer.interface.interaction(&offer.primary.key).unwrap();
            if !matches!(
                action.kind,
                description::Affordance::Action {
                    synchronous: Some(true),
                    ..
                }
            ) {
                // Only a recognized profile permits a returned status address
                // to determine subsequent destinations.
                if !uses_status_resource(offer.interface, offer.primary) {
                    return Ok(None);
                }
                asynchronous = true;
                for (&op, alternatives) in offer.controls {
                    let Some(index) = alternatives.iter().position(|path| {
                        matches!(scheme(path, offer.base_scheme), Some("http" | "https"))
                            && uses_status_resource(offer.interface, path)
                    }) else {
                        return Ok(None);
                    };
                    controls.insert(op, index);
                }
            }
        }
        if controls.len() != offer.controls.len() {
            return Ok(None);
        }
        let Some(method) = method(offer.primary)? else {
            return Ok(None);
        };
        Ok(Some(Selection {
            method: Arc::new(HttpMethod {
                pool: self.pool.clone(),
                principal: self.principal.clone(),
                method,
                asynchronous,
            }),
            controls,
        }))
    }
}

fn uses_status_resource(interface: &Interface, path: &PreparedForm) -> bool {
    todo!("check the selected profile, method and form rules for a status resource")
}

struct HttpReply {
    status_resource: Option<Name>, // resolved using the actual response URI
    alternative: Option<usize>,    // matched from status, headers and form terms
    body: Result<Option<Vec<u8>>>,
    effect: Effect,
}

impl<P: Send + Sync + 'static> ClientMethod for HttpMethod<P> {
    fn check_instance(
        &self,
        td: &ThingDescription,
        primary: &PreparedForm,
        controls: &BTreeMap<Operation, Arc<PreparedForm>>,
    ) -> Result<()> {
        todo!("check relative target resolution and eligibility for this pool")
    }

    fn start(&self, call: Exchange, request: Request) -> BoxFuture<'_, Outcome<Started>> {
        Box::pin(async move {
            let peer = Peer {
                principal: self.principal.clone(),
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
            if let (true, Some(resource)) = (self.asynchronous, reply.status_resource) {
                let action = HttpAction {
                    pool: self.pool.clone(),
                    peer: Peer {
                        principal: self.principal.clone(),
                        endpoint: resource,
                    },
                };
                Ok(Started::Accepted {
                    acknowledgement: value,
                    action: Some(Arc::new(action)),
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
        let (pool, method) = (&self.pool, &self.method);
        todo!(
            "use the SDK, apply the grant, enforce deadline and body limit, classify before buffering"
        )
    }
}

// Control state belongs to one invocation. No lookup of the current
// registration by name and no reuse of the grant that authorized Invoke.
struct HttpAction<P> {
    pool: Arc<P>,
    peer: Peer,
}

impl<P: Send + Sync> RemoteAction for HttpAction<P> {
    fn query(&self, call: Exchange) -> BoxFuture<'_, Outcome<Status>> {
        Box::pin(async move {
            let grant = call.authorize(&self.peer)?;
            let request = (&self.pool, &self.peer.endpoint, grant, &call.path);
            todo!("issue the profile's status request and decode using the Query response mapping")
        })
    }

    fn cancel(&self, call: Exchange) -> BoxFuture<'_, Outcome<Reply>> {
        Box::pin(async move {
            let grant = call.authorize(&self.peer)?;
            let request = (&self.pool, &self.peer.endpoint, grant, &call.path);
            todo!("submit the cancellation and distinguish acceptance from confirmed termination")
        })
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
        _: &Interface,
        path: &PreparedForm,
        base: Option<&str>,
    ) -> Result<Option<Arc<dyn ServerMethod>>> {
        if !matches!(scheme(path, base), Some("http" | "https")) {
            return Ok(None);
        }
        let Some(method) = method(path)? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Route {
            router: self.router.clone(),
            origin: self.origin.clone(),
            method,
        })))
    }
}

impl<R: Send + Sync + 'static> ServerMethod for Route<R> {
    fn mount(&self, ingress: Ingress) -> BoxFuture<'_, Result<Box<dyn Mount>>> {
        Box::pin(async move {
            let uri = local_uri(
                &self.origin,
                &ingress.path.form.href,
                ingress.description().identity(),
            )?;
            let key = (self.method.clone(), uri);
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

fn local_uri(origin: &str, href: &str, identity: &Identity) -> Result<Name> {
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
