//! Composition by a downstream application. Each role is optional. The same
//! library can serve a fixed interface without ever constructing a Consumer.
use adapters::{Broker, Http, HttpPublisher};
use std::sync::Arc;
use wot::host::{
    Behavior, BoxFuture, Branch, Builder, ConsumedThing, Consumer, Error, ExposedThing, Key, Map,
    Name, Options, Outcome, Peer, Processor, Producer, Reply, Request, Result, Revoker, Scope,
    Servient, ThingDescription, ThingModel, Value,
    binding::{Codec, PreparedForm},
    consumer::Response,
    description::{Choices, Discovery, Draft},
    preparation::PreparedConsumer,
    producer::Handled,
};
use wot::{Failure, Operation};

#[path = "application/jobs.rs"]
pub mod jobs;

pub fn configure(codecs: Vec<Arc<dyn Codec>>) -> Builder {
    Builder::new(codecs)
}

pub fn client_only<P: adapters::Pool + 'static>(config: Builder, client: Http<P>) -> Servient {
    config.client(client).build()
}

pub fn server_only<R: adapters::HttpServer + 'static>(
    config: Builder,
    server: HttpPublisher<R>,
) -> Servient {
    config.server(server).build()
}

/// The application keeps driving its existing pool, session and listener.
/// Cloning a client shares the SDK. The Engine has no driver to register.
pub fn combined<P, R, S>(
    config: Builder,
    pool: Arc<P>,
    session: Arc<S>,
    server: HttpPublisher<R>,
    profile: Arc<jobs::JobProfile>,
) -> Servient
where
    P: adapters::Pool + 'static,
    R: adapters::HttpServer + 'static,
    S: adapters::Session + 'static,
{
    let http = Http {
        pool,
        actions: Some(profile),
    };
    config
        .client(http)
        .client(Broker { session })
        .server(server)
        .build()
}

/// A browser can inspect the entire TD even when this deployment cannot
/// consume it. Discovery is optional for callers with their own bytes.
pub async fn inspect(
    discovery: &dyn Discovery,
    processor: &Processor,
    url: Name,
) -> Result<ThingDescription> {
    let document = discovery.retrieve(url).await?;
    processor.admit(document)
}

pub async fn use_thing(
    consumer: &Consumer,
    td: ThingDescription,
    options: impl Fn() -> Options,
) -> Outcome<(Reply, Option<Outcome<Reply>>)> {
    let thing = consumer.consume(td).map_err(Error::before)?;
    let level = Name::from("level");
    let ack = thing
        .write(level.clone(), Value::Number("42".into()), options())
        .await?;
    if matches!(
        ack.response.branch(),
        Branch::Additional { success: false, .. }
    ) {
        return Ok((ack, None));
    }
    Ok((ack, Some(thing.read(level, options()).await)))
}

pub async fn read_selected(
    thing: &ConsumedThing,
    names: Vec<Name>,
    options: Options,
) -> Outcome<Response> {
    thing
        .execute(
            Request::ReadProperties(wot::host::Members::Selected(names)),
            options,
        )
        .await
}

/// The owner can retain the weak revoker while handing the result to another
/// task. The same pattern works for a subscription. The original handle ends here.
pub async fn hand_off(
    mut thing: ConsumedThing,
    request: Request,
    options: Options,
) -> Outcome<(Revoker, Response)> {
    let revoker = thing.revoker();
    let response = thing.execute(request, options).await?;
    drop(thing);
    Ok((revoker, response))
}

pub async fn control(
    job: &wot::host::Invocation,
    options: impl Fn() -> Options,
) -> Outcome<(wot::host::QueryResult, Option<Outcome<Reply>>)> {
    let query = job.query(options()).await?;
    let cancellation = match &query.status {
        Some(s) if s.state == wot::ActionState::Pending && job.can_cancel() => {
            Some(job.cancel(options()).await)
        }
        _ => None,
    };
    Ok((query, cancellation))
}

pub async fn invoke(
    thing: ConsumedThing,
    action: Name,
    options: Options,
) -> Outcome<(Revoker, Response)> {
    hand_off(
        thing,
        Request::Invoke {
            action,
            input: None,
        },
        options,
    )
    .await
}

pub async fn notifications(
    thing: &ConsumedThing,
    property: Name,
    event: Name,
    options: impl Fn() -> Options,
) -> (Outcome<Response>, Outcome<Response>) {
    let changes = thing.execute(Request::Observe(property), options()).await;
    let events = thing
        .execute(Request::Subscribe { event, input: None }, options())
        .await;
    (changes, events)
}

/// Both results are useful even if the second operation fails. After an
/// interrupted stop the caller still owns the receiver and can inspect it.
pub async fn receive_one(
    subscription: &mut wot::host::Subscription,
    options: Options,
) -> Outcome<(
    Option<wot::host::consumer::Notification>,
    Outcome<wot::host::consumer::StopReport>,
)> {
    let notification = subscription.next().await?;
    Ok((notification, subscription.stop(None, options).await))
}

/// Repeated, independently revocable uses of one parameterized TD. Vary the
/// meter in Options for ordinary per-call use. Fix it for a dedicated target.
pub struct Fleet<'a> {
    consumer: &'a Consumer,
    prototype: ThingDescription,
    prepared: PreparedConsumer,
}

impl<'a> Fleet<'a> {
    pub fn new(consumer: &'a Consumer, td: ThingDescription) -> Result<Self> {
        Ok(Self {
            consumer,
            prepared: consumer.prepare(&td)?,
            prototype: td,
        })
    }
    pub fn open(&self) -> Result<ConsumedThing> {
        self.consumer.attach(&self.prepared)
    }
    pub fn meter(&self, id: Value) -> Result<ConsumedThing> {
        let mut fixed = self.prototype.fixed();
        fixed.set(Scope::Thing, "meter".into(), id)?;
        self.consumer.consume_fixed(fixed)
    }
    /// A separate device description gets independent admission and a fresh
    /// selection. This example assumes relative hrefs under an absolute base.
    /// Audit absolute links and any other device-specific terms separately.
    pub fn individual(
        &self,
        processor: &Processor,
        id: Name,
        title: Name,
        base: Name,
    ) -> Result<ConsumedThing> {
        let mut draft = self.prototype.draft();
        draft.root_mut().insert("id".into(), Value::Text(id));
        draft.root_mut().insert("title".into(), Value::Text(title));
        draft.root_mut().insert("base".into(), Value::Text(base));
        let td = processor.complete(draft, None, Some(&self.prototype))?;
        self.consumer.consume(td)
    }
}

/// A gateway can suspend one inbound handler on a separately authorized
/// outbound request. The publishing binding retains the original reply path.
pub struct Gateway {
    pub may_read: fn(&Peer, &str) -> bool,
    pub upstream: Arc<ConsumedThing>,
    pub names: Map<Name>,
    /// Application diagnostic sink. Preserve this leg without disclosing
    /// upstream branches to a caller using a different TD.
    pub observe_upstream: fn(&Outcome<Reply>),
}

impl Behavior for Gateway {
    fn supports(&self, path: &wot::host::binding::PreparedForm) -> bool {
        let key = path.key();
        if !path.form().additional.is_empty() {
            return false;
        }
        key.op == Operation::ReadProperty
            && key.name.as_ref().is_some_and(|n| {
                self.names.get(n).is_some_and(|upstream| {
                    self.upstream.description().operations().any(|(key, _)| {
                        key == &Key::named(Operation::ReadProperty, upstream.clone())
                    })
                })
            })
    }

    fn handle<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
        request: &'a Request,
        mut options: Options,
    ) -> BoxFuture<'a, Result<Handled>> {
        Box::pin(async move {
            let Request::Read(local) = request else {
                return Err(Failure::Unsupported);
            };
            if !(self.may_read)(caller, local) {
                return Err(Failure::Denied);
            }
            let name = self.names.get(local).ok_or(Failure::Unsupported)?;
            options.variables.clear();
            let upstream = self.upstream.read(name.clone(), options).await;
            (self.observe_upstream)(&upstream);
            let reply = upstream.map_err(|e| e.cause)?;
            if !matches!(reply.response.branch(), Branch::Primary) {
                return Err(Failure::Unsupported);
            }
            // This gateway only translates primary reads. Ingress validates
            // against the downstream schema and tracks reply delivery separately.
            Ok(Handled::Finished(Reply {
                response: path.response(None)?,
                value: reply.value,
            }))
        })
    }
}

/// Complete exactly one expected partial Form. Other applications can append
/// alternatives to this array or deliberately replace a specific entry.
pub fn complete_level(draft: &mut Draft, href: Name) -> Result<()> {
    let forms = draft.forms_mut(Scope::Property("level".into()))?;
    let [Value::Object(form)] = forms.as_mut_slice() else {
        return Err(Failure::Conflict);
    };
    if form.contains_key("href") {
        return Err(Failure::Conflict);
    }
    form.insert("href".into(), Value::Text(href));
    Ok(())
}

pub async fn expose(
    producer: &Producer,
    processor: &Processor,
    model: &ThingModel,
    choices: Choices,
    complete: impl FnOnce(&mut Draft) -> Result<()>,
    app: Arc<dyn Behavior>,
) -> Result<ExposedThing> {
    let mut draft = processor.derive_partial(model, choices)?;
    complete(&mut draft)?;
    let td = processor.complete(draft, None, None)?;
    producer.expose(td, app).await
}

pub async fn retire(exposed: ExposedThing, servient: &mut Servient) -> Result<()> {
    // Application has stopped accepting work and settled the tasks it owns.
    exposed.withdraw();
    servient.shutdown().await
}

/// A provisioning tool borrows the compiled image while emitting board
/// constants. The board owns the copied strings, code and referenced tables.
pub fn provision<T: wot::host::provisioning::Translator>(
    td: &ThingDescription,
    role: wot::Role,
    board: &T,
    emit: impl FnOnce(wot::provisioned::Image<'_, T::Code>) -> Result<()>,
) -> Result<()> {
    let compiled = wot::host::provisioning::generate(td, role, board)?;
    emit(compiled.image())
}
