//! Composition by a downstream application. Each role is optional. The same
//! library can serve a fixed interface without ever constructing a Consumer.
use adapters::{Broker, Http, HttpPublisher};
use std::sync::Arc;
use wot::retained::{
    Behavior, BoxFuture, Branch, Builder, ConsumedThing, Consumer, Error, ExposedThing, Key, Map,
    Name, Options, Outcome, Peer, Processor, Producer, Reply, Request, Result, Revoker, Scope,
    Servient, ThingDescription, ThingModel, Value,
    binding::{Answers, Codec, PreparedForm},
    consumer::Response,
    description::{self, Choices, Discovery, Draft},
    preparation::{Installed, PreparedConsumer},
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
    let mode = Name::from("mode");
    let ack = thing
        .write(mode.clone(), Value::Text("eco".into()), options())
        .await?;
    if matches!(
        ack.response.branch(),
        Branch::Additional { success: false, .. }
    ) {
        return Ok((ack, None));
    }
    Ok((ack, Some(thing.read(mode, options()).await)))
}

pub async fn read_selected(
    thing: &ConsumedThing,
    names: Vec<Name>,
    options: Options,
) -> Outcome<Response> {
    thing
        .execute(
            Request::ReadProperties(wot::retained::Members::Selected(names)),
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

/// A damaged acknowledgement is operationally significant even if the
/// application can safely inspect the job. Preserve the handle on query failure.
pub async fn inspect_recovery(
    response: &Response,
    options: impl FnOnce(&Installed) -> Options,
) -> Option<(&Error, Outcome<wot::retained::QueryResult>)> {
    let Response::Recovery {
        failure,
        invocation,
    } = response
    else {
        return None;
    };
    let query = match invocation.query_path() {
        Some(path) => invocation.query(options(path)).await,
        None => Err(Error::before(Failure::Unsupported)),
    };
    Some((failure, query))
}

pub async fn control(
    job: &wot::retained::Invocation,
    options: impl Fn(&Installed) -> Options,
) -> Outcome<(wot::retained::QueryResult, Option<Outcome<Reply>>)> {
    let path = job
        .query_path()
        .ok_or_else(|| Error::before(Failure::Unsupported))?;
    let query = job.query(options(path)).await?;
    let cancellation = match (&query.status, job.cancel_path()) {
        (Some(s), Some(path)) if s.state == wot::ActionState::Pending => {
            Some(job.cancel(options(path)).await)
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
    subscription: &mut wot::retained::Subscription,
    options: Options,
) -> Outcome<(
    Option<wot::retained::consumer::Notification>,
    Outcome<wot::retained::consumer::StopReport>,
)> {
    let notification = subscription.next().await?;
    Ok((notification, subscription.stop(None, options).await))
}

/// Repeated, independently revocable uses of one parameterized TD. Vary the
/// meter in Options for ordinary per-call use. Fix it for a dedicated target.
pub struct Fleet<'a> {
    consumer: &'a Consumer,
    prototype: ThingDescription,
}

impl<'a> Fleet<'a> {
    pub fn new(consumer: &'a Consumer, prototype: ThingDescription) -> Self {
        Self {
            consumer,
            prototype,
        }
    }
    /// Optional for repeated, unconstrained use. Independent openings do
    /// not depend on this deployment accepting an unconstrained template.
    pub fn prepare(&self) -> Result<PreparedConsumer> {
        self.consumer.prepare(&self.prototype)
    }
    pub fn meter(&self, id: Value) -> Result<ConsumedThing> {
        let mut fixed = self.prototype.fixed();
        fixed.set(Scope::Thing, "meter".into(), id)?;
        for (key, _) in self.prototype.operations() {
            fixed.require(key.clone(), Scope::Thing, "meter".into())?;
        }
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
    pub exports: Map<Export>,
    /// Application diagnostic sink. Preserve this leg without disclosing
    /// upstream branches to a caller using a different TD.
    pub observe_upstream: fn(&Outcome<Reply>),
}

/// The deployment explicitly approves these field meanings and service
/// accounts. A missing field selects a scalar. Never relay a whole object.
pub struct Export {
    pub upstream: Name,
    pub field: Option<Name>,
}

fn readable(form: description::Form<'_>) -> Option<&description::Schema> {
    let description::AffordanceKind::Property { schema, .. } = &form.affordance()?.kind else {
        return None;
    };
    (form.additional.is_empty() && form.variables().is_empty() && !schema.write_only)
        .then_some(schema)
}

impl Behavior for Gateway {
    fn answers(&self, path: &PreparedForm) -> Option<Answers> {
        if path.key().op != Operation::ReadProperty {
            return None;
        }
        let export = self.exports.get(path.key().name.as_ref()?)?;
        let selected = self.upstream.selected(&Key::named(
            Operation::ReadProperty,
            export.upstream.clone(),
        ))?;
        let source = readable(selected.form())?;
        let source = match &export.field {
            Some(name) => {
                if !source
                    .required_fields()?
                    .contains(&Value::Text(name.clone()))
                {
                    return None;
                }
                source.properties.get(name)?
            }
            None => source,
        };
        let local = readable(path.form())?;
        (source.string_with_unit()
            && !source.write_only
            && source.terms == local.terms
            && local.string_with_unit())
        .then_some(Answers::Finish)
    }

    fn handle<'a>(
        &'a self,
        caller: &'a Peer,
        path: &'a PreparedForm,
        request: &'a Request,
        options: Options,
    ) -> BoxFuture<'a, Result<Handled>> {
        Box::pin(async move {
            let Request::Read(local) = request else {
                return Err(Failure::Unsupported);
            };
            if !(self.may_read)(caller, local) {
                return Err(Failure::Denied);
            }
            let export = self.exports.get(local).ok_or(Failure::Unsupported)?;
            let upstream = self.upstream.read(export.upstream.clone(), options).await;
            (self.observe_upstream)(&upstream);
            let reply = upstream.map_err(|e| e.cause)?;
            if !matches!(reply.response.branch(), Branch::Primary) {
                return Err(Failure::Unsupported);
            }
            // This gateway only translates primary reads. Ingress validates
            // against the downstream schema and tracks reply delivery separately.
            Ok(Handled::Finished(Reply {
                response: path.response(None)?,
                value: match (&export.field, reply.value) {
                    (None, Some(value @ Value::Text(_))) => Some(value),
                    (Some(name), Some(Value::Object(mut fields))) => {
                        Some(fields.remove(name).ok_or(Failure::InvalidData)?)
                    }
                    _ => return Err(Failure::InvalidData),
                },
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

/// Keep the reference compilation while emitting and reading back a plan.
/// The target reader must return the actual stored instructions.
pub fn provision<'a, T: wot::provisioning::Translator>(
    target: &wot::retained::Fixed,
    role: wot::Role,
    mapper: &T,
    transfer: impl FnOnce(wot::plan::Plan<'_, T::Code>) -> Result<wot::plan::Plan<'a, T::Code>>,
) -> Result<wot::plan::Plan<'a, T::Code>>
where
    T::Code: Eq,
{
    let compiled = wot::provisioning::prepare(target, role, mapper, 65536)?;
    let stored = transfer(compiled.plan())?;
    compiled.verify(target, role, &stored)?;
    Ok(stored)
}
