//! Composition by a downstream application. Each role is optional. The same
//! library can serve a fixed interface without ever constructing a Consumer.
use adapters::{Broker, Http, HttpPublisher};
use std::sync::Arc;
use wot::host::{
    Behavior, BoxFuture, Branch, Builder, ConsumedThing, Consumer, ExposedThing, Key, Map, Name,
    Options, Outcome, Processor, Producer, Reply, Request, Result, Servient, ThingDescription,
    ThingModel, Value,
    binding::{Codec, Executor},
    consumer::Response,
    description::{Discovery, Identity, InstanceSpec},
    preparation::PreparedConsumer,
    producer::Handled,
    runtime::{Peer, Security},
};
use wot::{Failure, Operation};

pub fn configure(
    executor: Arc<dyn Executor>,
    security: Arc<dyn Security>,
    codecs: Vec<Arc<dyn Codec>>,
) -> Builder {
    Builder {
        executor,
        security,
        codecs,
        clients: vec![],
        servers: vec![],
        drivers: vec![],
        max_active: 256,
        max_controls: 16,
    }
}

pub fn client_only<P: Send + Sync + 'static>(
    mut config: Builder,
    client: Http<P>,
) -> Result<Servient> {
    config.clients.push(Arc::new(client));
    config.start()
}

pub fn server_only<R: Send + Sync + 'static>(
    mut config: Builder,
    server: HttpPublisher<R>,
) -> Result<Servient> {
    config.servers.push(Arc::new(server));
    config.start()
}

pub fn combined<P, R, S>(
    mut config: Builder,
    client: Http<P>,
    broker: Arc<Broker<S>>,
    server: HttpPublisher<R>,
) -> Result<Servient>
where
    P: Send + Sync + 'static,
    R: Send + Sync + 'static,
    S: Send + Sync + 'static,
{
    config.clients.push(Arc::new(client));
    config.drivers.push(broker.clone());
    config.clients.push(broker);
    config.servers.push(Arc::new(server));
    config.start()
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
) -> Outcome<Reply> {
    let thing = consumer.consume(td)?;
    let level = Name::from("level");
    let ack = thing
        .write(level.clone(), Value::Number("42".into()), options())
        .await?;
    if matches!(ack.branch, Branch::Additional { success: false, .. }) {
        return Ok(ack);
    }
    thing.read(level, options()).await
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

pub async fn control(
    thing: &ConsumedThing,
    action: Name,
    options: impl Fn() -> Options,
) -> Outcome<Response> {
    let request = Request::Invoke {
        action,
        input: None,
    };
    let response = thing.execute(request, options()).await?;
    if let Response::Accepted {
        invocation: Some(job),
        ..
    } = &response
        && job.can_query()
    {
        let status = job.query(options()).await?;
        if matches!(status.state, wot::ActionState::Pending) && job.can_cancel() {
            return Ok(Response::Finished(job.cancel(options()).await?));
        }
    }
    Ok(response)
}

pub async fn notifications(
    thing: &ConsumedThing,
    property: Name,
    event: Name,
    options: impl Fn() -> Options,
) -> Outcome<(Response, Response)> {
    let changes = thing.execute(Request::Observe(property), options()).await?;
    let events = thing
        .execute(Request::Subscribe { event, input: None }, options())
        .await?;
    Ok((changes, events))
}

pub async fn receive_one(
    mut subscription: wot::host::Subscription,
    options: Options,
) -> Outcome<Option<wot::host::consumer::Notification>> {
    let notification = subscription.next().await?;
    subscription.stop(None, options).await?;
    Ok(notification)
}

/// An inventory can keep compact device records and create a live registration
/// only while the application needs one. No per-device compilation cache.
pub struct Fleet {
    prototype: ThingDescription,
    compiled: Arc<PreparedConsumer>,
}

impl Fleet {
    pub fn new(consumer: &Consumer, prototype: ThingDescription) -> Result<Self> {
        Ok(Self {
            compiled: consumer.prepare(&prototype)?,
            prototype,
        })
    }

    pub fn open(&self, device: Identity) -> Result<ConsumedThing> {
        self.compiled.attach(self.prototype.with_identity(device)?)
    }
}

/// A gateway can suspend one inbound handler on a separately authorized
/// outbound request. The publishing binding retains the original reply path.
pub struct Gateway {
    pub upstream: Arc<ConsumedThing>,
    pub names: Map<Name>,
}

impl Behavior for Gateway {
    fn supports(&self, key: &Key) -> bool {
        key.op == Operation::ReadProperty
            && key.name.as_ref().is_some_and(|n| {
                self.names.get(n).is_some_and(|upstream| {
                    self.upstream
                        .description()
                        .interface()
                        .operations()
                        .contains_key(&Key::named(Operation::ReadProperty, upstream.clone()))
                })
            })
    }

    fn handle(
        &self,
        _caller: &Peer,
        request: Request,
        mut options: Options,
    ) -> BoxFuture<'_, Result<Handled>> {
        Box::pin(async move {
            let Request::Read(local) = request else {
                return Err(Failure::Unsupported);
            };
            let name = self.names.get(&local).ok_or(Failure::Unsupported)?;
            options.variables.clear();
            let reply = self
                .upstream
                .read(name.clone(), options)
                .await
                .map_err(|error| error.cause)?;
            if !matches!(reply.branch, Branch::Primary) {
                return Err(Failure::Unsupported);
            }
            Ok(Handled::Finished(reply))
        })
    }
}

pub async fn expose(
    producer: &Producer,
    processor: &Processor,
    model: &ThingModel,
    identity: Identity,
    spec: InstanceSpec,
    app: Arc<dyn Behavior>,
) -> Result<ExposedThing> {
    let td = producer.describe(processor, model, identity, spec)?;
    producer.expose(td, app).await
}

pub async fn retire(exposed: ExposedThing, servient: Servient) -> Result<usize> {
    exposed.withdraw();
    servient.shutdown().await
}
