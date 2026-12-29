//! External application with an existing Hyper client and independently
//! scripted HTTP peer. The TD is read through the ordinary public Processor.
use super::*;
use adapters::meter::{Bank, Binding, Driver, Frame, Mapper, Port, Read, Stored};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request as HttpRequest, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use std::{
    io::{BufRead, BufReader, Write},
    net::{SocketAddrV4, TcpListener},
    thread,
};
use tokio::{net::TcpStream, runtime::Runtime, sync::Semaphore};
use wot::{Dispatch, provisioning, retained::description::Document, scoped as loan};

const DOCUMENT: &str = include_str!("meter.td.json");
fn admit(source: &str, endpoint: SocketAddrV4) -> Result<ThingDescription> {
    Processor {
        max_document_bytes: 4096,
        max_depth: 16,
        contexts: Map::new(),
        models: Map::new(),
    }
    .admit(Document {
        bytes: source.as_bytes().into(),
        retrieved_from: Some(format!("http://{endpoint}/td").into()),
    })
}
fn key() -> Key {
    Key::named(ReadProperty, "x".into())
}
fn fixed(td: &ThingDescription, id: &str) -> Fixed {
    let mut target = td.fixed();
    target.set(Scope::Thing, "id".into(), v("99")).unwrap();
    target.set(prop(), "id".into(), v(id)).unwrap();
    target.require(key(), prop(), "id".into()).unwrap();
    target
}

// The application owns progress and a single in-flight permit. This test
// runs from a synchronous caller. Never block within an async reactor.
struct Service {
    endpoint: SocketAddrV4,
    runtime: Runtime,
    permit: Semaphore,
    a: AtomicBool,
    b_denied: AtomicBool,
    slot: AtomicUsize,
    rotated: AtomicBool,
    sends: AtomicUsize,
}
impl Service {
    fn new(endpoint: SocketAddrV4) -> Self {
        Self {
            endpoint,
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap(),
            permit: Semaphore::new(1),
            a: AtomicBool::new(true),
            b_denied: AtomicBool::new(false),
            slot: AtomicUsize::new(7),
            rotated: AtomicBool::new(false),
            sends: AtomicUsize::new(0),
        }
    }
    fn mapper(&self) -> Mapper<'_> {
        Mapper {
            port: self,
            key_slot: 7,
        }
    }
    fn live(self: &Arc<Self>, selected: Option<Stored>) -> Servient {
        Builder::new(vec![])
            .client(Binding {
                port: self.clone(),
                key_slot: 7,
                selected,
            })
            .build()
    }
    async fn request(&self, read: Read, output: &mut [u8]) -> wot::Outcome<Frame> {
        let socket = TcpStream::connect(read.endpoint)
            .await
            .map_err(|_| wot::Error::before(Failure::Transport))?;
        let (mut client, connection) = http1::handshake(TokioIo::new(socket))
            .await
            .map_err(|_| wot::Error::before(Failure::Transport))?;
        let driver = tokio::spawn(connection);
        let bank = match read.bank {
            Bank::A => "a",
            Bank::B => "b",
        };
        self.available(read).map_err(wot::Error::before)?;
        let message = HttpRequest::get(format!("/{bank}/{}", read.resource))
            .header("Host", read.endpoint.to_string())
            .header(
                "X-Meter-Key",
                if self.rotated.load(SeqCst) {
                    "test-2"
                } else {
                    "test-1"
                },
            )
            .header("Connection", "close")
            .body(Empty::<Bytes>::new())
            .unwrap();
        self.sends.fetch_add(1, SeqCst);
        let reply = client
            .send_request(message)
            .await
            .map_err(|_| wot::Error::uncertain(Failure::Transport))?;
        let status = reply.status().as_u16();
        let decoded = async {
            if reply
                .headers()
                .get("content-type")
                .and_then(|h| h.to_str().ok())
                != Some("application/json")
            {
                return Err(Failure::InvalidData);
            }
            let body = Limited::new(reply.into_body(), 1024)
                .collect()
                .await
                .map_err(|_| Failure::Transport)?
                .to_bytes();
            let text: String = serde_json::from_slice(&body).map_err(|_| Failure::InvalidData)?;
            output
                .get_mut(..text.len())
                .ok_or(Failure::Capacity)?
                .copy_from_slice(text.as_bytes());
            Ok(text.len())
        }
        .await;
        drop(client);
        let _ = driver.await;
        Ok(Frame { status, decoded })
    }
}
impl Port for Service {
    fn available(&self, r: Read) -> Result<()> {
        if self.endpoint != r.endpoint
            || r.key_slot as usize != self.slot.load(SeqCst)
            || (r.bank == Bank::B && self.b_denied.load(SeqCst))
        {
            return Err(Failure::Denied);
        }
        if r.bank == Bank::A && !self.a.load(SeqCst) {
            return Err(Failure::Unsupported);
        }
        Ok(())
    }
    fn get(&self, r: Read, out: &mut [u8]) -> wot::Outcome<Frame> {
        let _permit = self
            .permit
            .try_acquire()
            .map_err(|_| wot::Error::before(Failure::Capacity))?;
        self.runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(4), self.request(r, out))
                .await
                .map_err(|_| wot::Error::uncertain(Failure::Deadline))?
        })
    }
}

// The peer does not see the TD, chosen route, expected resource or key store.
fn peer_script(
    script: Vec<(u16, &'static str)>,
) -> (SocketAddrV4, thread::JoinHandle<Vec<(String, String)>>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let std::net::SocketAddr::V4(endpoint) = listener.local_addr().unwrap() else {
        unreachable!()
    };
    listener.set_nonblocking(true).unwrap();
    (
        endpoint,
        thread::spawn(move || {
            let mut received = vec![];
            for (status, body) in script {
                let end = Instant::now() + Duration::from_secs(5);
                let mut socket = loop {
                    match listener.accept() {
                        Ok((s, _)) => break s,
                        Err(e)
                            if e.kind() == std::io::ErrorKind::WouldBlock
                                && Instant::now() < end =>
                        {
                            thread::sleep(Duration::from_millis(1))
                        }
                        Err(e) => panic!("missing request: {e}"),
                    }
                };
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut lines = BufReader::new(&socket).lines().map(|l| l.unwrap());
                let line = lines.next().unwrap();
                let headers = lines
                    .take_while(|l| !l.is_empty())
                    .map(|l| l.to_ascii_lowercase())
                    .collect::<Vec<_>>();
                assert!(headers.contains(&format!("host: {endpoint}")));
                let keys = headers
                    .iter()
                    .filter_map(|l| l.strip_prefix("x-meter-key: "))
                    .collect::<Vec<_>>();
                assert_eq!(keys.len(), 1);
                received.push((line, keys[0].into()));
                if status != 0 {
                    write!(socket,"HTTP/1.1 {status} Reply\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
                }
            }
            received
        }),
    )
}

fn prepare<'a>(target: &'a Fixed, service: &Service) -> Result<provisioning::Compiled<'a, Read>> {
    provisioning::prepare(target, Role::Consumer, &service.mapper(), 100)
}
fn stored(target: &Fixed, service: &Service) -> Stored {
    let compiled = prepare(target, service).unwrap();
    let bytes = Stored::encode(compiled.plan()).unwrap();
    let store = Stored::decode(bytes).unwrap();
    compiled
        .verify(target, Role::Consumer, &store.plan())
        .unwrap();
    store
}
fn scoped_read(store: &Stored, port: &dyn Port) -> wot::Outcome<(Branch, String)> {
    let mut out = [0xaa; 128];
    let loan::Update::Reply { response, bytes } = run(firmware::meter(store, port, &mut out))?
    else {
        panic!()
    };
    Ok((
        response.branch,
        std::str::from_utf8(&out[..bytes]).unwrap().to_owned(),
    ))
}
fn retained_read(thing: &ConsumedThing) -> Outcome<(Branch, String)> {
    let r = run(thing.read("x".into(), options()))?;
    let Some(Value::Text(text)) = r.value else {
        panic!()
    };
    Ok((r.response.branch(), text.to_string()))
}

#[test]
fn one_document_two_owners_and_a_pinned_retained_method() {
    let (endpoint, observed) = peer_script(vec![
        (200, "\"20\""),
        (200, "\"20\""),
        (200, "\"20\""),
        (404, "\"missing\""),
        (404, "\"missing\""),
        (200, "false"),
        (200, "false"),
        (0, ""),
        (0, ""),
    ]);
    let service = Arc::new(Service::new(endpoint));
    let td = admit(DOCUMENT, endpoint).unwrap();
    let target = fixed(&td, "17");
    service.b_denied.store(true, SeqCst); // never evaluated after /a wins
    let stored = stored(&target, &service);
    let live = service.live(None);
    let thing = live
        .consumer()
        .unwrap()
        .consume_fixed(fixed(&td, "17"))
        .unwrap();
    let pinned = service.live(Some(
        Stored::decode(Stored::encode(stored.plan()).unwrap()).unwrap(),
    ));
    let installed = pinned
        .consumer()
        .unwrap()
        .consume_fixed(fixed(&td, "17"))
        .unwrap();
    assert_eq!(
        retained_read(&thing).unwrap(),
        (Branch::Primary, "20".into())
    );
    assert_eq!(
        scoped_read(&stored, service.as_ref()).unwrap(),
        (Branch::Primary, "20".into())
    );
    assert_eq!(
        retained_read(&installed).unwrap(),
        (Branch::Primary, "20".into())
    );
    service.rotated.store(true, SeqCst);
    let diagnostic = (
        Branch::Additional {
            index: 0,
            success: false,
        },
        "missing".to_string(),
    );
    assert_eq!(retained_read(&thing).unwrap(), diagnostic);
    assert_eq!(scoped_read(&stored, service.as_ref()).unwrap(), diagnostic);
    for (cause, dispatch, branch) in [
        (
            Failure::InvalidData,
            Dispatch::Accepted,
            Some(Branch::Primary),
        ),
        (Failure::Transport, Dispatch::Possible, None),
    ] {
        let left = retained_read(&thing).unwrap_err();
        let right = scoped_read(&stored, service.as_ref()).unwrap_err();
        assert_eq!(
            (left.cause, left.dispatch, left.response.map(|r| r.branch())),
            (cause, dispatch, branch)
        );
        assert_eq!(
            (
                right.cause,
                right.dispatch,
                right.response.map(|r| r.branch)
            ),
            (cause, dispatch, branch)
        );
    }
    assert_eq!(service.sends.load(SeqCst), 9);
    for (i, (line, key)) in observed.join().unwrap().into_iter().enumerate() {
        assert_eq!(line, "GET /a/17 HTTP/1.1");
        assert_eq!(key, if i < 3 { "test-1" } else { "test-2" });
    }
}

#[test]
fn replacement_capacity_and_credential_change_are_checked_before_io() {
    let (endpoint, observed) = peer_script(vec![(200, "\"68\""), (200, "\"68\"")]);
    let service = Arc::new(Service::new(endpoint));
    let live = service.live(None);
    let consumer = live.consumer().unwrap();
    let td = admit(&DOCUMENT.replace("\"C\"", "\"F\""), endpoint).unwrap();
    let target = fixed(&td, "18");
    let saved = consumer.prepare_fixed(fixed(&td, "18")).unwrap();
    let old = stored(&target, &service);
    let pinned = service.live(Some(stored(&target, &service)));
    let driver = Driver(service.as_ref());
    let borrowed = loan::ConsumedThing::install(old.plan(), &driver, ()).unwrap();
    let thing = consumer.attach(&saved).unwrap();
    let denied = || run(firmware::read(&borrowed, "x", &mut [0; 8])).unwrap_err();
    let permit = service.permit.try_acquire().unwrap();
    assert_eq!(denied(), wot::Error::before(Failure::Capacity));
    assert_eq!(retained_read(&thing).unwrap_err().cause, Failure::Capacity);
    drop(permit);
    let mut wrong = options();
    wrong.variables.insert("id".into(), v("17"));
    assert_eq!(
        run(thing.read("x".into(), wrong)).err().unwrap().cause,
        Failure::Conflict
    );
    service.slot.store(9, SeqCst);
    assert_eq!(denied(), wot::Error::before(Failure::Denied));
    assert_eq!(
        retained_read(&thing).unwrap_err().dispatch,
        Dispatch::Excluded
    );
    assert!(matches!(prepare(&target, &service), Err(Failure::Denied)));
    assert!(matches!(consumer.attach(&saved), Err(Failure::Denied)));
    service.slot.store(7, SeqCst);
    service.a.store(false, SeqCst);
    assert_eq!(denied(), wot::Error::before(Failure::Unsupported));
    assert!(matches!(
        loan::ConsumedThing::install(old.plan(), &driver, ()),
        Err(Failure::Unsupported)
    ));
    assert!(matches!(
        pinned.consumer().unwrap().consume_fixed(fixed(&td, "18")),
        Err(Failure::Unsupported)
    ));
    assert_eq!(service.sends.load(SeqCst), 0);
    let fresh = consumer.attach(&saved).unwrap();
    assert_eq!(fresh.selected(&key()).unwrap().form().index(), 1);
    let replacement = stored(&target, &service);
    assert_eq!(replacement.plan().routes[0].unit, Some("F"));
    assert_eq!(retained_read(&fresh).unwrap().1, "68");
    assert_eq!(scoped_read(&replacement, service.as_ref()).unwrap().1, "68");
    assert_eq!(
        observed.join().unwrap(),
        vec![("GET /b/18 HTTP/1.1".into(), "test-1".into()); 2]
    );
}

#[test]
fn read_back_the_emitted_storage_and_refuse_changed_dependencies() {
    let endpoint = "127.0.0.1:4567".parse().unwrap();
    let service = Service::new(endpoint);
    let td = admit(DOCUMENT, endpoint).unwrap();
    let target = fixed(&td, "17");
    let compiled = prepare(&target, &service).unwrap();
    let bytes = Stored::encode(compiled.plan()).unwrap();
    // Independent expected bytes. The port is 0x11d7. No credential bytes.
    assert_eq!(
        bytes,
        [1, 2, 0, b'C', 0, 7, 127, 0, 0, 1, 0x11, 0xd7, 0, 17]
    );
    let actual = Stored::decode(bytes).unwrap();
    for i in 0..bytes.len() {
        let mut changed = bytes;
        changed[i] = match i {
            1 => 1,
            3 => b'F',
            _ => bytes[i] ^ 1,
        };
        if let Ok(stored) = Stored::decode(changed) {
            assert_eq!(
                compiled.verify(&target, Role::Consumer, &stored.plan()),
                Err(Failure::InvalidDescription)
            );
        }
    }
    let verify = |target: &Fixed| compiled.verify(target, Role::Consumer, &actual.plan());
    let serialized = String::from_utf8(td.serialize().unwrap()).unwrap();
    verify(&fixed(&admit(&serialized, endpoint).unwrap(), "17")).unwrap();
    assert!(
        compiled
            .verify(&target, Role::Producer, &actual.plan())
            .is_err()
    );
    assert!(verify(&fixed(&td, "18")).is_err());
    assert!(
        verify(&fixed(
            &admit(DOCUMENT, "127.0.0.1:4568".parse().unwrap()).unwrap(),
            "17"
        ))
        .is_err()
    );
    let mut unconfined = td.fixed();
    unconfined.set(Scope::Thing, "id".into(), v("99")).unwrap();
    unconfined.set(prop(), "id".into(), v("17")).unwrap();
    assert!(verify(&unconfined).is_err());
    for source in [
        DOCUMENT.replace("/a/", "/b/"),
        DOCUMENT.replace("\"C\"", "\"F\""),
        DOCUMENT.replace("X-Meter-Key", "Other"),
        DOCUMENT.replace("\"schema\":", "\"success\":true,\"schema\":"),
        DOCUMENT.replace(
            "\"title\":",
            "\"base\":\"http://127.0.0.1:5555/\",\"title\":",
        ),
        DOCUMENT.replace("\"title\":", "\"profile\":\"urn:example:other\",\"title\":"),
    ] {
        let changed = admit(&source, endpoint).unwrap();
        assert!(verify(&fixed(&changed, "17")).is_err());
    }
    for source in [
        DOCUMENT.replace("\"readOnly\": true", "\"readOnly\": true,\"op\":[]"),
        DOCUMENT.replace(
            "\"readOnly\": true",
            "\"readOnly\": true,\"readOnly\":false",
        ),
        DOCUMENT.replace("\"href\":", "\"op\":[],\"href\":"),
        DOCUMENT.replace("\"unit\": \"C\"", "\"type2\":\"object\""),
        DOCUMENT.replace("\"type\": \"string\"", "\"type\": \"object\""),
        DOCUMENT.replace("\"schema\": \"problem\"", "\"schema\":\"lost\""),
        DOCUMENT.replace("\"security\": \"key\"", "\"security\":\"missing\""),
        DOCUMENT.replace("{id}", "{unknown}"),
        DOCUMENT.replace("header", "body"),
        DOCUMENT.replace("/a/", "//a/"),
    ] {
        assert!(admit(&source, endpoint).is_err(), "{source}");
    }
    assert_eq!(service.sends.load(SeqCst), 0);
}

#[test]
fn projection_defaults_and_mapping_limits_apply_to_both_owners() {
    let endpoint = "127.0.0.1:4567".parse().unwrap();
    let service = Arc::new(Service::new(endpoint));
    let live = service.live(None);
    let td = admit(DOCUMENT, endpoint).unwrap();
    assert!(td.profiles().is_empty());
    let other = admit(
        &DOCUMENT
            .replace("/a/{id}", "coap://example.org/data/{id}")
            .replace("/b/{id}", "coap://example.org/backup/{id}"),
        endpoint,
    )
    .unwrap();
    assert_eq!(other.forms().next().unwrap().scheme(), "coap");
    assert!(matches!(
        prepare(&fixed(&other, "17"), &service),
        Err(Failure::Unsupported)
    ));
    assert_eq!(td.operations().count(), 2);
    for (key, f) in td.operations() {
        assert_eq!(key.op, ReadProperty);
        assert_eq!(f.security(), &[Name::from("key")]);
        assert_eq!(f.response.media_type.as_ref(), "application/json");
        assert!(!f.additional[0].success);
        assert!(td.variable(&f.scope, "id").unwrap().0 == prop());
    }
    for source in [
        DOCUMENT.replace("\"title\":","\"profile\":\"urn:example:private\",\"title\":"),
        DOCUMENT.replace("\"security\": \"key\"","\"security\":[\"key\",\"second\"]")
            .replace("\"local\": {", "\"second\":{\"scheme\":\"apikey\",\"in\":\"header\",\"name\":\"X-Other\"},\"local\":{"),
        DOCUMENT.replace("X-Meter-Key","Other"),
        DOCUMENT.replace("\"readOnly\": true","\"readOnly\": false"),
        DOCUMENT.replace("\"schema\":", "\"success\":true,\"schema\":"),
        DOCUMENT.replace("\"additionalResponses\":", "\"response\":{\"contentType\":\"text/plain\"},\"additionalResponses\":"),
    ]{
        let td=admit(&source,endpoint).unwrap();
        if source.contains("profile"){assert_eq!(td.profiles()[0].as_ref(),"urn:example:private");}
        if source.contains("text/plain"){
            let f=td.forms().next().unwrap();
            assert_eq!(f.response.media_type.as_ref(),"text/plain");
            assert_eq!(f.additional[0].media_type.as_ref(),"application/json");
        }
        assert!(matches!(prepare(&fixed(&td,"17"),&service),Err(Failure::Unsupported)));
        assert!(matches!(live.consumer().unwrap().consume_fixed(fixed(&td,"17")),Err(Failure::Unsupported)));
    }
    assert_eq!(service.sends.load(SeqCst), 0);
}

#[test]
fn no_std_driver_accepts_a_borrowed_non_send_service_and_runtime_changes() {
    use std::cell::Cell;
    struct Local(Cell<usize>);
    impl Port for Local {
        fn available(&self, _: Read) -> Result<()> {
            Ok(())
        }
        fn get(&self, r: Read, out: &mut [u8]) -> wot::Outcome<Frame> {
            self.0.set(self.0.get() + 1);
            out[..2].copy_from_slice(if r.resource == 17 { b"20" } else { b"68" });
            Ok(Frame {
                status: 200,
                decoded: Ok(2),
            })
        }
    }
    let local = Local(Cell::new(0));
    let endpoint = "127.0.0.1:4567".parse().unwrap();
    let service = Service::new(endpoint);
    let c = stored(&fixed(&admit(DOCUMENT, endpoint).unwrap(), "17"), &service);
    let f = stored(
        &fixed(
            &admit(&DOCUMENT.replace("\"C\"", "\"F\""), endpoint).unwrap(),
            "18",
        ),
        &service,
    );
    for (s, u, n) in [(&c, "C", "20"), (&f, "F", "68"), (&c, "C", "20")] {
        assert_eq!(s.plan().routes[0].unit, Some(u));
        assert_eq!(scoped_read(s, &local).unwrap().1, n);
    }
    assert_eq!(local.0.get(), 3);
}

// The downstream listener is injected. Only the upstream leg uses TCP.
// The app owns the read-back record. No self-referential borrowed Thing.
struct Bridge {
    source: Stored,
    port: Arc<Service>,
}
impl Behavior for Bridge {
    fn answers(&self, path: &PreparedForm) -> Option<Answers> {
        let description::AffordanceKind::Property { schema, .. } = &path.form().affordance()?.kind
        else {
            return None;
        };
        let Value::Text(unit) = schema.terms.get("unit")? else {
            return None;
        };
        (path.key() == &key()
            && schema.string_with_unit()
            && schema.read_only
            && self.source.plan().routes[0].unit == Some(unit.as_ref()))
        .then_some(Answers::Finish)
    }
    fn handle<'a>(
        &'a self,
        _: &'a Peer,
        path: &'a PreparedForm,
        _: &'a Request,
        _: Options,
    ) -> BoxFuture<'a, Result<Handled>> {
        Box::pin(async move {
            let (branch, text) =
                scoped_read(&self.source, self.port.as_ref()).map_err(|e| e.cause)?;
            if branch.negative() {
                return Err(Failure::InvalidData);
            }
            let mut waiting = true;
            std::future::poll_fn(move |cx| {
                if std::mem::take(&mut waiting) {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            Ok(Handled::Finished(Reply {
                response: path.response(None)?,
                value: Some(v(&text)),
            }))
        })
    }
}

struct Front;
impl adapters::HttpServer for Front {
    fn qualify(&self, path: &PreparedForm, method: &str) -> Result<Option<Name>> {
        let form = path.form();
        Ok((method == "GET"
            && form.href() == "http://127.0.0.1:8080/out"
            && form.security() == [Name::from("local")]
            && form.additional.is_empty())
        .then(|| form.href().into()))
    }
}
impl Codec for Front {
    fn supports(&self, media: &str, coding: Option<&str>) -> bool {
        media == "application/json" && coding.is_none()
    }
    fn encode(&self, value: &Value, _: &str, _: Option<&str>) -> Result<Vec<u8>> {
        let Value::Text(s) = value else {
            return Err(Failure::Unsupported);
        };
        serde_json::to_vec(s.as_ref()).map_err(|_| Failure::InvalidData)
    }
    fn decode(&self, bytes: &[u8], _: &str, _: Option<&str>) -> Result<Value> {
        serde_json::from_slice::<String>(bytes)
            .map(|s| v(&s))
            .map_err(|_| Failure::InvalidData)
    }
}
struct Sink(Arc<AtomicUsize>);
impl ReturnPath for Sink {
    fn deliver(self: Box<Self>, _: Origin, answer: Answer) -> BoxFuture<'static, Outcome<()>> {
        let Answer::Start(Handled::Finished(r)) = answer else {
            panic!()
        };
        assert!(r.value == Some(v("20")));
        self.0.fetch_add(1, SeqCst);
        Box::pin(async { Ok(()) })
    }
}
#[test]
fn mixed_gateway_withholds_only_the_withdrawn_leg() {
    let (endpoint, observed) = peer_script(vec![(200, "\"20\""); 2]);
    let port = Arc::new(Service::new(endpoint));
    let source = stored(&fixed(&admit(DOCUMENT, endpoint).unwrap(), "17"), &port);
    let app = Arc::new(Bridge { source, port });
    let router = Arc::new(adapters::Listener::new(Front));
    let live = Builder::new(vec![Arc::new(Front)])
        .server(adapters::HttpPublisher {
            router: router.clone(),
        })
        .build();
    let downstream = r#"{
      "@context":"https://www.w3.org/2022/wot/td/v1.1","title":"Outlet",
      "securityDefinitions":{"local":{"scheme":"nosec"}},"security":"local",
      "properties":{"x":{"readOnly":true,"unit":"C","type":"string","forms":[{"href":"/out"}]}}
    }"#;
    let expose = |unit: &str| {
        let td = admit(
            &downstream.replace("\"C\"", unit),
            "127.0.0.1:8080".parse().unwrap(),
        )
        .unwrap();
        run(live.producer().unwrap().expose(td, app.clone()))
    };
    let route = || {
        router
            .route("GET".into(), "http://127.0.0.1:8080/out".into())
            .unwrap()
    };
    assert!(matches!(expose("\"F\""), Err(Failure::Unsupported)));
    let old = expose("\"C\"").unwrap();
    let deliveries = Arc::<AtomicUsize>::default();
    let request = || Incoming::Start(Request::Read("x".into()));
    let sink = || Box::new(Sink(deliveries.clone()));
    let original = route();
    let mut first = std::pin::pin!(original.dispatch(peer(), request(), options(), sink()));
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    old.withdraw();
    let _fresh = expose("\"C\"").unwrap();
    assert!(matches!(
        run(first),
        Err(DispatchError::Withheld {
            cause: Failure::Retired,
            ..
        })
    ));
    assert_eq!(deliveries.load(SeqCst), 0);
    let replacement = route();
    let mut second = std::pin::pin!(replacement.dispatch(peer(), request(), options(), sink()));
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(run(second).is_ok());
    assert_eq!(deliveries.load(SeqCst), 1);
    assert_eq!(
        observed.join().unwrap(),
        vec![("GET /a/17 HTTP/1.1".into(), "test-1".into()); 2]
    );
}
