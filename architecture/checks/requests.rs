use super::*;
use adapters::*;
use std::{
    io::{BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener, TcpStream},
};

// Literal codec and one-message HTTP/1.1 service for these loopback inputs only.
struct Literal;
impl Codec for Literal {
    fn supports(&self, m: &str, _: Option<&str>) -> bool {
        m == "application/json"
    }
    fn encode(&self, value: &Value, _: &str, _: Option<&str>) -> Result<Vec<u8>> {
        match value {
            Value::Text(s) if s.as_ref() == "on" => Ok(br#""on""#.to_vec()),
            Value::Array(names) if names == &[v("x")] => Ok(br#"["x"]"#.to_vec()),
            _ => Err(Failure::InvalidData),
        }
    }
    fn decode(&self, b: &[u8], _: &str, _: Option<&str>) -> Result<Value> {
        match b {
            br#"{"x":"on","other":"private"}"# => Ok(Value::Object(Map::from([
                ("x".into(), v("on")),
                ("other".into(), v("private")),
            ]))),
            br#""on""# => Ok(v("on")),
            b"invalid" => Err(Failure::InvalidData),
            _ => Err(Failure::Unsupported),
        }
    }
}
struct LocalPool {
    addr: SocketAddr,
    enable: AtomicBool,
}
struct LocalService {
    addr: SocketAddr,
    account: Name,
    uri: String,
    method: String,
}
impl Pool for LocalPool {
    fn qualify(&self, f: &Family<'_>, method: &str) -> Result<Option<Arc<dyn HttpService>>> {
        let prefix = format!("http://{}", self.addr);
        let uri = f
            .start
            .form()
            .href()
            .strip_prefix(&prefix)
            .ok_or(Failure::Denied)?;
        if uri == "/meters/{id}" && !self.enable.load(SeqCst) {
            return Ok(None);
        }
        if !matches!(
            uri,
            "/meters/{id}" | "/default" | "/selected" | "/x" | "/list/{id}" | "/unmapped"
        ) {
            return Ok(None);
        }
        Ok(Some(Arc::new(LocalService {
            account: "local".into(),
            addr: self.addr,
            uri: uri.into(),
            method: method.to_owned(),
        })))
    }
}

impl HttpService for LocalService {
    fn account(&self) -> &Name {
        &self.account
    }
    fn input(&self, _: &PreparedForm, _: &str) -> Input {
        Input::Required
    }
    fn confines(&self, _: &PreparedForm, scope: &Scope, name: &str, value: &Value) -> Result<bool> {
        Ok(self.uri == "/meters/{id}" && scope == &prop() && name == "id" && *value == v("17"))
    }
    fn member_variable(&self) -> Option<Name> {
        (self.uri == "/list/{id}").then(|| "id".into())
    }
    fn exchange<'a>(
        &'a self,
        call: &'a Exchange,
        payload: HttpPayload,
    ) -> BoxFuture<'a, Outcome<HttpReply>> {
        Box::pin(async move {
            let (path, body) = match payload {
                HttpPayload::Empty if self.uri == "/x" => (self.uri.clone(), vec![]),
                HttpPayload::Members { variable, value }
                    if variable.as_ref() == "id" && value.as_ref() == "x" =>
                {
                    (self.uri.replace("{id}", &value), vec![])
                }
                HttpPayload::Body(body)
                    if self.uri == "/meters/{id}"
                        && call.options().variables.get("id") == Some(&v("17")) =>
                {
                    (self.uri.replace("{id}", "17"), body)
                }
                HttpPayload::Body(body) if !self.uri.contains('{') => (self.uri.clone(), body),
                _ => return Err(Error::before(Failure::InvalidData)),
            };
            call.admit().map_err(Error::before)?;
            let mut stream =
                TcpStream::connect_timeout(&self.addr, Duration::from_secs(3)).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            write!(stream,"{} {} HTTP/1.1\r\nHost: {}\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",self.method,path,self.addr,body.len()).unwrap();
            stream.write_all(&body).unwrap();
            let (status, bytes) = receive(&mut BufReader::new(stream));
            assert_eq!(status, "HTTP/1.1 200 OK");
            Ok(HttpReply {
                accepted: false,
                status_resource: None,
                alternative: None,
                body: Ok((!bytes.is_empty()).then_some(bytes)),
            })
        })
    }
}
fn receive(socket: &mut impl BufRead) -> (String, Vec<u8>) {
    let mut line = String::new();
    socket.read_line(&mut line).unwrap();
    let mut size = 0;
    loop {
        let mut h = String::new();
        assert_ne!(socket.read_line(&mut h).unwrap(), 0);
        if h == "\r\n" {
            break;
        }
        if let Some(n) = h.strip_prefix("Content-Length: ") {
            size = n.trim().parse().unwrap()
        }
    }
    let mut body = vec![0u8; size];
    socket.read_exact(&mut body).unwrap();
    (line.trim().to_owned(), body)
}

#[test]
fn inspect_and_constrain_reselection_and_check_the_received_http_request() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("http://{addr}");
    let join = std::thread::spawn(move || {
        let mut seen = vec![];
        for (i, stream) in listener.incoming().take(6).enumerate() {
            let mut stream = BufReader::new(stream.unwrap());
            stream
                .get_ref()
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            seen.push(receive(&mut stream));
            let body = if i < 2 {
                ""
            } else if i == 3 || i == 5 {
                r#""on""#
            } else {
                r#"{"x":"on","other":"private"}"#
            };
            write!(stream.get_mut(),"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).unwrap();
        }
        seen
    });
    let pool = Arc::new(LocalPool {
        addr,
        enable: AtomicBool::new(true),
    });
    let station = Builder::new(vec![Arc::new(Literal)])
        .client(Http {
            pool: pool.clone(),
            actions: None,
        })
        .build();
    let c = station.consumer().unwrap();
    let t = local(&[
        (prop(), &[WriteProperty], &format!("{url}/meters/{{id}}")),
        (prop(), &[WriteProperty], &format!("{url}/default")),
    ]);
    let key = Key::named(WriteProperty, "x".into());
    let fixed = || {
        let mut f = t.fixed();
        f.set(prop(), "id".into(), v("17")).unwrap();
        f
    };
    let weak = c.prepare_fixed(fixed()).unwrap();
    let mut f = fixed();
    f.require(key.clone(), prop(), "id".into()).unwrap();
    let strict = c.prepare_fixed(f).unwrap();
    let a = c.attach(&strict).unwrap();
    let installed = a.selected(&key).unwrap();
    let input = &installed.inputs()["id"];
    assert!(input.scope == prop() && input.fixed == Some(v("17")));
    assert!(installed.form().href().ends_with("/meters/{id}"));
    pool.enable.store(false, SeqCst);
    assert!(matches!(c.attach(&strict), Err(Failure::Unsupported)));
    let b = c.attach(&weak).unwrap();
    assert!(
        b.selected(&key)
            .unwrap()
            .form()
            .href()
            .ends_with("/default")
    );
    let mut o = options();
    o.variables.insert("id".into(), v("17"));
    assert_eq!(
        run(b.write("x".into(), v("on"), o)).err().unwrap().dispatch,
        wot::Dispatch::Excluded
    );
    for x in [a, b] {
        run(x.write("x".into(), v("on"), options())).unwrap();
    }
    let collection = |suffix: &str| {
        local(&[
            (prop(), &[ReadProperty], &format!("{url}/x")),
            (
                Scope::Thing,
                &[ReadMultipleProperties],
                &format!("{url}/{suffix}"),
            ),
        ])
    };
    assert!(matches!(
        c.consume(collection("unmapped")),
        Err(Failure::Unsupported)
    ));
    for suffix in ["selected", "list/{id}"] {
        let t = c.consume(collection(suffix)).unwrap();
        if suffix.contains('{') {
            let selected = t.selected(&Key::root(ReadMultipleProperties)).unwrap();
            assert_eq!(selected.inputs()["id"].usage, Input::Derived);
            let mut wrong = options();
            wrong.variables.insert("id".into(), v("other"));
            assert_eq!(
                run(application::read_selected(&t, vec!["x".into()], wrong))
                    .err()
                    .unwrap()
                    .dispatch,
                wot::Dispatch::Excluded
            );
        }
        run(application::read_selected(&t, vec!["x".into()], options())).unwrap();
        let read = run(t.read("x".into(), options())).unwrap();
        assert!(read.value == Some(v("on")));
    }
    let seen = join.join().unwrap();
    assert_eq!(
        seen,
        [
            ("PUT /meters/17 HTTP/1.1".into(), br#""on""#.to_vec()),
            ("PUT /default HTTP/1.1".into(), br#""on""#.to_vec()),
            ("POST /selected HTTP/1.1".into(), br#"["x"]"#.to_vec()),
            ("GET /x HTTP/1.1".into(), vec![]),
            ("GET /list/x HTTP/1.1".into(), vec![]),
            ("GET /x HTTP/1.1".into(), vec![]),
        ]
    );
}

struct Method {
    account: Name,
    step: AtomicUsize,
}
struct Script(Arc<Method>);
impl Pool for Script {
    fn qualify(&self, _: &Family<'_>, _: &str) -> Result<Option<Arc<dyn HttpService>>> {
        Ok(Some(self.0.clone()))
    }
}
impl HttpService for Method {
    fn account(&self) -> &Name {
        &self.account
    }
    fn exchange<'a>(
        &'a self,
        _: &'a Exchange,
        _: HttpPayload,
    ) -> BoxFuture<'a, Outcome<HttpReply>> {
        let step = self.step.fetch_add(1, SeqCst);
        Box::pin(async move {
            let uri = match step {
                3 => "untrusted".to_string(),
                4 => "needs-body".to_string(),
                _ => format!("http://example.invalid/j/{step}"),
            };
            let body = match step {
                0 => Ok(None),
                2 => Ok(Some(b"invalid".to_vec())),
                6 => Err(Failure::Denied),
                _ => Err(Failure::Transport),
            };
            Ok(HttpReply {
                accepted: true,
                status_resource: Some(if step == 5 {
                    Location::WithBody(uri.into())
                } else {
                    Location::Independent(uri.into())
                }),
                alternative: None,
                body,
            })
        })
    }
}
struct Token(Name);
impl ActionControl for Token {
    fn query(&self, c: Exchange) -> BoxFuture<'_, Outcome<QueryResult>> {
        Box::pin(async move {
            c.admit().map_err(Error::before)?;
            Ok(QueryResult {
                reply: Reply {
                    response: c.path().response(None).unwrap(),
                    value: Some(Value::Text(self.0.clone())),
                },
                status: Some(Status {
                    state: wot::ActionState::Running,
                    output: None,
                }),
            })
        })
    }
    fn cancel(&self, _: Exchange) -> BoxFuture<'_, Outcome<Reply>> {
        unreachable!()
    }
}
struct Profile;
impl ActionProfile for Profile {
    fn supports(&self, f: &Family<'_>, _: &Name) -> Result<bool> {
        Ok(f.controls.len() == 1 && f.controls[0].key().op == QueryAction)
    }
    fn retain(
        self: Arc<Self>,
        _: &Exchange,
        uri: Name,
        account: Name,
        _: Option<&Reply>,
    ) -> Result<Control> {
        assert_eq!(account.as_ref(), "local");
        if uri.as_ref() == "needs-body" {
            return Ok(Control::WithAcknowledgement(Box::new(Token(uri))));
        }
        if !uri.starts_with("http://example.invalid/j/") {
            return Err(Failure::Denied);
        }
        Ok(Control::Independent(Box::new(Token(uri))))
    }
}

#[test]
fn recovery_requires_independent_evidence_and_live_authority() {
    let svc = Arc::new(Method {
        account: "local".into(),
        step: AtomicUsize::new(0),
    });
    let st = Builder::new(vec![Arc::new(Literal)])
        .client(Http {
            pool: Arc::new(Script(svc)),
            actions: Some(Arc::new(Profile)),
        })
        .build();
    let td = local(&[
        (action(), &[InvokeAction], "http://example.invalid/i"),
        (action(), &[QueryAction], "http://example.invalid/q"),
    ]);
    let mut t = st.consumer().unwrap().consume(td).unwrap();
    assert_eq!(t.progress("x"), Some(wot::Controls::Serial));
    let revoke = t.revoker();
    let invoke = || {
        run(t.execute(
            Request::Invoke {
                action: "x".into(),
                input: None,
            },
            options(),
        ))
    };
    let consumer::Response::Accepted {
        invocation: Some(job),
        ..
    } = invoke().unwrap()
    else {
        panic!()
    };
    assert_eq!(
        run(job.query(options())).unwrap().status.unwrap().state,
        wot::ActionState::Running
    );
    let mut recovered = vec![];
    for (step, cause) in [(1, Failure::Transport), (2, Failure::InvalidData)] {
        let consumer::Response::Recovery {
            failure,
            invocation,
        } = invoke().unwrap()
        else {
            panic!()
        };
        assert_eq!(
            (failure.cause, failure.dispatch),
            (cause, wot::Dispatch::Accepted)
        );
        assert_eq!(failure.response.unwrap().branch(), Branch::Primary);
        assert_eq!(
            invocation.query_path().unwrap().form().href(),
            "http://example.invalid/q"
        );
        let status = run(invocation.query(options())).unwrap();
        assert!(status.reply.value == Some(v(&format!("http://example.invalid/j/{step}"))));
        assert_eq!(invocation.progress(), wot::Controls::Serial);
        recovered.push(invocation);
    }
    for cause in [
        Failure::Denied,
        Failure::Transport,
        Failure::Transport,
        Failure::Denied,
    ] {
        assert_eq!(invoke().err().unwrap().cause, cause);
    }
    revoke.revoke();
    for handle in recovered {
        assert_eq!(
            run(handle.query(options())).err().unwrap().cause,
            Failure::Retired
        );
    }
}
