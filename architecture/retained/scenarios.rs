//! Executable architectural counterexamples. Start at the projection boundary
//! with hand-built semantic fixtures. No JSON parser, live SDK or executor.
use super::*;
use crate::{Dispatch, Role, provisioning};
use Operation::*;
use binding::*;
use consumer::Response;
use producer::*;
use std::{
    future::Future,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

fn poll<T>(future: std::pin::Pin<&mut impl Future<Output = T>>) -> Poll<T> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}
fn ready<T>(future: impl Future<Output = T>) -> T {
    match poll(std::pin::pin!(future)) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("unexpected suspension"),
    }
}
fn options() -> Options {
    Options {
        variables: Map::new(),
        deadline: Instant::now() + Duration::from_secs(60),
    }
}
use super::fixtures::*;

#[test]
fn defaults_root_and_shadowed_operands() {
    let old = projected(Edition::Td10, &[(event(), &[], "events")], None).unwrap();
    assert_eq!(old.operations().count(), 1);
    assert!(projected(Edition::Td11, &[(Scope::Thing, &[], "all")], None).is_err());
    let td = td(&[
        (event(), &[], "event/{id}"),
        (property(), &[], "prop/{id}"),
        (Scope::Thing, &[ReadAllProperties], "all/{id}"),
    ]);
    assert_eq!(td.operations().count(), 5);
    let root = td.root_forms().next().unwrap();
    assert_eq!(root.security()[0].as_ref(), "key");
    let e = td.forms_at(event()).next().unwrap();
    assert!(matches!(
        td.security_definitions()[&e.security()[0]],
        SecurityScheme::AllOf(_)
    ));
    let mut fixed = td.fixed();
    fixed
        .set(Scope::Thing, "id".into(), text("device"))
        .unwrap();
    fixed.set(property(), "id".into(), text("local")).unwrap();
    for f in td.forms() {
        let mut args = Map::new();
        fixed.merge(f, &mut args).unwrap();
        assert!(
            args["id"]
                == text(if f.scope == property() {
                    "local"
                } else {
                    "device"
                })
        );
    }
    assert_eq!(
        fixed.merge(root, &mut Map::from([("id".into(), text("other"))])),
        Err(Failure::Conflict)
    );
    assert!(
        fixed
            .merge(e, &mut Map::from([("secret".into(), text("x"))]))
            .is_err()
    );
}

struct Client<F>(bool, F);
impl<F: Fn(&Family<'_>) -> Result<bool> + Send + Sync + 'static> ClientBinding for Client<F> {
    fn reusable(&self) -> bool {
        self.0
    }
    fn qualify(self: Arc<Self>, family: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>> {
        if !(self.1)(&family)? {
            return Ok(None);
        }
        Ok(Some(Arc::new(Method)))
    }
}

struct Method;
impl ClientMethod for Method {
    fn open(&self, call: Exchange) -> BoxFuture<'_, Outcome<data::Stream>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
            data::Stream::new(call, Box::new(Partial), None)
        })
    }
    fn start<'a>(&'a self, call: Exchange, _: &'a Request) -> BoxFuture<'a, Outcome<Started>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
            let path = call.path();
            if path.key().op.subscription() {
                return Ok(Started::Subscribed {
                    acknowledgement: None,
                    source: Box::new(Receiver {
                        first: true,
                        observation: path.key().op == ObserveProperty,
                        state: Termination::Receiving,
                    }),
                });
            }
            let response = path.response(Some(0)).map_err(Error::accepted)?;
            if path.form().href() == "broken" {
                return Err(response.failed(Failure::Transport));
            }
            Ok(Started::Finished(Reply {
                response,
                value: None,
            }))
        })
    }
}
fn invoke(t: &ConsumedThing) -> Outcome<Reply> {
    match ready(t.execute(
        Request::Invoke {
            action: "x".into(),
            input: None,
        },
        options(),
    ))? {
        Response::Finished(r) => Ok(r),
        _ => panic!(),
    }
}

#[test]
fn exact_reuse_is_local_but_replacement_reconsiders_declines() {
    let a = td(&[(action(), &[], "unsupported"), (action(), &[], "fallback")]);
    let b = projected(
        Edition::Td11,
        &[(action(), &[], "preferred"), (action(), &[], "fallback")],
        Some(&a),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&a.0.structure, &b.0.structure));
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let svc = Builder::new(vec![])
        .client(Client(true, move |f: &Family<'_>| {
            calls.fetch_add(1, SeqCst);
            Ok(f.start.form().href() != "unsupported")
        }))
        .build();
    let c = svc.consumer().unwrap();
    let prepared = c.prepare(&a).unwrap();
    let mut first = c.attach(&prepared).unwrap();
    let other = c.attach(&prepared).unwrap();
    assert_eq!(count.load(SeqCst), 2);
    first.revoke();
    assert_eq!(invoke(&first).err().unwrap().cause, Failure::Retired);
    assert_eq!(invoke(&other).unwrap().response.form().href(), "fallback");
    assert_eq!(
        invoke(&c.consume(b).unwrap())
            .unwrap()
            .response
            .form()
            .href(),
        "preferred"
    );
    assert_eq!(count.load(SeqCst), 3);
    let foreign = Builder::new(vec![])
        .client(Client(true, |_: &Family<'_>| Ok(true)))
        .build();
    assert!(matches!(
        foreign.consumer().unwrap().attach(&prepared),
        Err(Failure::Conflict)
    ));
    drop(svc);
    assert_eq!(invoke(&other).err().unwrap().cause, Failure::Retired);
}

#[test]
fn a_changed_negative_answer_even_on_the_same_td() {
    let enabled = Arc::new(AtomicBool::new(false));
    let state = enabled.clone();
    let svc = Builder::new(vec![])
        .client(Client(false, move |f: &Family<'_>| {
            Ok(f.start.form().href() == "fallback" || state.load(SeqCst))
        }))
        .build();
    let c = svc.consumer().unwrap();
    let td = td(&[(action(), &[], "first"), (action(), &[], "fallback")]);
    let p = c.prepare(&td).unwrap();
    enabled.store(true, SeqCst);
    assert_eq!(
        invoke(&c.attach(&p).unwrap())
            .unwrap()
            .response
            .form()
            .href(),
        "first"
    );
}

#[test]
fn exact_control_tuple_and_failure_evidence() {
    let td = td(&[
        (action(), &[InvokeAction], "broken"),
        (action(), &[QueryAction], "q1"),
        (action(), &[QueryAction], "q2"),
        (action(), &[CancelAction], "c"),
    ]);
    let svc = Builder::new(vec![])
        .client(Client(true, |f: &Family<'_>| {
            let [q, c] = f.controls else { return Ok(false) };
            Ok(q.form().href() == "q2" && c.form().href() == "c")
        }))
        .build();
    let c = svc.consumer().unwrap();
    let error = invoke(&c.consume(td).unwrap()).err().unwrap();
    assert_eq!(error.dispatch, Dispatch::Accepted);
    let id = error.response.unwrap();
    assert_eq!(id.form().href(), "broken");
    assert_eq!(
        id.branch(),
        Branch::Additional {
            index: 0,
            success: false
        }
    );
}

struct Receiver {
    first: bool,
    observation: bool,
    state: Termination,
}
struct Responder;
impl Respond for Responder {
    fn send(self: Box<Self>, _: Value) -> BoxFuture<'static, Outcome<()>> {
        Box::pin(async { Ok(()) })
    }
}
fn peer() -> Peer {
    Peer::Authenticated {
        endpoint: "service".into(),
        issuer: "test".into(),
        subject: "tenant".into(),
    }
}

impl Source for Receiver {
    fn settle(&mut self) -> BoxFuture<'_, Outcome<()>> {
        Box::pin(async move {
            assert_eq!(self.state, Termination::Pending);
            self.state = Termination::Confirmed;
            Ok(())
        })
    }
    fn termination(&self) -> Termination {
        self.state
    }
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>> {
        Box::pin(async move {
            if self.state != Termination::Receiving {
                return Ok(None);
            }
            if self.first {
                self.first = false;
                yield_once().await;
            }
            Ok(Some(Delivery {
                peer: peer(),
                occurrence: Occurrence {
                    member: "x".into(),
                    resource: Map::new(),
                    data: self.observation.then(|| text("value")),
                },
                respond: Some(Box::new(Responder)),
            }))
        })
    }
    fn stop(&mut self, call: Exchange, _: Option<Value>) -> BoxFuture<'_, Outcome<Option<Reply>>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
            if self.state == Termination::Receiving {
                self.state = Termination::Pending;
                yield_once().await;
            }
            self.state = Termination::Detached;
            Ok(None)
        })
    }
}
async fn yield_once() {
    let mut started = false;
    std::future::poll_fn(move |cx| {
        if started {
            Poll::Ready(())
        } else {
            started = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}
fn subscribe(thing: &ConsumedThing, request: Request) -> Subscription {
    match ready(thing.execute(request, options())).unwrap() {
        Response::Subscribed { subscription, .. } => subscription,
        _ => panic!(),
    }
}
fn events(t: &ConsumedThing) -> Subscription {
    subscribe(
        t,
        Request::Subscribe {
            event: "x".into(),
            input: None,
        },
    )
}
fn consumer_service() -> Servient {
    Builder::new(vec![])
        .client(Client(true, |_: &Family<'_>| Ok(true)))
        .build()
}

#[test]
fn delegated_receiver_and_independent_reply_observe_local_retirement() {
    let svc = consumer_service();
    let mut t = svc
        .consumer()
        .unwrap()
        .consume(td(&[(event(), &[], "e")]))
        .unwrap();
    let revoke = t.revoker();
    let mut a = events(&t);
    let mut b = events(&t);
    drop(t);
    let mut delivery = std::pin::pin!(a.next());
    assert!(poll(delivery.as_mut()).is_pending());
    let reply = ready(delivery).unwrap().unwrap().reply.unwrap();
    let mut waiting = std::pin::pin!(b.next());
    assert!(poll(waiting.as_mut()).is_pending());
    revoke.revoke();
    let err = ready(waiting).err().unwrap();
    assert_eq!(
        (err.cause, err.dispatch),
        (Failure::Retired, Dispatch::Accepted)
    );
    assert_eq!(
        ready(reply.send(text("answer"))).unwrap_err().dispatch,
        Dispatch::Excluded
    );
}

#[test]
fn interrupted_stop_keeps_membership_and_issued_reply() {
    let svc = consumer_service();
    let t = svc
        .consumer()
        .unwrap()
        .consume(td(&[(event(), &[], "e")]))
        .unwrap();
    let mut a = events(&t);
    let mut next = Box::pin(a.next());
    assert!(poll(next.as_mut()).is_pending());
    let notice = ready(next).unwrap().unwrap();
    assert!(ready(a.stop(Some(text("extra")), options())).is_err());
    assert_eq!(a.termination(), Termination::Receiving);
    {
        let mut stop = std::pin::pin!(a.stop(None, options()));
        assert!(poll(stop.as_mut()).is_pending());
    }
    assert_eq!(a.termination(), Termination::Pending);
    let result = ready(a.stop(None, options())).unwrap();
    assert_eq!(result.termination, Termination::Detached);
    assert!(ready(a.next()).unwrap().is_none());
    drop(a);
    ready(notice.reply.unwrap().send(text("answer"))).unwrap();
}

#[test]
fn same_named_property_cannot_issue_an_event_reply() {
    let svc = consumer_service();
    let t = svc
        .consumer()
        .unwrap()
        .consume(td(&[
            (event(), &[], "e"),
            (property(), &[ObserveProperty], "p"),
        ]))
        .unwrap();
    let mut a = subscribe(&t, Request::Observe("x".into()));
    let mut next = std::pin::pin!(a.next());
    assert!(poll(next.as_mut()).is_pending());
    assert_eq!(ready(next).err().unwrap().cause, Failure::InvalidData);
}

#[test]
fn orphan_controls_and_denials_do_not_fall_back() {
    let svc = consumer_service();
    assert!(
        svc.consumer()
            .unwrap()
            .consume(td(&[(action(), &[CancelAction], "cancel")]))
            .is_err()
    );
    let svc = Builder::new(vec![])
        .client(Client(false, |_: &Family<'_>| Err(Failure::Denied)))
        .client(Client(true, |_: &Family<'_>| Ok(true)))
        .build();
    assert!(matches!(
        svc.consumer()
            .unwrap()
            .consume(td(&[(action(), &[], "invoke")])),
        Err(Failure::Denied)
    ));
}

#[test]
fn invalid_and_foreign_response_coordinates_are_rejected() {
    let svc = consumer_service();
    let c = svc.consumer().unwrap();
    let a = c.prepare(&td(&[(action(), &[], "a")])).unwrap();
    let b = c.prepare(&td(&[(action(), &[], "b")])).unwrap();
    let path = |p: &preparation::PreparedConsumer| {
        p.selected
            .methods
            .values()
            .next()
            .unwrap()
            .primary
            .path
            .clone()
    };
    let reply = Reply {
        response: path(&a).response(None).unwrap(),
        value: None,
    };
    assert!(
        path(&b)
            .validate_reply(data::Payload::Acknowledgement, &reply)
            .is_err()
    );
    let error = path(&a).decode_reply(Some(42), Ok(None)).err().unwrap();
    assert_eq!(error.cause, Failure::InvalidData);
    assert!(error.response.is_none());
}

// A test listener holds one concrete reservation per mount. Captured ingress
// may outlive that reservation, just like a request waiting for its body.
#[derive(Default)]
struct Listener {
    captured: Mutex<Vec<Arc<Ingress>>>,
    reservations: AtomicUsize,
    handler_calls: AtomicUsize,
}
struct Publisher(Arc<Listener>);
impl ServerBinding for Publisher {
    fn reusable(&self) -> bool {
        true
    }
    fn qualify(
        self: Arc<Self>,
        path: &PreparedForm,
        offer: &Offer,
    ) -> Result<Option<Arc<dyn ServerMethod>>> {
        if path.form().href() == "unsupported"
            || (offer.answers.continues() && path.key().op != InvokeAction)
        {
            return Ok(None);
        }
        Ok(Some(Arc::new(Route(self.0.clone()))))
    }
}
impl Resolver for Listener {
    fn connects(&self, _: &PreparedForm, _: &PreparedForm) -> bool {
        true
    }
}
struct Route(Arc<Listener>);
impl ServerMethod for Route {
    fn answers(&self) -> Answers {
        Answers::Either
    }
    fn resolver(&self) -> Option<Arc<dyn Resolver>> {
        Some(self.0.clone())
    }
    fn mount(&self, ingress: Ingress) -> BoxFuture<'_, Result<Box<dyn Mount>>> {
        Box::pin(async move {
            assert_eq!(ingress.check_admission(), Err(Failure::Retired));
            if ingress.path().form().href() == "conflict" {
                return Err(Failure::Conflict);
            }
            let pending = ingress.path().form().href() == "pending";
            self.0.captured.lock().unwrap().push(Arc::new(ingress));
            self.0.reservations.fetch_add(1, SeqCst);
            let mount = Box::new(Reservation(self.0.clone()));
            if pending {
                yield_once().await;
            }
            Ok(mount as Box<dyn Mount>)
        })
    }
}
struct Reservation(Arc<Listener>);
impl Mount for Reservation {}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.0.reservations.fetch_sub(1, SeqCst);
    }
}

struct BehaviorProbe;
impl Behavior for BehaviorProbe {
    fn answers(&self, path: &PreparedForm) -> Option<Answers> {
        Some(match path.key().op {
            InvokeAction => Answers::Either,
            op if op.subscription() => Answers::Continue,
            _ => Answers::Finish,
        })
    }
    fn source(&self, _: &Scope) -> Option<Vec<Name>> {
        Some(vec![])
    }
    fn handle<'a>(
        &'a self,
        _: &'a Peer,
        path: &'a PreparedForm,
        _: &'a Request,
        _: Options,
    ) -> BoxFuture<'a, Result<Handled>> {
        Box::pin(async move {
            yield_once().await;
            Ok(Handled::Finished(Reply {
                response: path.response(None)?,
                value: None,
            }))
        })
    }
}
struct Return;
impl ReturnPath for Return {
    fn deliver(self: Box<Self>, _: Origin, _: Answer) -> BoxFuture<'static, Outcome<()>> {
        Box::pin(async { Ok(()) })
    }
}
impl Job for Listener {
    fn query<'a>(
        &'a self,
        _: &'a Peer,
        path: &'a PreparedForm,
        options: Options,
    ) -> BoxFuture<'a, Result<QueryResult>> {
        assert!(options.variables["id"] == text("detail"));
        assert!(options.deadline > Instant::now());
        self.handler_calls.fetch_add(1, SeqCst);
        Box::pin(async move {
            Ok(QueryResult {
                reply: Reply {
                    response: path.response(Some(0))?,
                    value: None,
                },
                status: None,
            })
        })
    }
    fn cancel<'a>(
        &'a self,
        caller: &'a Peer,
        _: &'a PreparedForm,
        _: Options,
    ) -> BoxFuture<'a, Result<Reply>> {
        self.handler_calls.fetch_add(1, SeqCst);
        assert!(matches!(caller,Peer::Authenticated{subject,..} if subject.as_ref()=="tenant"));
        Box::pin(async { Err(Failure::Denied) })
    }
}

#[test]
fn producer_requires_every_form_and_rolls_back_partial_mounts() {
    let listener = Arc::new(Listener::default());
    let svc = Builder::new(vec![])
        .server(Publisher(listener.clone()))
        .build();
    let p = svc.producer().unwrap();
    let both = |other: &str| td(&[(action(), &[], "first"), (action(), &[], other)]);
    assert!(matches!(
        p.prepare(&both("unsupported"), Arc::new(BehaviorProbe)),
        Err(Failure::Unsupported)
    ));
    assert!(matches!(
        p.prepare(
            &td(&[(event(), &[SubscribeEvent], "terminal")]),
            Arc::new(BehaviorProbe)
        ),
        Err(Failure::Unsupported)
    ));
    assert!(matches!(
        ready(p.expose(both("conflict"), Arc::new(BehaviorProbe))),
        Err(Failure::Conflict)
    ));
    assert_eq!(listener.reservations.load(SeqCst), 0);
    {
        let mut exposing = std::pin::pin!(p.expose(both("pending"), Arc::new(BehaviorProbe)));
        assert!(poll(exposing.as_mut()).is_pending());
        assert_eq!(listener.reservations.load(SeqCst), 2);
    }
    assert_eq!(listener.reservations.load(SeqCst), 0);
}

#[test]
fn reject_wrong_control_before_handler_and_pass_current_peer() {
    let listener = Arc::new(Listener::default());
    let svc = Builder::new(vec![])
        .server(Publisher(listener.clone()))
        .build();
    let td = td(&[
        (action(), &[], "invoke"),
        (action(), &[QueryAction], "query/{id}"),
        (action(), &[CancelAction], "cancel"),
    ]);
    let _exposed = ready(svc.producer().unwrap().expose(td, Arc::new(BehaviorProbe))).unwrap();
    let route = |op| {
        listener
            .captured
            .lock()
            .unwrap()
            .iter()
            .find(|r| r.path().key().op == op)
            .unwrap()
            .clone()
    };
    for op in [QueryAction, CancelAction] {
        let outcome = ready(route(op).dispatch(
            peer(),
            Incoming::Cancel(listener.clone()),
            options(),
            Box::new(Return),
        ));
        if op == QueryAction {
            assert!(matches!(
                outcome,
                Err(DispatchError::Rejected(Failure::InvalidData))
            ));
            assert_eq!(listener.handler_calls.load(SeqCst), 0);
        } else {
            assert!(matches!(
                outcome,
                Err(DispatchError::Handler(Failure::Denied))
            ));
            assert_eq!(listener.handler_calls.load(SeqCst), 1);
        }
    }

    let mut args = options();
    args.variables.insert("id".into(), text("detail"));
    assert!(
        ready(route(QueryAction).dispatch(
            peer(),
            Incoming::Query(listener.clone()),
            args,
            Box::new(Return)
        ))
        .is_ok()
    );
    assert_eq!(listener.handler_calls.load(SeqCst), 2);
}

#[test]
fn withdrawal_during_handler_withholds_reply_without_retargeting() {
    let listener = Arc::new(Listener::default());
    let svc = Builder::new(vec![])
        .server(Publisher(listener.clone()))
        .build();
    let p = svc.producer().unwrap();
    let prepared = p
        .prepare(&td(&[(action(), &[], "invoke")]), Arc::new(BehaviorProbe))
        .unwrap();
    let mount = || ready(p.expose_prepared(&prepared)).unwrap();
    let a = mount();
    let original = listener.captured.lock().unwrap()[0].clone();
    let mut dispatch = std::pin::pin!(original.dispatch(
        peer(),
        Incoming::Start(Request::Invoke {
            action: "x".into(),
            input: None
        }),
        options(),
        Box::new(Return)
    ));
    assert!(poll(dispatch.as_mut()).is_pending());
    a.withdraw();
    let _replacement = mount();
    assert!(original.origin() != listener.captured.lock().unwrap()[1].origin());
    assert!(matches!(
        ready(dispatch),
        Err(DispatchError::Withheld {
            cause: Failure::Retired,
            ..
        })
    ));
}

struct Board;
impl provisioning::Translator for Board {
    type Code = Operation;
    fn translate(&self, input: provisioning::Input<'_>) -> Result<Option<Operation>> {
        Ok((input.path.form().href() != "unsupported").then_some(input.path.key().op))
    }
    fn answers(&self, op: &Operation) -> Answers {
        if op.subscription() {
            Answers::Continue
        } else {
            Answers::Finish
        }
    }
    fn connects(&self, start: &Operation, control: &Operation) -> bool {
        start.controls().contains(control)
    }
}

#[test]
fn provisioning_counts_declined_alternatives_and_default_controls() {
    let td = td(&[(event(), &[], "unsupported"), (event(), &[], "events")]);
    let fixed = td.fixed();
    let code = provisioning::prepare(&fixed, Role::Consumer, &Board, 100).unwrap();
    assert_eq!(code.plan().declarations.len(), 4);
    assert_eq!(code.plan().routes.len(), 2);
    assert!(matches!(
        provisioning::prepare(&fixed, Role::Producer, &Board, 100),
        Err(Failure::Unsupported)
    ));
    let mut plan = code.plan();
    code.verify(&fixed, Role::Consumer, &plan).unwrap();
    // Removing a declined Form from the declarations escapes route-only checks.
    plan.declarations = &plan.declarations[1..];
    plan.qualify(Role::Consumer, |_| Ok(()), |_, _| true)
        .unwrap();
    assert_eq!(
        code.verify(&fixed, Role::Consumer, &plan),
        Err(Failure::InvalidDescription)
    );
    let mut plan = code.plan();
    plan.routes = &plan.routes[..1];
    assert!(
        plan.qualify(Role::Consumer, |_| Ok(()), |_, _| true)
            .is_err()
    );
}

#[test]
fn settlement_after_revoke_cannot_restart_stop() {
    let service = consumer_service();
    let mut thing = service
        .consumer()
        .unwrap()
        .consume(td(&[(event(), &[], "e")]))
        .unwrap();
    let mut receiver = events(&thing);
    {
        let mut stop = std::pin::pin!(receiver.stop(None, options()));
        assert!(poll(stop.as_mut()).is_pending());
    }
    thing.revoke();
    assert_eq!(
        ready(receiver.stop(None, options())).err().unwrap().cause,
        Failure::Retired
    );
    assert_eq!(ready(receiver.settle()).unwrap(), Termination::Confirmed);
    assert_eq!(ready(receiver.settle()).unwrap(), Termination::Confirmed);
}

struct Partial;
impl data::Body for Partial {
    fn read<'a>(&'a mut self, into: &'a mut [u8]) -> BoxFuture<'a, Result<data::Chunk>> {
        Box::pin(async move {
            into[0] = 7;
            yield_once().await;
            Ok(data::Chunk::Bytes(1))
        })
    }
}
#[test]
fn interrupted_buffer_write_leaves_provisional_data_and_response_evidence() {
    let service = consumer_service();
    let thing = service
        .consumer()
        .unwrap()
        .consume(td(&[(property(), &[ReadProperty], "read")]))
        .unwrap();
    let mut stream = ready(thing.open("x".into(), options())).unwrap();
    let mut bytes = [0; 4];
    {
        let mut read = std::pin::pin!(stream.read(&mut bytes));
        assert!(poll(read.as_mut()).is_pending());
    }
    assert_eq!(bytes[0], 7);
    assert_eq!(
        stream.validation(),
        data::Validation::Failed(Failure::Cancelled)
    );
    let error = ready(stream.read(&mut bytes)).err().unwrap();
    assert_eq!(error.response.unwrap().form().href(), "read");
}

struct ManagedProbe(Arc<AtomicUsize>);
impl runtime::Managed for ManagedProbe {
    fn start(&mut self, b: Builder) -> BoxFuture<'_, Result<Builder>> {
        Box::pin(async move {
            yield_once().await;
            Ok(b)
        })
    }
    fn close(&self) {
        assert_eq!(self.0.fetch_add(1, SeqCst), 0);
    }
    fn join(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if self.0.fetch_add(1, SeqCst) == 1 {
                yield_once().await;
            }
            Ok(())
        })
    }
}
#[test]
fn interrupted_start_and_interrupted_rollback_keep_one_cleanup_owner() {
    let count = Arc::new(AtomicUsize::new(0));
    let mut startup = Builder::new(vec![]).supervise(vec![Box::new(ManagedProbe(count.clone()))]);
    {
        let mut start = std::pin::pin!(startup.start());
        assert!(poll(start.as_mut()).is_pending());
    }
    {
        let mut rollback = std::pin::pin!(startup.rollback());
        assert!(poll(rollback.as_mut()).is_pending());
    }
    ready(startup.rollback()).unwrap();
    drop(startup);
    assert_eq!(count.load(SeqCst), 3);
}

#[test]
fn completing_a_partial_form_preserves_alternatives_and_scope() {
    fn array(addr: &str) -> Value {
        Value::Array(vec![Value::Object(Map::from([(
            "href".into(),
            text(addr),
        )]))])
    }
    let partial = Value::Object(Map::from([("profile:topic".into(), text("a"))]));
    let named = |forms| {
        Value::Object(Map::from([(
            "x".into(),
            Value::Object(Map::from([("forms".into(), forms)])),
        )]))
    };
    let mut draft = Draft {
        root: Map::from([
            ("forms".into(), array("root")),
            ("properties".into(), named(Value::Array(vec![partial]))),
            ("events".into(), named(array("event"))),
        ]),
        inherited: None,
    };
    let forms = draft.forms_mut(property()).unwrap();
    let Value::Object(first) = &mut forms[0] else {
        panic!()
    };
    first.insert("href".into(), text("property"));
    forms.push(Value::Object(Map::from([(
        "href".into(),
        text("alternative"),
    )])));
    assert!(first_term(&forms[0], "profile:topic") == &text("a"));
    assert!(first_term(&draft.forms_mut(Scope::Thing).unwrap()[0], "href") == &text("root"));
    assert!(first_term(&draft.forms_mut(event()).unwrap()[0], "href") == &text("event"));
    assert!(draft.forms_mut(action()).is_err());
    fn first_term<'a>(v: &'a Value, name: &str) -> &'a Value {
        let Value::Object(o) = v else { panic!() };
        &o[name]
    }
}

#[test]
fn borrowed_interaction_rejects_a_property_responder_and_double_reply() {
    use crate::{Outcome, scoped as device};
    struct Work(Operation, bool);
    impl device::Exchange for Work {
        fn poll(&mut self, _: &mut Context<'_>) -> Poll<device::Report> {
            if !std::mem::replace(&mut self.1, true) {
                return Poll::Ready(device::Report {
                    attempt: device::Attempt {
                        op: self.0,
                        serial: 0,
                    },
                    outcome: Ok(device::Update::Subscribed {
                        response: None,
                        bytes: 0,
                    }),
                });
            }
            Poll::Ready(device::Report {
                attempt: device::Attempt {
                    op: self.0,
                    serial: 0,
                },
                outcome: Ok(device::Update::Notification {
                    member: 0,
                    bytes: 0,
                    reply_available: true,
                }),
            })
        }
        fn output(&self) -> &[u8] {
            &[]
        }
        fn termination(&self) -> Option<Termination> {
            Some(Termination::Receiving)
        }
        fn respond(&mut self, _: &[u8]) -> Outcome<()> {
            Ok(())
        }
    }
    struct Client;
    impl device::Client for Client {
        type Code = Operation;
        type Peer = ();
        type Work<'a> = Work;
        fn supports(&self, _: &(), _: &crate::plan::Route<'_, Operation>) -> Result<()> {
            Ok(())
        }
        fn connects(&self, _: &(), _: &Operation, _: &Operation) -> bool {
            true
        }
        fn control(
            &self,
            _: &mut Work,
            _: device::Attempt,
            _: &crate::plan::Route<Operation>,
            _: &[u8],
        ) -> Outcome<()> {
            Ok(())
        }
        fn start<'a>(
            &'a self,
            _: &'a (),
            op: &'a crate::plan::Route<'a, Operation>,
            _: device::Buffers<'a>,
        ) -> Outcome<Self::Work<'a>> {
            Ok(Work(op.code, false))
        }
    }
    let td = td(&[
        (property(), &[ObserveProperty], "obs"),
        (event(), &[SubscribeEvent], "event"),
    ]);
    let fixed = td.fixed();
    let compiled = provisioning::prepare(&fixed, Role::Consumer, &Board, 100).unwrap();
    let instance = device::ConsumedThing::install(compiled.plan(), &Client, ()).unwrap();
    for op in [ObserveProperty, SubscribeEvent] {
        let buffers = device::Buffers {
            input: &[],
            output: &mut [],
            scratch: &mut [],
        };
        let mut pending = instance.begin(Some("x"), op, buffers).unwrap();
        assert!(matches!(
            pending.poll(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(device::Report {
                outcome: Ok(device::Update::Subscribed { .. }),
                ..
            })
        ));
        let update = pending.poll(&mut Context::from_waker(Waker::noop()));
        if op == ObserveProperty {
            assert!(matches!(
                update,
                Poll::Ready(device::Report {
                    outcome: Err(_),
                    ..
                })
            ));
        } else {
            assert!(matches!(
                update,
                Poll::Ready(device::Report { outcome: Ok(_), .. })
            ));
            assert!(matches!(
                pending.poll(&mut Context::from_waker(Waker::noop())),
                Poll::Ready(device::Report {
                    outcome: Err(crate::Error {
                        cause: Failure::Conflict,
                        ..
                    }),
                    ..
                })
            ));
            pending.respond(&[]).unwrap();
        }
        assert!(pending.respond(&[]).is_err());
    }
}

#[test]
fn selection_exhaustion_is_distinct_and_reports_one_obligation() {
    let diagnostics = Arc::new(Mutex::new(vec![]));
    let record = diagnostics.clone();
    let svc = Builder::new(vec![])
        .selection_limit(3)
        .on_refusal(move |r| record.lock().unwrap().push(r))
        .client(Client(false, |_: &Family<'_>| Ok(false)))
        .server(Publisher(Arc::default()))
        .build();
    let thing = td(&[
        (action(), &[], "start"),
        (action(), &[QueryAction], "q"),
        (action(), &[CancelAction], "c"),
    ]);
    assert!(matches!(
        svc.consumer().unwrap().prepare(&thing),
        Err(Failure::Capacity)
    ));
    assert!(matches!(
        svc.producer()
            .unwrap()
            .prepare(&thing, Arc::new(BehaviorProbe)),
        Err(Failure::Capacity)
    ));
    let failures = diagnostics.lock().unwrap();
    assert_eq!(failures.len(), 2);
    assert!(failures.iter().all(|r| r.cause == Failure::Capacity));
    assert_eq!(failures[0].operation, InvokeAction);
    assert_eq!(failures[1].form, 1);
}

#[test]
fn reachable_body_credentials_are_declined_before_ordinary_validation() {
    let mut td = td(&[(action(), &[], "protected"), (action(), &[], "header")]);
    let info = Arc::get_mut(&mut td.0).unwrap();
    let s = Arc::get_mut(&mut info.structure).unwrap();
    let SecurityScheme::Scheme { parameters, .. } = s.security_definitions.get_mut("key").unwrap()
    else {
        panic!()
    };
    parameters.insert("in".into(), text("body"));
    parameters.insert("name".into(), text("/key"));
    // Under the protected alternative the wire mapper would insert /key.
    // The other Form uses a header and requires only the ordinary command.
    let mut object = string();
    object.terms = Map::from([
        ("type".into(), text("object")),
        ("required".into(), Value::Array(vec![text("command")])),
    ]);
    object.properties.insert("command".into(), string());
    let AffordanceKind::Action { input, .. } = &mut s.actions.get_mut("x").unwrap().kind else {
        panic!()
    };
    *input = Some(Arc::new(object));
    s.forms[1].declared_security = Some(vec!["user".into()]);
    let svc = Builder::new(vec![])
        .client(Client(true, |f: &Family<'_>| {
            assert_eq!(f.start.form().href(), "header");
            Ok(true)
        }))
        .server(Publisher(Arc::default()))
        .build();
    let thing = svc.consumer().unwrap().consume(td.clone()).unwrap();
    assert_eq!(
        thing
            .selected(&Key::named(InvokeAction, "x".into()))
            .unwrap()
            .form()
            .href(),
        "header"
    );
    let attempt = |fields| {
        ready(thing.execute(
            Request::Invoke {
                action: "x".into(),
                input: Some(Value::Object(fields)),
            },
            options(),
        ))
    };
    let mut fields = Map::from([("command".into(), text("on"))]);
    assert!(attempt(fields.clone()).is_ok());
    fields.insert("key".into(), text("collision"));
    assert_eq!(attempt(fields).err().unwrap().dispatch, Dispatch::Excluded);
    assert!(matches!(
        svc.producer()
            .unwrap()
            .prepare(&td, Arc::new(BehaviorProbe)),
        Err(Failure::Unsupported)
    ));
}

#[test]
fn primary_queries_need_status_and_only_completed_jobs_have_final_output() {
    let api = consumer_service();
    let t = api
        .consumer()
        .unwrap()
        .consume(td(&[
            (action(), &[], "invoke"),
            (action(), &[QueryAction], "q"),
        ]))
        .unwrap();
    let path = &t
        .selected(&Key::named(QueryAction, "x".into()))
        .unwrap()
        .path;
    let reply = Reply {
        response: path.response(None).unwrap(),
        value: None,
    };
    assert!(
        path.validate_reply(data::Payload::Query(None), &reply)
            .is_err()
    );
    let mut status = Status {
        state: ActionState::Running,
        output: Some(text("early")),
    };
    assert!(
        path.validate_reply(data::Payload::Query(Some(&status)), &reply)
            .is_err()
    );
    status.output = None;
    assert!(
        path.validate_reply(data::Payload::Query(Some(&status)), &reply)
            .is_ok()
    );
    let negative = Reply {
        response: path.response(Some(0)).unwrap(),
        value: None,
    };
    assert!(
        path.validate_reply(data::Payload::Query(Some(&status)), &negative)
            .is_err()
    );
    assert!(
        path.validate_reply(data::Payload::Query(None), &negative)
            .is_ok()
    );
}

#[test]
fn directional_projection_preserves_received_extensions_and_rejects_extra_input() {
    let td = reading("test://api", "C", true);
    let AffordanceKind::Property { schema, .. } = &td.properties()["x"].kind else {
        panic!()
    };
    let value = Value::Object(Map::from([
        ("reading".into(), text("21")),
        ("private".into(), text("secret")),
    ]));
    assert!(schema.check(data::Direction::FromThing, &value).is_ok());
    assert_eq!(
        schema.check(data::Direction::ToThing, &value),
        Err(Failure::InvalidData)
    );
}

#[test]
fn shutdown_polls_the_shared_driver_and_never_rejoins_completed_services() {
    struct Managed {
        driver: bool,
        driven: Arc<AtomicBool>,
        failed: bool,
    }
    impl runtime::Managed for Managed {
        fn start(&mut self, b: Builder) -> BoxFuture<'_, Result<Builder>> {
            Box::pin(async { Ok(b) })
        }
        fn close(&self) {}
        fn join(&mut self) -> BoxFuture<'_, Result<()>> {
            Box::pin(async move {
                if self.driver {
                    assert!(!self.driven.swap(true, SeqCst));
                } else {
                    if !self.driven.load(SeqCst) {
                        yield_once().await;
                    }
                    assert!(self.driven.load(SeqCst));
                    if !std::mem::replace(&mut self.failed, true) {
                        return Err(Failure::Cleanup);
                    }
                }
                Ok(())
            })
        }
    }
    let driven = Arc::new(AtomicBool::new(false));
    let service = |driver| {
        Box::new(Managed {
            driver,
            driven: driven.clone(),
            failed: false,
        }) as Box<dyn runtime::Managed>
    };
    let mut startup = Builder::new(vec![]).supervise(vec![service(true), service(false)]);
    let mut server = ready(startup.start()).ok().unwrap();
    {
        let mut joining = std::pin::pin!(server.shutdown());
        assert!(poll(joining.as_mut()).is_pending());
        assert!(driven.load(SeqCst));
    }
    assert_eq!(ready(server.shutdown()), Err(Failure::Cleanup));
    ready(server.shutdown()).unwrap();
}

#[test]
fn invalid_additional_acknowledgement_preserves_only_independent_live_control() {
    struct Adapter;
    struct JobControl;
    impl ActionControl for JobControl {
        fn query(&self, _: Exchange) -> BoxFuture<'_, Outcome<QueryResult>> {
            unreachable!()
        }
        fn cancel(&self, _: Exchange) -> BoxFuture<'_, Outcome<Reply>> {
            unreachable!()
        }
    }
    impl ClientBinding for Adapter {
        fn qualify(self: Arc<Self>, _: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>> {
            Ok(Some(self))
        }
    }
    impl ClientMethod for Adapter {
        fn start<'a>(&'a self, c: Exchange, _: &'a Request) -> BoxFuture<'a, Outcome<Started>> {
            Box::pin(async move {
                c.admit().map_err(Error::before)?;
                let reply = Reply {
                    response: c.path().response(Some(0)).unwrap(),
                    value: Some(Value::Bool(false)),
                };
                let control = if c.path().form().href() == "dependent" {
                    Control::WithAcknowledgement(Box::new(JobControl))
                } else {
                    Control::Independent(Box::new(JobControl))
                };
                yield_once().await;
                Ok(Started::Accepted {
                    acknowledgement: Ok(reply),
                    control: Some(control),
                })
            })
        }
    }
    let service = Builder::new(vec![]).client(Adapter).build();
    for kind in ["independent", "dependent", "retired"] {
        let mut td = td(&[(action(), &[], kind), (action(), &[QueryAction], "query")]);
        let structure = Arc::get_mut(&mut Arc::get_mut(&mut td.0).unwrap().structure).unwrap();
        structure.schemas.insert("ack".into(), string());
        let alt = &mut structure.forms[0].additional[0];
        alt.success = true;
        alt.schema = Some("ack".into());
        let mut thing = service.consumer().unwrap().consume(td).unwrap();
        let retire = thing.revoker();
        let mut submitted = std::pin::pin!(thing.execute(
            Request::Invoke {
                action: "x".into(),
                input: None
            },
            options()
        ));
        assert!(poll(submitted.as_mut()).is_pending());
        if kind == "retired" {
            retire.revoke();
        }
        let outcome = ready(submitted);
        let error = match kind {
            "independent" => {
                let Ok(Response::Recovery { failure, .. }) = outcome else {
                    panic!()
                };
                failure
            }
            _ => outcome.err().unwrap(),
        };
        assert_eq!(
            error.cause,
            if kind == "retired" {
                Failure::Retired
            } else {
                Failure::InvalidData
            }
        );
        assert_eq!(
            error.response.unwrap().branch(),
            Branch::Additional {
                index: 0,
                success: true
            }
        );
    }
}

#[test]
fn emitted_consumer_search_qualifies_controls_together_and_obeys_the_budget() {
    struct Joint;
    impl provisioning::Translator for Joint {
        type Code = Operation;
        fn translate(&self, input: provisioning::Input<'_>) -> Result<Option<Operation>> {
            let f = input.family.unwrap();
            let [q, c] = f.controls else { panic!() };
            if q.form().href() == "unused" {
                return Err(Failure::Denied);
            }
            Ok((q.form().href() == "q2" && c.form().href() == "c").then_some(input.path.key().op))
        }
        fn answers(&self, op: &Operation) -> Answers {
            if *op == InvokeAction {
                Answers::Continue
            } else {
                Answers::Finish
            }
        }
        fn connects(&self, start: &Operation, control: &Operation) -> bool {
            start.controls().contains(control)
        }
    }
    let target = td(&[
        (action(), &[], "start"),
        (action(), &[QueryAction], "q1"),
        (action(), &[QueryAction], "q2"),
        (action(), &[CancelAction], "c"),
        (action(), &[QueryAction], "unused"),
    ])
    .fixed();
    assert!(matches!(
        provisioning::prepare(&target, Role::Consumer, &Joint, 1),
        Err(Failure::Capacity)
    ));
    let compiled = provisioning::prepare(&target, Role::Consumer, &Joint, 100).unwrap();
    let plan = compiled.plan();
    assert_eq!(plan.declarations.len(), 5);
    assert!(plan.routes.iter().map(|r| r.declaration.form).eq([0, 2, 3]));
}

#[test]
fn a_foreign_error_cannot_supply_a_response_to_a_new_attachment() {
    struct Misdirected(ResponseId);
    impl ClientBinding for Misdirected {
        fn qualify(self: Arc<Self>, _: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>> {
            Ok(Some(self))
        }
    }
    impl ClientMethod for Misdirected {
        fn start<'a>(&'a self, _: Exchange, _: &'a Request) -> BoxFuture<'a, Outcome<Started>> {
            Box::pin(async { Err(self.0.failed(Failure::Transport)) })
        }
    }
    let old = consumer_service();
    let previous = old
        .consumer()
        .unwrap()
        .consume(td(&[(action(), &[], "a")]))
        .unwrap();
    let id = previous
        .selected(&Key::named(InvokeAction, "x".into()))
        .unwrap()
        .path
        .response(None)
        .unwrap();
    let current = Builder::new(vec![]).client(Misdirected(id)).build();
    let other = current
        .consumer()
        .unwrap()
        .consume(td(&[(action(), &[], "a")]))
        .unwrap();
    let error = invoke(&other).err().unwrap();
    assert_eq!(
        (error.dispatch, error.cause),
        (Dispatch::Accepted, Failure::InvalidData)
    );
    assert!(error.response.is_none());
}

#[test]
fn synchronous_only_origin_cannot_supply_a_continuing_control_tuple() {
    let mut description = td(&[
        (action(), &[InvokeAction], "start"),
        (action(), &[QueryAction], "status"),
    ]);
    let individual = Arc::get_mut(&mut description.0).unwrap();
    let structure = Arc::get_mut(&mut individual.structure).unwrap();
    let AffordanceKind::Action { synchronous, .. } =
        &mut structure.actions.get_mut("x").unwrap().kind
    else {
        panic!()
    };
    *synchronous = Some(true);
    let svc = Builder::new(vec![])
        .client(Client(true, |_: &Family<'_>| panic!("unrealizable family")))
        .build();
    assert!(matches!(
        svc.consumer().unwrap().prepare(&description),
        Err(Failure::Unsupported)
    ));
    assert!(matches!(
        provisioning::prepare(&description.fixed(), Role::Consumer, &Board, 100),
        Err(Failure::Unsupported)
    ));
}
