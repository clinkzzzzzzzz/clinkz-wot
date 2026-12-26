//! In-process test transport. One trusted anonymous peer, no wire protection.
//! The fixture maps Thing id and the shadowing Property id to the same meter.
use super::*;
use description::fixtures::{event, reading};
use std::collections::VecDeque;

#[derive(Default)]
struct Hub {
    routes: Mutex<Vec<Arc<Ingress>>>,
    watches: Mutex<Vec<Watch>>,
}
struct Watch {
    origin: Origin,
    key: Key,
    meter: Value,
    queue: Arc<Queue>,
}
#[derive(Default)]
struct Queue {
    closed: AtomicBool,
    items: Mutex<VecDeque<Delivery>>,
}
struct Port(Arc<Hub>);
impl Hub {
    fn route(&self, key: &Key) -> Arc<Ingress> {
        self.routes
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|i| i.path().key() == key)
            .unwrap()
            .clone()
    }
}
impl Resolver for Hub {
    fn connects(&self, _: &PreparedForm, _: &PreparedForm) -> bool {
        true
    }
}
impl ServerBinding for Port {
    fn qualify(
        self: Arc<Self>,
        path: &PreparedForm,
        offer: &Offer,
    ) -> Result<Option<Arc<dyn ServerMethod>>> {
        if path.key().op.subscription() {
            let Some(names) = offer.sources.get("x") else {
                return Ok(None);
            };
            if offer.sources.len() != 1 || names.as_slice() != [Name::from("id")] {
                return Ok(None);
            }
        }
        Ok(Some(self))
    }
}
impl ServerMethod for Port {
    fn answers(&self) -> Answers {
        Answers::Either
    }
    fn resolver(&self) -> Option<Arc<dyn Resolver>> {
        Some(self.0.clone())
    }
    fn mount(&self, i: Ingress) -> BoxFuture<'_, Result<Box<dyn Mount>>> {
        self.0.routes.lock().unwrap().push(Arc::new(i));
        Box::pin(async { Ok(Box::new(Port(self.0.clone())) as Box<dyn Mount>) })
    }
}
impl Mount for Port {
    fn publish(&self, p: Publication) -> Outcome<()> {
        let occurrence = p.occurrence();
        for watch in self.0.watches.lock().unwrap().iter() {
            if watch.key == *p.path().key()
                && watch.origin == p.origin()
                && watch.meter == occurrence.resource["id"]
                && !watch.queue.closed.load(SeqCst)
            {
                p.admit().map_err(Error::before)?;
                let respond = (watch.key.op == SubscribeEvent)
                    .then(|| Box::new(Back(p.clone())) as Box<dyn Respond>);
                watch.queue.items.lock().unwrap().push_back(Delivery {
                    peer: peer(),
                    occurrence: occurrence.clone(),
                    respond,
                });
            }
        }
        Ok(())
    }
}
struct Back(Publication);
impl Respond for Back {
    fn send(self: Box<Self>, data: Value) -> BoxFuture<'static, Outcome<()>> {
        Box::pin(async move {
            self.0.received(&peer(), Ok(data));
            Ok(())
        })
    }
}
#[derive(Default)]
struct Sink(Mutex<Vec<Outcome<Value>>>);
impl Responses for Sink {
    fn received(&self, _: &Peer, response: Outcome<Value>) {
        self.0.lock().unwrap().push(response);
    }
}

#[derive(Default)]
struct Plant {
    stops: Arc<Mutex<Vec<Value>>>,
    writes: Mutex<Vec<Value>>,
}
struct Registration(Arc<Mutex<Vec<Value>>>);
impl Interest for Registration {
    fn stop<'a>(
        &'a self,
        _: &'a Peer,
        path: &'a PreparedForm,
        o: Options,
        _: Option<Value>,
    ) -> BoxFuture<'a, Result<Reply>> {
        Box::pin(async move {
            assert!(o.deadline > Instant::now());
            self.0.lock().unwrap().push(o.variables["id"].clone());
            Ok(Reply {
                response: path.response(None)?,
                value: None,
            })
        })
    }
}
impl Behavior for Plant {
    fn source(&self, _: &Scope) -> Option<Vec<Name>> {
        Some(vec!["id".into()])
    }
    fn answers(&self, path: &PreparedForm) -> Option<Answers> {
        Some(if path.key().op.subscription() {
            Answers::Continue
        } else {
            Answers::Finish
        })
    }
    fn handle<'a>(
        &'a self,
        _: &'a Peer,
        p: &'a PreparedForm,
        r: &'a Request,
        o: Options,
    ) -> BoxFuture<'a, Result<Handled>> {
        Box::pin(async move {
            let ack = Reply {
                response: p.response(None)?,
                value: None,
            };
            if let Request::Write(_, value) = r {
                assert!(*value == v("on"));
                self.writes.lock().unwrap().push(o.variables["id"].clone());
                return Ok(Handled::Finished(ack));
            }
            Ok(Handled::Subscribed {
                acknowledgement: ack,
                interest: Arc::new(Registration(self.stops.clone())),
            })
        })
    }
}

#[derive(Default)]
struct ReturnSlot(Mutex<Option<(Origin, Answer)>>);
struct Capture(Arc<ReturnSlot>);
impl ReturnPath for Capture {
    fn deliver(self: Box<Self>, origin: Origin, answer: Answer) -> BoxFuture<'static, Outcome<()>> {
        Box::pin(async move {
            *self.0.0.lock().unwrap() = Some((origin, answer));
            Ok(())
        })
    }
}
struct Direct(Arc<Hub>);
impl ClientBinding for Direct {
    fn qualify(self: Arc<Self>, f: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>> {
        if !matches!(
            f.start.key().op,
            WriteProperty | ObserveProperty | ObserveAllProperties | SubscribeEvent
        ) {
            return Ok(None);
        }
        Ok(Some(self))
    }
}
fn operands(id: Value) -> Options {
    Options {
        variables: Map::from([("id".into(), id)]),
        ..options()
    }
}
impl ClientMethod for Direct {
    fn input(&self, _: &PreparedForm, _: &str) -> Input {
        Input::Required
    }
    fn start<'a>(&'a self, c: Exchange, r: &'a Request) -> BoxFuture<'a, Outcome<Started>> {
        Box::pin(async move {
            let meter = c.options().variables["id"].clone();
            let request = match r {
                Request::Observe(n) => Request::Observe(n.clone()),
                Request::ObserveAll => Request::ObserveAll,
                Request::Subscribe { event, input } => Request::Subscribe {
                    event: event.clone(),
                    input: input.clone(),
                },
                Request::Write(n, v) => Request::Write(n.clone(), v.clone()),
                _ => return Err(Error::before(Failure::Unsupported)),
            };
            let returned = Arc::<ReturnSlot>::default();
            let route = self.0.route(c.path().key());
            c.admit().map_err(Error::before)?;
            assert!(
                route
                    .dispatch(
                        peer(),
                        Incoming::Start(request),
                        operands(meter.clone()),
                        Box::new(Capture(returned.clone()))
                    )
                    .await
                    .is_ok()
            );
            let (origin, answer) = returned.0.lock().unwrap().take().unwrap();
            let Answer::Start(handled) = answer else {
                panic!()
            };
            let (acknowledgement, interest) = match handled {
                Handled::Finished(reply) => return Ok(Started::Finished(reply)),
                Handled::Subscribed {
                    acknowledgement,
                    interest,
                } => (acknowledgement, interest),
                _ => panic!(),
            };
            let queue = Arc::<Queue>::default();
            self.0.watches.lock().unwrap().push(Watch {
                origin: origin.clone(),
                key: c.path().key().clone(),
                meter: meter.clone(),
                queue: queue.clone(),
            });
            Ok(Started::Subscribed {
                acknowledgement: Some(acknowledgement),
                source: Box::new(LocalSource {
                    hub: self.0.clone(),
                    queue,
                    origin,
                    meter,
                    interest,
                }),
            })
        })
    }
}
struct LocalSource {
    hub: Arc<Hub>,
    queue: Arc<Queue>,
    origin: Origin,
    meter: Value,
    interest: Arc<dyn Interest>,
}
impl Drop for LocalSource {
    fn drop(&mut self) {
        self.hub
            .watches
            .lock()
            .unwrap()
            .retain(|w| !Arc::ptr_eq(&w.queue, &self.queue));
    }
}
impl Source for LocalSource {
    fn termination(&self) -> Termination {
        if self.queue.closed.load(SeqCst) {
            Termination::Detached
        } else {
            Termination::Receiving
        }
    }
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>> {
        Box::pin(async move {
            if self.termination() == Termination::Detached {
                return Ok(None);
            }
            Ok(Some(
                self.queue
                    .items
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("fixture polls only known deliveries"),
            ))
        })
    }
    fn stop(&mut self, c: Exchange, input: Option<Value>) -> BoxFuture<'_, Outcome<Option<Reply>>> {
        Box::pin(async move {
            let route = self.hub.route(c.path().key());
            if route.origin() != self.origin || c.options().variables["id"] != self.meter {
                return Err(Error::before(Failure::Conflict));
            }
            c.admit().map_err(Error::before)?;
            if self.queue.closed.swap(true, SeqCst) {
                return Ok(None);
            }
            let returned = Arc::<ReturnSlot>::default();
            assert!(
                route
                    .dispatch(
                        peer(),
                        Incoming::Stop(self.interest.clone(), input),
                        operands(self.meter.clone()),
                        Box::new(Capture(returned.clone()))
                    )
                    .await
                    .is_ok()
            );
            let (_, Answer::Control(reply)) = returned.0.lock().unwrap().take().unwrap() else {
                panic!()
            };
            Ok(Some(reply))
        })
    }
}

#[test]
fn write_observe_publish_reply_and_stop_keep_the_meter_and_origin() {
    let hub = Arc::<Hub>::default();
    let api = Builder::new(vec![])
        .server(Port(hub.clone()))
        .client(Direct(hub.clone()))
        .build();
    let td = local(&[
        (
            prop(),
            &[WriteProperty, ObserveProperty, UnobserveProperty],
            "test://p/{id}",
        ),
        (
            Scope::Thing,
            &[ObserveAllProperties, UnobserveAllProperties],
            "test://root/{id}",
        ),
        (
            event(),
            &[SubscribeEvent, UnsubscribeEvent],
            "test://e/{id}",
        ),
    ]);
    let plant = Arc::<Plant>::default();
    let exposed = run(api.producer().unwrap().expose(td.clone(), plant.clone())).unwrap();
    let t = api.consumer().unwrap().consume(td).unwrap();
    assert_eq!(
        run(t.write("x".into(), v("on"), options()))
            .err()
            .unwrap()
            .dispatch,
        wot::Dispatch::Excluded
    );
    run(t.write("x".into(), v("on"), operands(v("17")))).unwrap();
    assert!(plant.writes.lock().unwrap().as_slice() == [v("17")]);
    let watch = |r, id| match run(t.execute(r, operands(v(id)))).unwrap() {
        consumer::Response::Subscribed { subscription, .. } => subscription,
        _ => panic!(),
    };
    let mut a = watch(Request::Observe("x".into()), "17");
    let mut b = watch(Request::Observe("x".into()), "18");
    let mut root = watch(Request::ObserveAll, "17");
    let mut events = watch(
        Request::Subscribe {
            event: "x".into(),
            input: None,
        },
        "17",
    );
    drop(t);
    assert!(a.stop_path().unwrap().inputs()["id"].scope == prop());
    assert!(root.start().inputs()["id"].scope == Scope::Thing);
    assert!(matches!(
        exposed.property_changed("x".into(), v("on")),
        Err(Failure::InvalidData)
    ));
    let emit = |id, is_event: bool, sink: Option<Arc<dyn Responses>>| {
        let paths = exposed
            .publish(
                is_event,
                Occurrence {
                    member: "x".into(),
                    resource: operands(v(id)).variables,
                    data: (!is_event).then(|| v("on")),
                },
                sink,
            )
            .unwrap();
        assert!(paths.iter().all(|r| r.queued.is_ok()));
        assert_eq!(paths.len(), if is_event { 1 } else { 2 });
    };
    emit("17", false, None);
    emit("18", false, None);
    for (s, id) in [(&mut a, "17"), (&mut b, "18"), (&mut root, "17")] {
        let item = run(s.next()).unwrap().unwrap();
        assert!(item.occurrence.resource["id"] == v(id) && item.occurrence.data == Some(v("on")));
    }
    assert!(
        hub.watches
            .lock()
            .unwrap()
            .iter()
            .all(|w| w.queue.items.lock().unwrap().is_empty())
    );
    assert_eq!(
        run(a.stop(None, operands(v("18")))).err().unwrap().cause,
        Failure::Conflict
    );
    run(a.stop(None, operands(v("17")))).unwrap();
    assert!(plant.stops.lock().unwrap().as_slice() == [v("17")]);
    let first = Arc::<Sink>::default();
    let second = Arc::<Sink>::default();
    emit("17", true, Some(first.clone()));
    let late = run(events.next()).unwrap().unwrap().reply.unwrap();
    emit("17", true, Some(second.clone()));
    let next = run(events.next()).unwrap().unwrap().reply.unwrap();
    run(late.send(v("first"))).unwrap();
    assert!(first.0.lock().unwrap()[0].as_ref().unwrap() == &v("first"));
    assert!(second.0.lock().unwrap().is_empty());
    exposed.withdraw();
    run(next.send(v("second"))).unwrap();
    assert_eq!(
        second.0.lock().unwrap()[0].as_ref().err().unwrap().cause,
        Failure::Retired
    );
}

struct Upstream;
impl ClientBinding for Upstream {
    fn qualify(self: Arc<Self>, _: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>> {
        Ok(Some(self))
    }
}
impl ClientMethod for Upstream {
    fn start<'a>(&'a self, call: Exchange, _: &'a Request) -> BoxFuture<'a, Outcome<Started>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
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
            Ok(Started::Finished(Reply {
                response: call.path().response(None).unwrap(),
                value: Some(Value::Object(Map::from([
                    ("reading".into(), v("21")),
                    ("private".into(), v("sensitive")),
                ]))),
            }))
        })
    }
}
#[test]
fn gateway_checks_units_projects_one_field_and_withholds_after_withdrawal() {
    let hub = Arc::<Hub>::default();
    let svc = Builder::new(vec![])
        .client(Upstream)
        .server(Port(hub.clone()))
        .build();
    let upstream = svc
        .consumer()
        .unwrap()
        .consume(reading("test://up", "C", true))
        .unwrap();
    let app = Arc::new(application::Gateway {
        upstream: Arc::new(upstream),
        may_read: |_, _| true,
        observe_upstream: |r| assert!(r.is_ok()),
        exports: Map::from([(
            "x".into(),
            application::Export {
                upstream: "x".into(),
                field: Some("reading".into()),
            },
        )]),
    });
    let expose = |unit| {
        run(svc
            .producer()
            .unwrap()
            .expose(reading("test://down", unit, false), app.clone()))
    };
    assert!(matches!(expose("F"), Err(Failure::Unsupported)));
    let exposed = expose("C").unwrap();
    let path = hub.route(&Key::named(ReadProperty, "x".into()));
    for withdraw in [false, true] {
        let output = Arc::<ReturnSlot>::default();
        let mut request = std::pin::pin!(path.dispatch(
            peer(),
            Incoming::Start(Request::Read("x".into())),
            options(),
            Box::new(Capture(output.clone()))
        ));
        assert!(
            request
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        if withdraw {
            exposed.withdraw();
            assert!(matches!(
                run(request),
                Err(DispatchError::Withheld {
                    cause: Failure::Retired,
                    ..
                })
            ));
            assert!(output.0.lock().unwrap().is_none());
            break;
        }
        assert!(run(request).is_ok());
        let (_, Answer::Start(Handled::Finished(reply))) = output.0.lock().unwrap().take().unwrap()
        else {
            panic!()
        };
        assert!(reply.value == Some(v("21")));
    }
}
