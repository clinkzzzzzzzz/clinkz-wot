//! Scoped interfaces in a test process. Native tokens and authenticated
//! peer facts are simulated. Driver storage here is separate from handler slots.
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use wot::{Operation::*, plan::*, scoped::*, *};

fn address(form: usize) -> Coordinate {
    Coordinate {
        form,
        branch: Branch::Primary,
    }
}
fn declaration(op: Operation, form: usize) -> FormOp<'static> {
    FormOp {
        op,
        form,
        name: Some("x"),
    }
}
fn route(d: FormOp<'static>) -> Route<'static, Operation> {
    Route {
        code: d.op,
        unit: None,
        additional: Branches::empty(),
        declaration: d,
        answers: if matches!(d.op, InvokeAction | SubscribeEvent) {
            Answers::Continue
        } else {
            Answers::Finish
        },
    }
}

#[derive(Default)]
struct Driver {
    next: usize,
    driven: usize,
    mounted: usize,
    replies: Vec<usize>,
    incoming: VecDeque<(usize, u8, Option<usize>)>, // route, verified peer, job
    job: Option<(usize, u8, u8)>, // fresh native ID, peer, application continuation
    member: Option<(u8, u8)>,
    emissions: VecDeque<(u16, u8)>,
}
struct Board(Arc<Mutex<Driver>>, bool);
impl Server<'_> for Board {
    type Code = Operation;
    type Peer = u8;
    type Reply = (usize, u8);
    type Continuation = u8;
    type Ticket = u16;
    fn drive(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Failure>> {
        self.0.lock().unwrap().driven += 1;
        Poll::Ready(Ok(()))
    }
    fn supports(&self, r: &Route<Operation>) -> Result<(), Failure> {
        (r.code == r.declaration.op)
            .then_some(())
            .ok_or(Failure::Unsupported)
    }
    fn connects(&self, start: &Operation, control: &Operation) -> bool {
        start.controls().contains(control)
    }
    fn mount(&mut self, paths: &[Route<Operation>]) -> Result<(), Failure> {
        self.0.lock().unwrap().mounted += paths.len();
        Ok(())
    }
    fn poll_request(
        &mut self,
        _: &mut Context<'_>,
        _: &mut [u8],
    ) -> InboundPoll<u8, (usize, u8), u8> {
        let mut driver = self.0.lock().unwrap();
        let (route, peer, token) = if self.1 {
            (0, 1, None)
        } else {
            driver.incoming.pop_front().unwrap()
        };
        let continuation = if let Some(token) = token {
            let Some((id, owner, value)) = driver.job else {
                return Poll::Ready(Err(Failure::Retired));
            };
            if token != id {
                return Poll::Ready(Err(Failure::Retired));
            }
            if peer != owner {
                return Poll::Ready(Err(Failure::Denied));
            }
            Some(value)
        } else {
            None
        };
        let id = driver.next;
        driver.next += 1;
        Poll::Ready(Ok(Inbound {
            peer,
            route,
            continuation,
            len: 0,
            reply: (id, peer),
        }))
    }
    fn reply(
        &mut self,
        (id, peer): (usize, u8),
        op: &Operation,
        completion: Completion<u8>,
        value: &[u8],
    ) -> Outcome<()> {
        let issued = completion.issued;
        assert_eq!(
            completion.status,
            (*op == QueryAction).then_some(ActionState::Completed)
        );
        let mut driver = self.0.lock().unwrap();
        match op {
            InvokeAction => driver.job = Some((id, peer, issued.unwrap())),
            QueryAction => assert_eq!(value, &[42]),
            SubscribeEvent => driver.member = Some((peer, issued.unwrap())),
            _ => (),
        }
        driver.replies.push(id);
        Ok(())
    }
    fn validate(&self, _: &[Route<Operation>], e: &Emission<u16>) -> Result<(), Failure> {
        if e.event && e.member == "x" && e.resource.len() == 1 && e.responses.is_some() {
            Ok(())
        } else {
            Err(Failure::InvalidData)
        }
    }
    fn publish(&mut self, op: &Operation, e: &Emission<u16>) -> Outcome<()> {
        let mut driver = self.0.lock().unwrap();
        assert_eq!(*op, SubscribeEvent);
        let (peer, meter) = driver.member.unwrap();
        if e.resource == [meter] {
            driver.emissions.push_back((e.responses.unwrap(), peer));
        }
        Ok(())
    }
    fn poll_response(
        &mut self,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<DataResponse<u16, u8>> {
        let mut driver = self.0.lock().unwrap();
        let (emission, peer) = driver.emissions.pop_front().unwrap();
        let bytes = if emission == 51 {
            Err(Error::accepted(Failure::Retired))
        } else {
            buf[0] = 1;
            Ok(1)
        };
        Poll::Ready(DataResponse {
            emission,
            peer,
            bytes,
        })
    }
}

struct Plant;
impl Behavior<Operation, u8, u8> for Plant {
    type Work = (Operation, usize, Option<u8>);
    fn answers(&self, r: &Route<Operation>) -> Option<Answers> {
        if r.unit.is_some_and(|u| u != "C") {
            return None;
        }
        let d = r.declaration;
        Some(route(declaration(d.op, d.form)).answers)
    }
    fn begin(
        &mut self,
        _: u8,
        token: Option<u8>,
        d: FormOp,
        _: &[u8],
    ) -> Result<Self::Work, Failure> {
        Ok((d.op, d.form, token))
    }
    fn poll(
        &mut self,
        w: &mut Self::Work,
        _: &mut Context<'_>,
        out: &mut [u8],
    ) -> Poll<Result<Completion<u8>, Failure>> {
        out[0] = w.2.unwrap_or(1);
        let issued = match w.0 {
            InvokeAction => Some(42),
            SubscribeEvent => Some(17),
            _ => None,
        };
        Poll::Ready(Ok(Completion {
            status: (w.0 == QueryAction).then_some(ActionState::Completed),
            response: address(w.1),
            bytes: 1,
            issued,
        }))
    }
}

#[test]
fn both_slots_progress_with_continuous_refill_and_full_intake() {
    let mut cx = Context::from_waker(Waker::noop());
    let read = declaration(ReadProperty, 0);
    let plan = Plan {
        role: Role::Producer,
        declarations: &[read],
        routes: &[route(read)],
    };
    let driver = Arc::<Mutex<Driver>>::default();
    let mut e = ExposedThing::<_, _, 2>::install(plan, Board(driver.clone(), true), Plant).unwrap();
    for _ in 0..2 {
        assert!(matches!(e.accept(&mut cx, &mut []), Poll::Ready(Ok(()))))
    }
    for _ in 0..10000 {
        assert!(matches!(
            e.accept(&mut cx, &mut []),
            Poll::Ready(Err(IngressError::Rejected(Failure::Capacity)))
        ));
        assert_eq!(e.drive(&mut cx), Poll::Ready(Ok(())));
        assert!(matches!(
            e.advance(&mut cx, &mut [0; 1]),
            Poll::Ready(Ok(()))
        ));
        assert!(matches!(e.accept(&mut cx, &mut []), Poll::Ready(Ok(()))));
    }
    for _ in 0..2 {
        assert!(matches!(
            e.advance(&mut cx, &mut [0; 1]),
            Poll::Ready(Ok(()))
        ))
    }
    let d = driver.lock().unwrap();
    assert_eq!(d.driven, 10000);
    assert!(d.replies.iter().copied().eq(0..10002));
}

#[test]
fn continuing_work_and_responses_outlive_the_pending_slot() {
    let mut cx = Context::from_waker(Waker::noop());
    let decl = [
        declaration(InvokeAction, 0),
        declaration(QueryAction, 1),
        declaration(SubscribeEvent, 2),
    ];
    let plan = Plan {
        role: Role::Producer,
        declarations: &decl,
        routes: &decl.map(route),
    };
    let driver = Arc::<Mutex<Driver>>::default();
    let mut e =
        ExposedThing::<_, _, 1>::install(plan, Board(driver.clone(), false), Plant).unwrap();
    for (command, refused) in [
        ((0, 7, None), None),
        ((2, 7, None), None),
        ((1, 8, Some(0)), Some(Failure::Denied)),
        ((1, 7, Some(0)), None),
        ((0, 7, None), None),
        ((1, 7, Some(0)), Some(Failure::Retired)),
        ((1, 7, Some(3)), None),
    ] {
        driver.lock().unwrap().incoming.push_back(command);
        let accepted = e.accept(&mut cx, &mut []);
        if let Some(expected) = refused {
            assert!(matches!(accepted,Poll::Ready(Err(IngressError::Rejected(e))) if e==expected));
        } else {
            assert!(matches!(accepted, Poll::Ready(Ok(()))));
            assert!(matches!(e.advance(&mut cx, &mut [0]), Poll::Ready(Ok(()))));
        }
    }
    assert_eq!(
        e.publish(
            &Emission {
                member: "x",
                event: true,
                resource: &[],
                value: b"on",
                responses: Some(49)
            },
            |_, _| panic!("no partial fanout")
        ),
        Err(Failure::InvalidData)
    );
    for (ticket, meter) in [(50, 18), (51, 17), (52, 17)] {
        e.publish(
            &Emission {
                member: "x",
                event: true,
                resource: &[meter],
                value: b"on",
                responses: Some(ticket),
            },
            |_, r| r.unwrap(),
        )
        .unwrap();
    }
    for ticket in [51, 52] {
        let mut buf = [0];
        let Poll::Ready(r) = e.poll_response(&mut cx, &mut buf) else {
            panic!()
        };
        assert_eq!((r.emission, r.peer), (ticket, 7));
        if ticket == 51 {
            assert_eq!(r.bytes.unwrap_err().cause, Failure::Retired);
        } else {
            assert_eq!(r.bytes.unwrap(), 1);
            assert_eq!(buf, [1]);
        }
    }
}

struct Controls;
struct Work(VecDeque<Report>, bool);
impl Exchange for Work {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Report> {
        if std::mem::take(&mut self.1) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(self.0.pop_front().unwrap())
    }
    fn output(&self) -> &[u8] {
        &[7]
    }
    fn respond(&mut self, _: &[u8]) -> Outcome<()> {
        unreachable!()
    }
}
impl Client for Controls {
    type Code = Operation;
    type Peer = ();
    type Work<'a> = Work;
    fn supports(&self, _: &(), _: &Route<Operation>) -> Result<(), Failure> {
        Ok(())
    }
    fn connects(&self, _: &(), _: &Operation, _: &Operation) -> bool {
        true
    }
    fn start<'a>(
        &'a self,
        _: &'a (),
        _: &'a Route<'a, Operation>,
        _: Buffers<'a>,
    ) -> Outcome<Work> {
        Ok(Work(
            VecDeque::from([Report {
                attempt: Attempt {
                    op: InvokeAction,
                    serial: 0,
                },
                outcome: Ok(Update::Accepted {
                    response: address(0),
                    bytes: 1,
                }),
            }]),
            false,
        ))
    }
    fn control(
        &self,
        w: &mut Work,
        attempt: Attempt,
        op: &Route<Operation>,
        _: &[u8],
    ) -> Outcome<()> {
        assert_eq!(op.code, attempt.op);
        if op.code == QueryAction {
            w.0.push_back(Report {
                attempt,
                outcome: Err(address(1).failed(Failure::Transport)),
            });
        }
        w.0.push_back(Report {
            attempt,
            outcome: Ok(Update::Reply {
                response: address(1),
                bytes: 1,
            }),
        });
        Ok(())
    }
}

#[test]
fn late_query_on_shared_form_cannot_complete_cancel() {
    let mut cx = Context::from_waker(Waker::noop());
    let decl = [
        declaration(InvokeAction, 0),
        declaration(QueryAction, 1),
        declaration(CancelAction, 1),
    ];
    let plan = Plan {
        role: Role::Consumer,
        declarations: &decl,
        routes: &decl.map(route),
    };
    let instance = ConsumedThing::install(plan, &Controls, ()).unwrap();
    let mut work = instance
        .begin(
            Some("x"),
            InvokeAction,
            Buffers {
                input: &[],
                output: &mut [],
                scratch: &mut [],
            },
        )
        .unwrap();
    assert!(matches!(
        work.poll(&mut cx),
        Poll::Ready(Report {
            outcome: Ok(Update::Accepted { .. }),
            ..
        })
    ));
    let query = work.control(QueryAction, &[]).unwrap();
    assert_eq!(
        work.control(CancelAction, &[]).unwrap_err().cause,
        Failure::Conflict
    );
    let Poll::Ready(r) = work.poll(&mut cx) else {
        panic!()
    };
    assert!(r.attempt == query && r.outcome.err().unwrap().cause == Failure::Transport);
    let cancel = work.control(CancelAction, &[]).unwrap();
    let Poll::Ready(late) = work.poll(&mut cx) else {
        panic!()
    };
    assert!(late.attempt == query && late.outcome.err().unwrap().cause == Failure::Conflict);
    assert!(work.output().is_empty());
    assert_eq!(
        work.control(QueryAction, &[]).unwrap_err().cause,
        Failure::Conflict
    );
    let Poll::Ready(actual) = work.poll(&mut cx) else {
        panic!()
    };
    assert!(actual.attempt == cancel && actual.outcome.is_ok());
    assert_eq!(work.output(), &[7]);
}

fn buffers() -> Buffers<'static> {
    Buffers {
        input: &[],
        output: &mut [],
        scratch: &mut [],
    }
}

fn completed(work: &mut Interaction<'_, impl Client>) -> Report {
    let Poll::Ready(report) = work.poll(&mut Context::from_waker(Waker::noop())) else {
        panic!()
    };
    report
}

// Deliberately untrustworthy driver. Test what the Engine can reject even
// without understanding native bytes. Completion order is controlled here.
struct Faults;
impl Client for Faults {
    type Code = Operation;
    type Peer = ();
    type Work<'a> = Work;
    fn supports(&self, _: &(), _: &Route<Operation>) -> Result<(), Failure> {
        Ok(())
    }
    fn progress(&self) -> wot::Controls {
        wot::Controls::Independent
    }
    fn connects(&self, _: &(), _: &Operation, _: &Operation) -> bool {
        true
    }
    fn start<'a>(
        &'a self,
        _: &'a (),
        r: &'a Route<'a, Operation>,
        _: Buffers<'a>,
    ) -> Outcome<Work> {
        let response = r.response(None).unwrap();
        Ok(Work(
            VecDeque::from([Report {
                attempt: Attempt {
                    op: r.code,
                    serial: 0,
                },
                outcome: Ok(if r.code == ReadProperty {
                    Update::Reply { response, bytes: 1 }
                } else {
                    Update::Recovery {
                        failure: response.failed(Failure::Transport),
                    }
                }),
            }]),
            false,
        ))
    }
    fn control(
        &self,
        w: &mut Work,
        attempt: Attempt,
        r: &Route<Operation>,
        input: &[u8],
    ) -> Outcome<()> {
        let response = r.response(None).unwrap();
        let bad = address(900).failed(Failure::Transport);
        let outcome = match input {
            b"immediate" => return Err(bad),
            b"later" => Err(bad),
            b"empty" => Ok(Update::Reply { response, bytes: 0 }),
            b"extra" => Ok(Update::Query {
                response: Coordinate {
                    form: response.form,
                    branch: Branch::Additional {
                        index: 37,
                        success: true,
                    },
                },
                state: ActionState::Running,
                bytes: 1,
            }),
            b"lie" => Ok(Update::Query {
                response: Coordinate {
                    form: response.form,
                    branch: Branch::Additional {
                        index: 0,
                        success: true,
                    },
                },
                state: ActionState::Running,
                bytes: 1,
            }),
            b"negative" => Ok(Update::Query {
                response: r.response(Some(0)).unwrap(),
                state: ActionState::Running,
                bytes: 1,
            }),
            b"overflow" => Ok(Update::Query {
                response,
                state: ActionState::Running,
                bytes: 2,
            }),
            b"delay" => Ok(Update::Query {
                response,
                state: ActionState::Completed,
                bytes: 1,
            }),
            _ => Ok(Update::Reply { response, bytes: 0 }),
        };
        w.1 = input == b"delay";
        w.0.push_front(Report { attempt, outcome });
        Ok(())
    }
}

#[test]
fn borrowed_control_needs_a_live_origin_and_checked_status_even_after_recovery() {
    let decl = [
        declaration(InvokeAction, 0),
        declaration(QueryAction, 1),
        declaration(CancelAction, 1),
    ];
    let mut paths = decl.map(route);
    paths[1].additional = Branches::new([false]).unwrap();
    let thing = ConsumedThing::install(
        Plan {
            role: Role::Consumer,
            declarations: &decl,
            routes: &paths,
        },
        &Faults,
        (),
    )
    .unwrap();
    assert_eq!(thing.progress(), wot::Controls::Independent);
    let mut work = thing.begin(Some("x"), InvokeAction, buffers()).unwrap();
    assert_eq!(
        work.control(QueryAction, &[]).unwrap_err(),
        Error::before(Failure::Conflict)
    );
    assert!(
        matches!(completed(&mut work).outcome,Ok(Update::Recovery{failure}) if failure==address(0).failed(Failure::Transport))
    );
    for (mode, expected) in [
        ("immediate", None),
        ("later", None),
        ("empty", Some(address(1))),
        ("extra", None),
        ("lie", None),
        ("negative", Some(paths[1].response(Some(0)).unwrap())),
        ("overflow", Some(address(1))),
    ] {
        let err = match work.control(QueryAction, mode.as_bytes()) {
            Err(e) => {
                assert_eq!(mode, "immediate");
                e
            }
            Ok(attempt) => {
                let r = completed(&mut work);
                assert_eq!(r.attempt, attempt);
                r.outcome.unwrap_err()
            }
        };
        assert_eq!(
            err,
            Error {
                cause: Failure::InvalidData,
                dispatch: Dispatch::Accepted,
                response: expected
            }
        );
        assert!(work.output().is_empty());
    }
    let query = work.control(QueryAction, b"delay").unwrap();
    assert!(
        work.poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert_eq!(
        work.control(QueryAction, b"delay").unwrap_err().cause,
        Failure::Conflict
    );
    let cancel = work.control(CancelAction, &[]).unwrap();
    let first = completed(&mut work);
    assert_eq!(first.attempt, cancel);
    assert!(matches!(first.outcome, Ok(Update::Reply { .. })));
    let late = completed(&mut work);
    assert_eq!(late.attempt, query);
    assert!(matches!(
        late.outcome,
        Ok(Update::Query {
            state: ActionState::Completed,
            ..
        })
    ));
    assert_eq!(work.output(), &[7]);
}

#[test]
fn firmware_copies_the_verified_native_view_before_dropping_its_owner() {
    let read = declaration(ReadProperty, 0);
    let declarations = [read];
    let routes = [route(read)];
    let thing = ConsumedThing::install(
        Plan {
            role: Role::Consumer,
            declarations: &declarations,
            routes: &routes,
        },
        &Faults,
        (),
    )
    .unwrap();
    let mut output = [0xaa; 2];
    let result = super::run(firmware::read(&thing, "x", &mut output)).unwrap();
    assert!(matches!(result, Update::Reply { bytes: 1, .. }));
    assert_eq!(output, [7, 0xaa]);
    let err = super::run(firmware::read(&thing, "x", &mut [])).unwrap_err();
    assert_eq!(err, address(0).failed(Failure::Capacity));
}

struct Receiver {
    state: Termination,
    stop: Option<Attempt>,
}
impl Exchange for Receiver {
    fn poll(&mut self, _: &mut Context<'_>) -> Poll<Report> {
        if let Some(attempt) = self.stop.take() {
            return Poll::Ready(Report {
                attempt,
                outcome: Err(Error::uncertain(Failure::Deadline)),
            });
        }
        Poll::Ready(Report {
            attempt: Attempt {
                op: SubscribeEvent,
                serial: 0,
            },
            outcome: Ok(Update::Subscribed {
                response: None,
                bytes: 0,
            }),
        })
    }
    fn output(&self) -> &[u8] {
        &[]
    }
    fn termination(&self) -> Option<Termination> {
        Some(self.state)
    }
    fn poll_settle(&mut self, _: &mut Context<'_>) -> Poll<Outcome<()>> {
        assert_eq!(self.state, Termination::Pending);
        self.state = Termination::Confirmed;
        Poll::Ready(Ok(()))
    }
}
struct Interest;
impl Client for Interest {
    type Code = Operation;
    type Peer = ();
    type Work<'a> = Receiver;
    fn supports(&self, _: &(), _: &Route<Operation>) -> Result<(), Failure> {
        Ok(())
    }
    fn connects(&self, _: &(), start: &Operation, control: &Operation) -> bool {
        start.controls().contains(control)
    }
    fn start<'a>(
        &'a self,
        _: &'a (),
        _: &'a Route<'a, Operation>,
        _: Buffers<'a>,
    ) -> Outcome<Receiver> {
        Ok(Receiver {
            state: Termination::Receiving,
            stop: None,
        })
    }
    fn control(
        &self,
        w: &mut Receiver,
        attempt: Attempt,
        _: &Route<Operation>,
        _: &[u8],
    ) -> Outcome<()> {
        assert_eq!(w.state, Termination::Receiving);
        w.stop = Some(attempt);
        w.state = Termination::Pending;
        Ok(())
    }
}

#[test]
fn stop_failure_can_be_observed_without_reissuing_or_releasing_a_new_item() {
    let declarations = [
        declaration(SubscribeEvent, 0),
        declaration(UnsubscribeEvent, 0),
    ];
    let routes = declarations.map(route);
    let thing = ConsumedThing::install(
        Plan {
            role: Role::Consumer,
            declarations: &declarations,
            routes: &routes,
        },
        &Interest,
        (),
    )
    .unwrap();
    let mut work = thing.begin(Some("x"), SubscribeEvent, buffers()).unwrap();
    completed(&mut work).outcome.unwrap();
    let attempt = work.control(UnsubscribeEvent, &[]).unwrap();
    assert_eq!(work.termination(), Some(Termination::Pending));
    let report = completed(&mut work);
    assert_eq!(report.attempt, attempt);
    assert_eq!(
        report.outcome.unwrap_err(),
        Error::uncertain(Failure::Deadline)
    );
    for _ in 0..2 {
        assert_eq!(
            work.control(UnsubscribeEvent, &[]).unwrap_err(),
            Error::before(Failure::Conflict)
        );
        assert_eq!(
            work.poll_settle(&mut Context::from_waker(Waker::noop())),
            Poll::Ready(Ok(Termination::Confirmed))
        );
        assert_eq!(
            completed(&mut work).outcome.unwrap_err(),
            Error::before(Failure::Retired)
        );
    }
}

#[test]
fn a_celsius_application_must_accept_the_actual_plan_before_mount() {
    use wot::retained::description::fixtures::reading;
    // Only the data agreement is under test. This board simulates delivery.
    struct Output;
    impl provisioning::Translator for Output {
        type Code = Operation;
        fn translate(&self, input: provisioning::Input<'_>) -> Result<Option<Operation>, Failure> {
            let Some(wot::retained::description::AffordanceKind::Property { schema, .. }) =
                input.path.form().affordance().map(|a| &a.kind)
            else {
                return Ok(None);
            };
            Ok(
                (schema.string_with_unit() && input.path.key().op == ReadProperty)
                    .then_some(ReadProperty),
            )
        }
    }
    let driver = Arc::<Mutex<Driver>>::default();
    for unit in ["F", "C"] {
        let target = reading("test://sensor", unit, false).fixed();
        let prepared = provisioning::prepare(&target, Role::Producer, &Output, 20).unwrap();
        let e =
            ExposedThing::<_, _, 1>::install(prepared.plan(), Board(driver.clone(), true), Plant);
        assert_eq!(e.is_ok(), unit == "C");
        assert_eq!(driver.lock().unwrap().mounted, usize::from(unit == "C"));
    }
    let nested = reading("test://sensor", "C", true).fixed();
    assert!(matches!(
        provisioning::prepare(&nested, Role::Producer, &Output, 20),
        Err(Failure::Unsupported)
    ));
}
