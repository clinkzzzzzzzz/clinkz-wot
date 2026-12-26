//! Public provisioned interfaces on the host. Native tokens and authenticated
//! peer facts are simulated. Driver storage here is separate from handler slots.
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
};
use wot::{Operation::*, provisioned::*, *};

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
    replies: Vec<usize>,
    incoming: VecDeque<(usize, u8, Option<usize>)>, // route, verified peer, job
    job: Option<(usize, u8, u8)>, // fresh native ID, peer, application continuation
    member: Option<(u8, u8)>,
    emissions: VecDeque<(u16, u8)>,
}
struct Board(Arc<Mutex<Driver>>, bool);
impl Server for Board {
    type Code = Operation;
    type Peer = u8;
    type Reply = (usize, u8);
    type Continuation = u8;
    type Ticket = u16;
    fn drive(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Failure>> {
        self.0.lock().unwrap().driven += 1;
        Poll::Ready(Ok(()))
    }
    fn supports(&self, r: &Route<Operation>) -> bool {
        r.code == r.declaration.op
    }
    fn connects(&self, start: &Operation, control: &Operation) -> bool {
        start.controls().contains(control)
    }
    fn mount(&mut self, _: &[Route<Operation>]) -> Result<(), Failure> {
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
        _: Coordinate,
        issued: Option<u8>,
        value: &[u8],
    ) -> Outcome<()> {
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
impl Behavior<u8, u8> for Plant {
    type Work = (Operation, usize, Option<u8>);
    fn answers(&self, d: FormOp) -> Option<Answers> {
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
    let image = Image {
        role: Role::Producer,
        declarations: &[read],
        routes: &[route(read)],
    };
    let driver = Arc::<Mutex<Driver>>::default();
    let mut e = Exposure::<_, _, 2>::provision(image, Board(driver.clone(), true), Plant).unwrap();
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
    let image = Image {
        role: Role::Producer,
        declarations: &decl,
        routes: &decl.map(route),
    };
    let driver = Arc::<Mutex<Driver>>::default();
    let mut e = Exposure::<_, _, 1>::provision(image, Board(driver.clone(), false), Plant).unwrap();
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
struct Work(VecDeque<Report>);
impl Exchange for Work {
    fn poll(&mut self, _: &mut Context<'_>) -> Poll<Report> {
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
    fn supports(&self, _: &(), _: &Route<Operation>) -> bool {
        true
    }
    fn connects(&self, _: &(), _: &Operation, _: &Operation) -> bool {
        true
    }
    fn start<'a>(&'a self, _: &'a (), _: &'a Operation, _: Buffers<'a>) -> Outcome<Work> {
        Ok(Work(VecDeque::from([Report {
            attempt: Attempt {
                op: InvokeAction,
                serial: 0,
            },
            outcome: Ok(Update::Action {
                response: address(0),
                state: ActionState::Pending,
                bytes: 1,
            }),
        }])))
    }
    fn control(&self, w: &mut Work, attempt: Attempt, op: &Operation, _: &[u8]) -> Outcome<()> {
        assert_eq!(*op, attempt.op);
        if *op == QueryAction {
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
    let image = Image {
        role: Role::Consumer,
        declarations: &decl,
        routes: &decl.map(route),
    };
    let instance = Instance::provision(image, &Controls, ()).unwrap();
    let mut work = Interaction::begin(
        &instance,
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
            outcome: Ok(Update::Action { .. }),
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
