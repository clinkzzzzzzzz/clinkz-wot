//! Optional MQTT 5 loopback experiment. One fixed anonymous filter, clean
//! sessions, QoS 0, tiny packets and blocking I/O only in this test.
use super::*;
use adapters::{Broker, Joined, Receiver, Session};
use std::{
    io::{Read, Write},
    net::TcpStream,
};

struct Filter {
    socket: TcpStream,
    members: Map<Mailbox>,
    serial: usize,
    leaves: usize,
}
#[derive(Default)]
struct Mailbox {
    gap: bool,
    data: Option<Value>,
}
fn send(stream: &mut TcpStream, header: u8, body: &[u8]) {
    assert!(body.len() < 128);
    stream.write_all(&[header, body.len() as u8]).unwrap();
    stream.write_all(body).unwrap();
}
fn packet(stream: &mut TcpStream, header: u8) -> Vec<u8> {
    let mut prefix = [0; 2];
    stream.read_exact(&mut prefix).unwrap();
    assert_eq!(prefix[0], header);
    assert!(prefix[1] < 128);
    let mut body = vec![0; prefix[1] as usize];
    stream.read_exact(&mut body).unwrap();
    body
}
impl Filter {
    fn join(port: u16) -> Self {
        let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        send(
            &mut socket,
            0x10,
            b"\x00\x04MQTT\x05\x02\x00\x00\x00\x00\x00",
        );
        let ack = packet(&mut socket, 0x20);
        assert_eq!(&ack[..2], &[0, 0]);
        send(&mut socket, 0x82, &[0, 1, 0, 0, 1, b'x', 0]);
        assert_eq!(packet(&mut socket, 0x90), [0, 1, 0, 0]);
        Self {
            socket,
            members: Map::new(),
            serial: 0,
            leaves: 0,
        }
    }
    fn publish(&mut self, data: u8) {
        send(&mut self.socket, 0x30, &[0, 1, b'x', 0, data]);
    }
    fn receive(&mut self) {
        let message = packet(&mut self.socket, 0x30);
        assert_eq!(&message[..4], &[0, 1, b'x', 0]);
        let value = v(std::str::from_utf8(&message[4..]).unwrap());
        for mailbox in self.members.values_mut() {
            if mailbox.data.replace(value.clone()).is_some() {
                mailbox.gap = true;
            }
        }
    }
}

struct Sessions {
    port: u16,
    current: Mutex<Option<Arc<Mutex<Filter>>>>,
    lose_next: Arc<AtomicBool>,
}
impl Sessions {
    fn active(&self) -> Arc<Mutex<Filter>> {
        self.current.lock().unwrap().as_ref().unwrap().clone()
    }
}
struct Member {
    filter: Arc<Mutex<Filter>>,
    id: Name,
    state: Termination,
    lose_next: Arc<AtomicBool>,
}
impl Session for Sessions {
    fn supports(&self, f: &Family<'_>) -> Result<bool> {
        Ok(
            f.start.form().href() == format!("mqtt://127.0.0.1:{}/x", self.port)
                && f.start.key().op == ObserveProperty,
        )
    }
    fn subscribe<'a>(&'a self, call: &'a Exchange) -> BoxFuture<'a, Outcome<Joined>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
            let mut active = self.current.lock().unwrap();
            if active
                .as_ref()
                .is_none_or(|f| f.lock().unwrap().members.is_empty())
            {
                *active = Some(Arc::new(Mutex::new(Filter::join(self.port))));
            }
            let filter = active.as_ref().unwrap().clone();
            let id = {
                let mut f = filter.lock().unwrap();
                f.serial += 1;
                let id = Name::from(f.serial.to_string());
                f.members.insert(id.clone(), Mailbox::default());
                id
            };
            Ok((
                Box::new(Member {
                    filter,
                    id,
                    state: Termination::Receiving,
                    lose_next: self.lose_next.clone(),
                }) as Box<dyn Receiver>,
                None,
            ))
        })
    }
}
impl Drop for Member {
    fn drop(&mut self) {
        if self.state == Termination::Receiving {
            let mut f = self.filter.lock().unwrap();
            f.members.remove(&self.id);
            if f.members.is_empty() {
                let _ = f.socket.shutdown(std::net::Shutdown::Both);
            }
        }
    }
}
impl Receiver for Member {
    fn termination(&self) -> Termination {
        self.state
    }
    fn matches(&self, c: &Exchange) -> Result<bool> {
        Ok(c.path().key().op == UnobserveProperty)
    }
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>> {
        Box::pin(async move {
            if self.state != Termination::Receiving {
                return Ok(None);
            }
            let mut f = self.filter.lock().unwrap();
            let m = f.members.get_mut(&self.id).unwrap();
            if std::mem::take(&mut m.gap) {
                return Err(Error::accepted(Failure::DeliveryGap));
            }
            let data = m
                .data
                .take()
                .expect("the test drives ingress before reading");
            Ok(Some(Delivery {
                peer: peer(),
                occurrence: Occurrence {
                    member: "x".into(),
                    resource: Map::new(),
                    data: Some(data),
                },
                respond: None,
            }))
        })
    }
    fn leave(&mut self, _: &Exchange) -> Outcome<()> {
        let mut f = self.filter.lock().unwrap();
        assert!(f.members.remove(&self.id).is_some());
        self.state = Termination::Detached;
        if f.members.is_empty() {
            self.state = Termination::Pending;
            f.leaves += 1;
            send(&mut f.socket, 0xa2, &[0, 2, 0, 0, 1, b'x']);
        }
        Ok(())
    }
    fn completion(&mut self) -> BoxFuture<'_, Outcome<()>> {
        Box::pin(async move {
            if self.state == Termination::Uncertain {
                return Err(Error::uncertain(Failure::Transport));
            }
            // Suspend the observation. A replacement can open while the old
            // socket still has unread traffic for this filter.
            let mut wait = true;
            std::future::poll_fn(move |cx| {
                if std::mem::take(&mut wait) {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            let mut f = self.filter.lock().unwrap();
            let ack = packet(&mut f.socket, 0xb0);
            if self.lose_next.swap(false, SeqCst) {
                self.state = Termination::Uncertain;
                return Err(Error::uncertain(Failure::Transport));
            }
            assert_eq!(ack, [0, 2, 0, 0]); // identifier, no properties, one success
            self.state = Termination::Confirmed;
            Ok(())
        })
    }
}
fn resume<T>(future: impl Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    assert!(
        future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    run(future)
}

#[test]
#[ignore = "needs an isolated MQTT 5 loopback broker on WOT_TEST_PORT"]
fn shared_filter_gap_lost_completion_and_rejoin() {
    let port = std::env::var("WOT_TEST_PORT").unwrap().parse().unwrap();
    let session = Arc::new(Sessions {
        port,
        current: Mutex::new(None),
        lose_next: Arc::new(AtomicBool::new(true)),
    });
    let svc = Builder::new(vec![])
        .client(Broker {
            session: session.clone(),
        })
        .build();
    let td = local(&[(
        prop(),
        &[ObserveProperty, UnobserveProperty],
        &format!("mqtt://127.0.0.1:{port}/x"),
    )]);
    let open = || {
        let thing = svc.consumer().unwrap().consume(td.clone()).unwrap();
        let consumer::Response::Subscribed { subscription, .. } =
            run(thing.execute(Request::Observe("x".into()), options())).unwrap()
        else {
            panic!()
        };
        subscription
    };
    let mut a = open();
    let old = session.active();
    let mut b = open();
    assert!(Arc::ptr_eq(&old, &session.active()));
    for n in [b'1', b'2'] {
        let mut f = old.lock().unwrap();
        f.publish(n);
        f.receive();
        drop(f);
        assert!(
            run(a.next()).unwrap().unwrap().occurrence.data == Some(v(&(n as char).to_string()))
        );
    }
    assert_eq!(run(b.next()).err().unwrap().cause, Failure::DeliveryGap);
    assert!(run(b.next()).unwrap().unwrap().occurrence.data == Some(v("2")));
    assert_eq!(
        run(a.stop(None, options())).unwrap().termination,
        Termination::Detached
    );
    assert_eq!(old.lock().unwrap().leaves, 0);
    {
        let mut f = old.lock().unwrap();
        f.publish(b'3');
        // Establish that this message is already buffered on the old
        // connection. Local send order alone is insufficient across clients.
        let mut header = [0];
        assert_eq!(f.socket.peek(&mut header).unwrap(), 1);
        assert_eq!(header, [0x30]);
    }
    {
        let mut stop = std::pin::pin!(b.stop(None, options()));
        assert!(
            stop.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
    }
    let mut replacement = open();
    assert!(!Arc::ptr_eq(&old, &session.active()));
    old.lock().unwrap().receive(); // buffered PUBLISH reaches no logical receiver
    assert!(run(b.next()).unwrap().is_none());
    assert_eq!(resume(b.settle()).unwrap_err().cause, Failure::Transport);
    assert_eq!(b.termination(), Termination::Uncertain);
    assert_eq!(old.lock().unwrap().leaves, 1);
    {
        let current = session.active();
        let mut new = current.lock().unwrap();
        assert!(new.members.values().all(|m| m.data.is_none()));
        new.publish(b'4');
        new.receive();
    }
    assert!(run(replacement.next()).unwrap().unwrap().occurrence.data == Some(v("4")));
    assert_eq!(
        resume(replacement.stop(None, options()))
            .unwrap()
            .termination,
        Termination::Confirmed
    );
}
