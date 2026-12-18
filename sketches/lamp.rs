//! Example application. A wait succeeds on the next write above its
//! threshold. A crossing emits an event. A property keeps only its latest value.
use serde_json::{Value, json};
use sketch::{
    ActionControl, Actions, BoxFuture, Error, Invocation, Notifications, Properties, Read, Result,
    Source, Subscription, TD11,
};
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, watch};

pub fn model() -> Value {
    let level = json!({"type":"integer", "minimum":0, "maximum":100});
    json!({
        "@context": TD11, "@type":"tm:ThingModel", "title":"Lamp",
        "properties":{"level":{"type":"integer","minimum":0,"maximum":100,"observable":true}},
        "actions":{"waitAbove":{"input":level,"output":level,"synchronous":false}},
        "events":{"high":{"data":level}}
    })
}

fn percent(value: &Value) -> Result<u8> {
    value
        .as_u64()
        .filter(|x| *x <= 100)
        .map(|x| x as u8)
        .ok_or(Error::Input)
}

pub struct Lamp {
    level: watch::Sender<u8>,
    high: broadcast::Sender<u8>,
    // One outstanding wait per device. Also serializes writes and new waits.
    pending: Mutex<Option<(u8, Ticket)>>,
}

impl Lamp {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            level: watch::channel(0).0,
            high: broadcast::channel(2).0,
            pending: Mutex::new(None),
        })
    }

    pub fn receivers(&self) -> (usize, usize) {
        (self.level.receiver_count(), self.high.receiver_count())
    }
}

impl Properties for Lamp {
    fn read(&self, target: Read<'_>) -> Result<Value> {
        let value = *self.level.borrow();
        match target {
            Read::Property("level") => Ok(json!(value)),
            Read::All => Ok(json!({"level":value})),
            _ => Err(Error::Gone),
        }
    }

    fn write(&self, name: &str, value: Value) -> Result<()> {
        if name != "level" {
            return Err(Error::Gone);
        }
        let level = percent(&value)?;
        let mut slot = self.pending.lock().unwrap();
        let old = *self.level.borrow();
        if old != level {
            self.level.send_replace(level);
            if old <= 80 && level > 80 {
                let _ = self.high.send(level); // No subscribers is normal.
            }
        }
        if let Some((limit, ticket)) = slot.as_ref()
            && level > *limit
        {
            ticket.finish(State::Done(level));
            *slot = None;
        }
        Ok(())
    }
}

impl Actions for Lamp {
    fn invoke(&self, name: &str, input: &Value) -> Result<Invocation> {
        if name != "waitAbove" {
            return Err(Error::Gone);
        }
        let limit = percent(input)?;
        let mut slot = self.pending.lock().unwrap();
        if slot.as_ref().is_some_and(|(_, t)| t.pending()) {
            return Err(Error::Conflict);
        }
        let ticket = Ticket(Arc::new(Mutex::new(State::Pending)));
        *slot = Some((limit, ticket.clone()));
        Ok(Invocation::Running(Box::new(ticket)))
    }
}

impl Notifications for Lamp {
    fn watch(&self, source: Source<'_>) -> Result<Box<dyn Subscription>> {
        match source {
            Source::Property("level") => Ok(Box::new(Updates::Level(self.level.subscribe()))),
            Source::Event("high") => Ok(Box::new(Updates::High(self.high.subscribe()))),
            _ => Err(Error::Gone),
        }
    }
}

impl Drop for Lamp {
    fn drop(&mut self) {
        if let Some((_, ticket)) = self.pending.get_mut().unwrap() {
            ticket.finish(State::Gone);
        }
    }
}

enum State {
    Pending,
    Done(u8),
    Cancelled,
    Gone,
}

#[derive(Clone)]
struct Ticket(Arc<Mutex<State>>);

impl Ticket {
    fn pending(&self) -> bool {
        matches!(*self.0.lock().unwrap(), State::Pending)
    }

    fn finish(&self, outcome: State) -> bool {
        let mut state = self.0.lock().unwrap();
        if !matches!(*state, State::Pending) {
            return false;
        }
        *state = outcome;
        true
    }
}

impl ActionControl for Ticket {
    fn status(&mut self) -> BoxFuture<'_, Value> {
        Box::pin(async {
            match *self.0.lock().unwrap() {
                State::Pending => Ok(json!("pending")),
                State::Done(output) => Ok(json!({"output":output})),
                State::Cancelled => Ok(json!("cancelled")),
                State::Gone => Err(Error::Gone),
            }
        })
    }

    fn cancel(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async {
            self.finish(State::Cancelled)
                .then_some(())
                .ok_or(Error::Conflict)
        })
    }
}

enum Updates {
    Level(watch::Receiver<u8>),
    High(broadcast::Receiver<u8>),
}

impl Subscription for Updates {
    fn next(&mut self) -> BoxFuture<'_, Option<Value>> {
        Box::pin(async {
            match self {
                Self::Level(rx) => match rx.changed().await {
                    Ok(()) => Ok(Some(json!(*rx.borrow_and_update()))),
                    Err(_) => Ok(None),
                },
                Self::High(rx) => match rx.recv().await {
                    Ok(v) => Ok(Some(json!(v))),
                    Err(broadcast::error::RecvError::Lagged(n)) => Err(Error::Lagged(n)),
                    Err(broadcast::error::RecvError::Closed) => Ok(None),
                },
            }
        })
    }

    fn stop(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            drop(self); // This transport needs no remote acknowledgement.
            Ok(())
        })
    }
}
