//! An application already drives the SDK session. This adapter maps an
//! observation or event to one logical receiver on a shared MQTT filter.
use super::*;

pub struct Broker<S> {
    pub session: Arc<S>,
}

pub type Joined = (Box<dyn Receiver>, Option<Reply>);

/// Integration seam to the chosen SDK. It owns progress, buffering, filter
/// sharing, loss reporting and cleanup of abandoned establishment attempts.
pub trait Session: Send + Sync {
    /// Check broker and audience, payload and delivery options, original
    /// membership and any control as one unit. Apply credentials internally.
    fn supports(&self, family: &Family<'_>) -> Result<bool>;
    fn input(&self, _path: &PreparedForm, _name: &str) -> Input {
        Input::Optional
    }
    fn confines(
        &self,
        _path: &PreparedForm,
        _scope: &Scope,
        _name: &str,
        _value: &Value,
    ) -> Result<bool> {
        Ok(false)
    }
    fn subscribe<'a>(&'a self, call: &'a Exchange) -> BoxFuture<'a, Outcome<Joined>>;
}

/// The adapter keeps a membership token. Drop releases this receiver even
/// after a failed disclosure. Last-member cleanup survives receiver Drop.
pub trait Receiver: Send {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>>;
    fn termination(&self) -> Termination;

    /// Resolve ordinary and protected operands privately and require the
    /// original membership, even when a caller supplies new URI arguments.
    fn matches(&self, call: &Exchange) -> Result<bool>;

    /// Remove this receiver once. Other members imply Detached. For the
    /// last member, enqueue native cleanup and retain Pending or Uncertain
    /// plus its original token here, before the first suspension.
    fn leave(&mut self, call: &Exchange) -> Outcome<()>;

    /// Resume observing that same attempt. Only native proof permits
    /// Confirmed. Match the original connection, packet and filter result.
    /// A replacement may receive its own delivery of an in-flight message.
    /// Lost acknowledgements can leave Uncertain on error.
    fn completion(&mut self) -> BoxFuture<'_, Outcome<()>>;
}

impl<S: Session + 'static> ClientBinding for Broker<S> {
    fn qualify(self: Arc<Self>, family: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>> {
        let start = family.start;
        if !matches!(
            start.key().op,
            Operation::ObserveProperty | Operation::SubscribeEvent
        ) || !matches!(start.form().scheme(), "mqtt" | "mqtts")
            || !start.form().additional.is_empty()
            || matches!(
                start.form().affordance().map(|a| &a.kind),
                Some(
                    description::AffordanceKind::Event {
                        subscription: Some(_),
                        ..
                    } | description::AffordanceKind::Event {
                        cancellation: Some(_),
                        ..
                    } | description::AffordanceKind::Event {
                        data_response: Some(_),
                        ..
                    }
                )
            )
            || family
                .controls
                .iter()
                .any(|c| c.form().href() != start.form().href() || !c.form().additional.is_empty())
            || !self.session.supports(&family)?
        {
            return Ok(None);
        }
        Ok(Some(self))
    }
}

impl<S: Session + 'static> ClientMethod for Broker<S> {
    fn input(&self, path: &PreparedForm, name: &str) -> Input {
        self.session.input(path, name)
    }
    fn confines(
        &self,
        path: &PreparedForm,
        scope: &Scope,
        name: &str,
        value: &Value,
    ) -> Result<bool> {
        self.session.confines(path, scope, name, value)
    }
    fn start<'a>(&'a self, call: Exchange, _: &'a Request) -> BoxFuture<'a, Outcome<Started>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
            let (receiver, acknowledgement) = self.session.subscribe(&call).await?;
            Ok(Started::Subscribed {
                acknowledgement,
                source: Box::new(Membership { receiver }),
            })
        })
    }
}

struct Membership {
    receiver: Box<dyn Receiver>,
}

impl Source for Membership {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>> {
        self.receiver.next()
    }

    fn termination(&self) -> Termination {
        self.receiver.termination()
    }

    fn settle(&mut self) -> BoxFuture<'_, Outcome<()>> {
        self.receiver.completion()
    }

    fn stop(
        &mut self,
        call: Exchange,
        input: Option<Value>,
    ) -> BoxFuture<'_, Outcome<Option<Reply>>> {
        Box::pin(async move {
            if input.is_some() || !self.receiver.matches(&call).map_err(Error::before)? {
                return Err(Error::before(Failure::InvalidData));
            }
            call.admit().map_err(Error::before)?;
            if self.termination() == Termination::Receiving {
                self.receiver.leave(&call)?;
            }
            match self.termination() {
                Termination::Pending | Termination::Uncertain => self.settle().await?,
                Termination::Receiving | Termination::Detached | Termination::Confirmed => (),
            }
            // No application response body or synthetic physical confirmation.
            Ok(None)
        })
    }
}
