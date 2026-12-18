//! An application already drives the SDK session. This adapter maps an
//! observation or event to one logical receiver on a shared MQTT filter.
use super::*;

pub struct Broker<S> {
    pub session: Arc<S>,
    pub principal: Name,
}

/// Integration seam to the chosen SDK. It owns progress, buffering, filter
/// sharing, loss reporting and cleanup of abandoned establishment attempts.
pub trait Session: Send + Sync {
    fn subscribe<'a>(
        &'a self,
        peer: &'a Peer,
        grant: Grant,
        call: &'a Exchange,
    ) -> BoxFuture<'a, Outcome<(Box<dyn Receiver>, Option<Reply>)>>;
}

/// The adapter keeps a membership token. Drop releases this receiver even
/// after a failed disclosure. Last-member cleanup survives receiver Drop.
pub trait Receiver: Send {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>>;
    fn termination(&self) -> Termination;

    /// Remove this receiver once. Other members imply Detached. For the
    /// last member, enqueue native cleanup and retain Pending or Uncertain
    /// plus its original token here, before the first suspension.
    fn leave(&mut self, grant: Grant) -> Outcome<()>;

    /// Resume observing that same attempt. Only native proof permits
    /// Confirmed. Lost acknowledgements can leave Uncertain on error.
    fn completion(&mut self) -> BoxFuture<'_, Outcome<()>>;
}

impl<S: Session + 'static> ClientBinding for Broker<S> {
    fn bind(
        self: Arc<Self>,
        target: &TargetConfig,
        path: &PreparedForm,
    ) -> Result<Option<Arc<dyn ClientMethod>>> {
        if !matches!(
            path.key.op,
            Operation::ObserveProperty | Operation::SubscribeEvent
        ) || !matches!(scheme(target, path), Some("mqtt" | "mqtts"))
            || !simple_filter(target, path)
        {
            return Ok(None);
        }
        Ok(Some(self))
    }
}

fn simple_filter(target: &TargetConfig, path: &PreparedForm) -> bool {
    todo!(
        "qualify broker, topic, options, SDK payload decoding and security, decline subscription bodies, Event replies and alternative responses"
    )
}

impl<S: Session + 'static> ClientMethod for Broker<S> {
    fn supports_control(
        &self,
        target: &TargetConfig,
        start: &PreparedForm,
        control: &PreparedForm,
    ) -> Result<bool> {
        // This mapping accepts only a matching, bodyless native removal.
        Ok(
            target.td.endpoint(&start.form) == target.td.endpoint(&control.form)
                && simple_filter(target, control),
        )
    }

    fn start(&self, call: Exchange, _: Request) -> BoxFuture<'_, Outcome<Started>> {
        Box::pin(async move {
            let peer = Peer {
                endpoint: call.target().map_err(Error::before)?,
                principal: call
                    .principal()
                    .cloned()
                    .unwrap_or_else(|| self.principal.clone()),
            };
            let grant = call.authorize(&peer).map_err(Error::before)?;
            let (receiver, acknowledgement) = self.session.subscribe(&peer, grant, &call).await?;
            // Membership is established, possibly by joining an existing
            // filter. A subsequent denial drops this token and keeps evidence.
            call.disclose(&peer)
                .map_err(|cause| match &acknowledgement {
                    Some(reply) => reply.response.failed(cause),
                    None => Error::accepted(cause),
                })?;
            Ok(Started::Subscribed {
                acknowledgement,
                source: Box::new(Membership { peer, receiver }),
            })
        })
    }
}

struct Membership {
    peer: Peer,
    receiver: Box<dyn Receiver>,
}

impl Source for Membership {
    fn next(&mut self) -> BoxFuture<'_, Outcome<Option<Delivery>>> {
        self.receiver.next()
    }

    fn termination(&self) -> Termination {
        self.receiver.termination()
    }

    fn stop(
        &mut self,
        call: Exchange,
        input: Option<Value>,
    ) -> BoxFuture<'_, Outcome<Option<Reply>>> {
        Box::pin(async move {
            if input.is_some() || call.target().map_err(Error::before)? != self.peer.endpoint {
                return Err(Error::before(Failure::InvalidData));
            }
            let grant = call.authorize(&self.peer).map_err(Error::before)?;
            if self.termination() == Termination::Receiving {
                self.receiver.leave(grant)?;
            }
            match self.termination() {
                Termination::Pending | Termination::Uncertain => self.receiver.completion().await?,
                Termination::Receiving | Termination::Detached | Termination::Confirmed => (),
            }
            // No application response body or synthetic physical confirmation.
            Ok(None)
        })
    }
}
