//! Data direction belongs to the WoT operation. Wire branch recognition
//! belongs to the binding. The selected representation belongs to a codec.
use super::binding::PreparedForm;
use super::description::{AffordanceKind, Interface, Schema};
use super::*;

pub enum Direction {
    ToThing,
    FromThing,
}

impl Schema {
    pub fn check(&self, direction: Direction, value: &Value) -> Result<()> {
        todo!(
            "evaluate TD data constraints and directional member rules, allowing additional returned fields"
        )
    }
}

fn optional(schema: Option<&Schema>, value: Option<&Value>, direction: Direction) -> Result<()> {
    match (schema, value) {
        (Some(s), Some(v)) => s.check(direction, v),
        (None, None) => Ok(()),
        _ => Err(Failure::InvalidData),
    }
}

impl Interface {
    fn property(&self, name: &str) -> Result<&Schema> {
        match self.properties.get(name).map(|i| &i.kind) {
            Some(AffordanceKind::Property { schema, .. }) => Ok(schema),
            _ => Err(Failure::InvalidData),
        }
    }

    pub fn check_occurrence(&self, event: bool, occurrence: &Occurrence) -> Result<()> {
        let schema = if event {
            match self.events.get(&occurrence.member).map(|i| &i.kind) {
                Some(AffordanceKind::Event { data, .. }) => data.as_ref(),
                _ => return Err(Failure::InvalidData),
            }
        } else {
            let property = self.property(&occurrence.member)?;
            if property.write_only {
                return Err(Failure::InvalidData);
            }
            Some(property)
        };
        optional(schema, occurrence.data.as_ref(), Direction::FromThing)
    }
}

impl PreparedForm {
    pub fn validate_request(&self, td: &Interface, request: &Request) -> Result<()> {
        use Direction::ToThing;
        if request.key() != self.key {
            return Err(Failure::InvalidData);
        }
        let write = |name: &str, value: &Value| {
            let schema = td.property(name)?;
            if td.edition == description::Edition::Td11 && schema.read_only {
                return Err(Failure::InvalidData);
            }
            schema.check(ToThing, value)
        };
        match request {
            Request::Write(n, v) => write(n, v),
            Request::WriteProperties { all, values } => {
                for (name, value) in values {
                    write(name, value)?;
                }
                if *all {
                    for name in td.properties.keys() {
                        if !td.property(name)?.read_only && !values.contains_key(name) {
                            return Err(Failure::InvalidData);
                        }
                    }
                }
                Ok(())
            }
            Request::ReadProperties(Members::Selected(names)) => {
                for name in names {
                    if td.property(name)?.write_only {
                        return Err(Failure::InvalidData);
                    }
                }
                Ok(())
            }
            Request::Invoke { input, .. } | Request::Subscribe { input, .. } => {
                let schema = match &td.interaction(&self.key).ok_or(Failure::InvalidData)?.kind {
                    AffordanceKind::Action { input, .. } => input,
                    AffordanceKind::Event { subscription, .. } => subscription,
                    _ => return Err(Failure::InvalidData),
                };
                optional(schema.as_ref(), input.as_ref(), ToThing)
            }
            Request::SubscribeAll(inputs) => {
                for (name, event) in &td.events {
                    if let AffordanceKind::Event { subscription, .. } = &event.kind {
                        optional(subscription.as_ref(), inputs.get(name), ToThing)?;
                    }
                }
                if inputs.keys().any(|n| !td.events.contains_key(n)) {
                    return Err(Failure::InvalidData);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub fn validate_stop(&self, td: &Interface, input: Option<&Value>) -> Result<()> {
        let check = |item: &super::description::InteractionAffordance, value: Option<&Value>| {
            let AffordanceKind::Event { cancellation, .. } = &item.kind else {
                return Err(Failure::InvalidData);
            };
            optional(cancellation.as_ref(), value, Direction::ToThing)
        };
        match self.key.op {
            Operation::UnsubscribeEvent => check(
                td.interaction(&self.key).ok_or(Failure::InvalidData)?,
                input,
            ),
            Operation::UnsubscribeAllEvents => {
                let inputs = match input {
                    Some(Value::Object(values)) => Some(values),
                    None => None,
                    _ => return Err(Failure::InvalidData),
                };
                if inputs.is_some_and(|m| m.keys().any(|n| !td.events.contains_key(n))) {
                    return Err(Failure::InvalidData);
                }
                for (name, item) in &td.events {
                    check(item, inputs.and_then(|values| values.get(name)))?;
                }
                Ok(())
            }
            _ if input.is_none() => Ok(()),
            _ => Err(Failure::InvalidData),
        }
    }

    pub fn response(&self, additional: Option<usize>) -> ResponseId {
        let branch = match additional {
            None => Branch::Primary,
            Some(index) => Branch::Additional {
                index,
                success: self.form.additional[index].success,
            },
        };
        ResponseId {
            form: self.form.index,
            branch,
        }
    }

    /// A mapping recognizes the branch before collecting the body. Preserve
    /// that evidence on collection, decoding and validation errors.
    pub fn reply(
        &self,
        td: &Interface,
        payload: Payload<'_>,
        additional: Option<usize>,
        bytes: Result<Option<&[u8]>>,
    ) -> Outcome<Reply> {
        let response = self.response(additional);
        let repr = additional.map_or(&self.primary, |i| &self.additional[i]);
        let value = bytes
            .and_then(|body| body.map(|b| repr.decode(b)).transpose())
            .map_err(|cause| response.failed(cause))?;
        let reply = Reply { response, value };
        self.validate_reply(td, payload, &reply)
            .map_err(|cause| response.failed(cause))?;
        Ok(reply)
    }

    pub fn validate_reply(
        &self,
        td: &Interface,
        payload: Payload<'_>,
        reply: &Reply,
    ) -> Result<()> {
        if reply.response.form != self.form.index {
            return Err(Failure::InvalidData);
        }
        let value = reply.value.as_ref();
        match reply.response.branch {
            Branch::Additional { index, success } => {
                let alternative = self
                    .form
                    .additional
                    .get(index)
                    .ok_or(Failure::InvalidData)?;
                if alternative.success != success {
                    return Err(Failure::InvalidData);
                }
                if let Some(name) = &alternative.schema {
                    optional(Some(&td.schemas[name]), value, Direction::FromThing)?;
                } else if let Payload::Finished(request) = payload {
                    self.check_output(td, request, value)?;
                }
            }
            Branch::Primary => {
                if let Payload::Finished(request) = payload {
                    self.check_output(td, request, value)?;
                }
            }
        }
        // A status document and the contained final Action output have
        // different constraints. The adapter validates the profile envelope.
        if let Payload::Query(Some(status)) = payload
            && matches!(status.state, ActionState::Completed)
        {
            self.check_action_output(td, status.output.as_ref())?;
        }
        Ok(())
    }

    fn check_action_output(&self, td: &Interface, value: Option<&Value>) -> Result<()> {
        let Some(AffordanceKind::Action { output, .. }) =
            td.interaction(&self.key).map(|i| &i.kind)
        else {
            return Err(Failure::InvalidData);
        };
        optional(output.as_ref(), value, Direction::FromThing)
    }

    fn check_output(&self, td: &Interface, request: &Request, value: Option<&Value>) -> Result<()> {
        use Direction::FromThing;
        match request {
            Request::Read(name) => optional(Some(td.property(name)?), value, FromThing),
            Request::ReadProperties(members) => {
                let Some(Value::Object(values)) = value else {
                    return Err(Failure::InvalidData);
                };
                // Validate requested readable members without rejecting extra response fields.
                let check = |name: &Name| {
                    let schema = td.property(name)?;
                    if schema.write_only {
                        return Ok(());
                    }
                    optional(Some(schema), values.get(name), FromThing)
                };
                match members {
                    Members::All => td.properties.keys().try_for_each(check),
                    Members::Selected(names) => names.iter().try_for_each(check),
                }
            }
            Request::Invoke { .. } => self.check_action_output(td, value),
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Payload<'a> {
    Finished(&'a Request),
    Acknowledgement,
    Query(Option<&'a Status>),
    Control,
}

// Optional streaming boundary for a read. The SDK owns the body. The caller
// lends one buffer at a time and can observe bytes before final validation.
pub trait Body: Send {
    /// Apply the selected representation and incremental checks. Only return
    /// End after verified EOF and all remaining schema checks. Drop abandons.
    fn read<'a>(&'a mut self, into: &'a mut [u8]) -> BoxFuture<'a, Result<Chunk>>;
}

pub enum Chunk {
    Bytes(usize),
    End,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Validation {
    Incomplete,
    Complete,
    Failed(Failure),
}

pub struct Stream {
    call: runtime::Exchange,
    peer: runtime::Peer,
    body: Box<dyn Body>,
    response: ResponseId,
    validation: Validation,
}

impl Stream {
    pub fn new(
        call: runtime::Exchange,
        peer: runtime::Peer,
        body: Box<dyn Body>,
        additional: Option<usize>,
    ) -> Outcome<Self> {
        let response = call.path.response(additional);
        call.disclose(&peer)
            .map_err(|cause| response.failed(cause))?;
        Ok(Self {
            call,
            peer,
            body,
            response,
            validation: Validation::Incomplete,
        })
    }

    pub fn response(&self) -> ResponseId {
        self.response
    }
    pub fn validation(&self) -> Validation {
        self.validation
    }

    pub async fn read(&mut self, into: &mut [u8]) -> Outcome<Chunk> {
        match self.validation {
            Validation::Complete => return Ok(Chunk::End),
            Validation::Failed(cause) => return Err(self.response.failed(cause)),
            Validation::Incomplete => (),
        }
        // Disclosure is accepted before the adapter writes to caller memory.
        self.call
            .disclose(&self.peer)
            .map_err(|cause| self.response.failed(cause))?;
        // An interrupted read cannot certify the rest of the body.
        self.validation = Validation::Failed(Failure::Cancelled);
        let chunk = self.body.read(into).await.map_err(|cause| {
            self.validation = Validation::Failed(cause);
            self.response.failed(cause)
        })?;
        self.validation = match chunk {
            Chunk::End => Validation::Complete,
            Chunk::Bytes(_) => Validation::Incomplete,
        };
        Ok(chunk)
    }
}
