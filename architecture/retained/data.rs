//! Data direction belongs to the WoT operation. Wire branch recognition
//! belongs to the binding. The selected representation belongs to a codec.
use super::binding::PreparedForm;
use super::description::{AffordanceKind, Schema, Structure};
use super::*;

#[derive(Clone, Copy)]
pub enum Direction {
    ToThing,
    FromThing,
}

impl Schema {
    fn excluded(&self, direction: Direction) -> bool {
        match direction {
            Direction::ToThing => self.read_only,
            Direction::FromThing => self.write_only,
        }
    }
    pub fn plain_string(&self) -> bool {
        self.terms.len() == 1
            && matches!(self.terms.get("type"),Some(Value::Text(t)) if &**t=="string")
            && self.alternatives.is_empty()
            && self.items.is_empty()
            && self.properties.is_empty()
    }
    pub fn string_with_unit(&self) -> bool {
        (self.plain_string()
            || (self.terms.len() == 2
                && matches!(self.terms.get("unit"), Some(Value::Text(_)))
                && matches!(self.terms.get("type"),Some(Value::Text(t)) if &**t=="string")))
            && self.alternatives.is_empty()
            && self.items.is_empty()
            && self.properties.is_empty()
    }

    /// Executable object subset. Projection keeps the child schemas in
    /// properties and the required list in terms.
    pub fn required_fields(&self) -> Option<&[Value]> {
        if self.terms.len() == 2
            && self.alternatives.is_empty()
            && self.items.is_empty()
            && matches!(self.terms.get("type"),Some(Value::Text(t)) if &**t=="object")
            && let Some(Value::Array(names)) = self.terms.get("required")
        {
            Some(names)
        } else {
            None
        }
    }

    pub fn check(&self, direction: Direction, value: &Value) -> Result<()> {
        // Executable subset for the scenarios. Never approximate a richer schema.
        if self.string_with_unit() {
            return if matches!(value, Value::Text(_)) {
                Ok(())
            } else {
                Err(Failure::InvalidData)
            };
        }
        if let Some(names) = self.required_fields() {
            let Value::Object(fields) = value else {
                return Err(Failure::InvalidData);
            };
            for name in names {
                let Value::Text(name) = name else {
                    return Err(Failure::InvalidDescription);
                };
                let schema = self
                    .properties
                    .get(name)
                    .ok_or(Failure::InvalidDescription)?;
                if !schema.excluded(direction) && !fields.contains_key(name) {
                    return Err(Failure::InvalidData);
                }
            }
            for (name, field) in fields {
                if let Some(schema) = self.properties.get(name) {
                    if schema.excluded(direction) {
                        if matches!(direction, Direction::ToThing) {
                            return Err(Failure::InvalidData);
                        }
                    } else {
                        schema.check(direction, field)?;
                    }
                } else if matches!(direction, Direction::ToThing) {
                    return Err(Failure::InvalidData);
                }
            }
            return Ok(());
        }
        // Other TD constraints require the unfinished evaluator. Never
        // disclose or generate data on an approximate schema match.
        Err(Failure::Unsupported)
    }
}

fn optional(schema: Option<&Schema>, value: Option<&Value>, direction: Direction) -> Result<()> {
    match (schema, value) {
        (Some(s), Some(v)) => s.check(direction, v),
        (None, None) => Ok(()),
        _ => Err(Failure::InvalidData),
    }
}

impl Structure {
    fn property(&self, name: &str) -> Result<&Schema> {
        match self.properties.get(name).map(|i| &i.kind) {
            Some(AffordanceKind::Property { schema, .. }) => Ok(schema),
            _ => Err(Failure::InvalidData),
        }
    }

    pub(super) fn check_occurrence(&self, event: bool, occurrence: &Occurrence) -> Result<()> {
        let member = if event {
            &self.events
        } else {
            &self.properties
        }
        .get(&occurrence.member)
        .ok_or(Failure::InvalidData)?;
        for (name, value) in &occurrence.resource {
            member
                .variables
                .get(name)
                .or_else(|| self.variables.get(name))
                .ok_or(Failure::InvalidData)?
                .check(Direction::ToThing, value)?;
        }
        let schema = if event {
            match self.events.get(&occurrence.member).map(|i| &i.kind) {
                Some(AffordanceKind::Event { data, .. }) => data.as_deref(),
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
    pub(super) fn validate_request(&self, request: &Request) -> Result<()> {
        let td = self.description().structure();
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
                optional(schema.as_deref(), input.as_ref(), ToThing)
            }
            Request::SubscribeAll(inputs) => {
                for (name, event) in &td.events {
                    if let AffordanceKind::Event { subscription, .. } = &event.kind {
                        optional(subscription.as_deref(), inputs.get(name), ToThing)?;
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

    pub(super) fn validate_stop(&self, input: Option<&Value>) -> Result<()> {
        let td = self.description().structure();
        let check = |item: &super::description::InteractionAffordance, value: Option<&Value>| {
            let AffordanceKind::Event { cancellation, .. } = &item.kind else {
                return Err(Failure::InvalidData);
            };
            optional(cancellation.as_deref(), value, Direction::ToThing)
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
            Operation::UnobserveProperty | Operation::UnobserveAllProperties if input.is_none() => {
                Ok(())
            }
            _ => Err(Failure::InvalidData),
        }
    }

    pub fn response(&self, additional: Option<usize>) -> Result<ResponseId> {
        let branch = Branch::classify(additional, |i| {
            self.form().additional.get(i).map(|r| r.success)
        })?;
        Ok(ResponseId {
            td: self.td.clone(),
            slot: self.slot,
            key: self.key.clone(),
            branch,
        })
    }

    /// Decode under the selected branch. The Engine applies operation-specific
    /// checks once it sees the outcome kind, including native adapter results.
    pub fn decode_reply(
        &self,
        additional: Option<usize>,
        bytes: Result<Option<&[u8]>>,
    ) -> Outcome<Reply> {
        let response = self.response(additional).map_err(Error::accepted)?;
        let repr = match additional {
            None => &self.primary,
            Some(i) => self
                .additional
                .get(i)
                .ok_or_else(|| response.failed(Failure::InvalidData))?,
        };
        let value = bytes
            .and_then(|body| body.map(|b| repr.decode(b)).transpose())
            .map_err(|cause| response.failed(cause))?;
        Ok(Reply { response, value })
    }

    pub(super) fn owns(&self, id: &ResponseId) -> bool {
        self.td.same(&id.td)
            && self.key == id.key
            && id.slot == self.slot
            && id
                .branch
                .matches(|i| self.form().additional.get(i).map(|r| r.success))
    }

    pub(super) fn check_error(&self, error: Error) -> Error {
        error.checked(|id| self.owns(id))
    }

    pub(super) fn invalid(&self, id: &ResponseId, cause: Failure) -> Error {
        self.check_error(id.failed(cause))
    }

    pub(super) fn validate_reply(&self, payload: Payload<'_>, reply: &Reply) -> Result<()> {
        let td = self.td.structure();
        if !self.owns(&reply.response) {
            return Err(Failure::InvalidData);
        }
        let value = reply.value.as_ref();
        match reply.response.branch {
            Branch::Additional { index, success } => {
                let form = self.form();
                let alternative = form.additional.get(index).ok_or(Failure::InvalidData)?;
                if alternative.success != success {
                    return Err(Failure::InvalidData);
                }
                if let Some(name) = &alternative.schema {
                    optional(
                        Some(td.schemas.get(name).ok_or(Failure::InvalidDescription)?),
                        value,
                        Direction::FromThing,
                    )?;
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
        if let Payload::Query(status) = payload {
            if !crate::ReplyKind::Query(status.map(|s| s.state)).allowed(
                self.key.op,
                crate::Answers::Finish,
                reply.response.branch(),
            ) {
                return Err(Failure::InvalidData);
            }
            if let Some(s) = status {
                if s.state == ActionState::Completed {
                    self.check_action_output(td, s.output.as_ref())?;
                } else if s.output.is_some() {
                    return Err(Failure::InvalidData);
                }
            }
        }
        Ok(())
    }

    fn check_action_output(&self, td: &Structure, value: Option<&Value>) -> Result<()> {
        let Some(AffordanceKind::Action { output, .. }) =
            td.interaction(&self.key).map(|i| &i.kind)
        else {
            return Err(Failure::InvalidData);
        };
        optional(output.as_deref(), value, Direction::FromThing)
    }

    fn check_output(&self, td: &Structure, request: &Request, value: Option<&Value>) -> Result<()> {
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
pub(super) enum Payload<'a> {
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Validation {
    Incomplete,
    Complete,
    Failed(Failure),
}

pub struct Stream {
    call: runtime::Exchange,
    body: Box<dyn Body>,
    response: ResponseId,
    validation: Validation,
}

impl Stream {
    pub fn new(
        call: runtime::Exchange,
        body: Box<dyn Body>,
        additional: Option<usize>,
    ) -> Outcome<Self> {
        let response = call.path.response(additional).map_err(Error::accepted)?;
        call.owner.check().map_err(|cause| response.failed(cause))?;
        Ok(Self {
            call,
            body,
            response,
            validation: Validation::Incomplete,
        })
    }

    pub(super) fn belongs_to(&self, owner: &Arc<runtime::Access>) -> bool {
        Arc::ptr_eq(owner, &self.call.owner)
    }
    pub fn response(&self) -> &ResponseId {
        &self.response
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
            .admit()
            .map_err(|cause| self.response.failed(cause))?;
        // An interrupted read cannot certify the rest of the body.
        self.validation = Validation::Failed(Failure::Cancelled);
        let chunk = self.body.read(into).await.map_err(|cause| {
            self.validation = Validation::Failed(cause);
            self.response.failed(cause)
        })?;
        if matches!(chunk,Chunk::Bytes(n) if n>into.len()) {
            self.validation = Validation::Failed(Failure::InvalidData);
            return Err(self.response.failed(Failure::InvalidData));
        }
        self.validation = match chunk {
            Chunk::End => Validation::Complete,
            Chunk::Bytes(_) => Validation::Incomplete,
        };
        Ok(chunk)
    }
}
