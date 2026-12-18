//! Data direction belongs to the WoT operation. Wire branch recognition
//! belongs to the binding. The selected representation belongs to a codec.
use super::binding::PreparedForm;
use super::description::{Affordance, Interface, Schema};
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
            Some(Affordance::Property { schema, .. }) => Ok(schema),
            _ => Err(Failure::InvalidData),
        }
    }

    pub fn check_occurrence(&self, event: bool, occurrence: &Occurrence) -> Result<()> {
        let schema = if event {
            match self.events.get(&occurrence.member).map(|i| &i.kind) {
                Some(Affordance::Event { data, .. }) => data.as_ref(),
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
            if schema.read_only {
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
                    Affordance::Action { input, .. } => input,
                    Affordance::Event { subscription, .. } => subscription,
                    _ => return Err(Failure::InvalidData),
                };
                optional(schema.as_ref(), input.as_ref(), ToThing)
            }
            Request::SubscribeAll(inputs) => {
                for (name, event) in &td.events {
                    if let Affordance::Event { subscription, .. } = &event.kind {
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
        let check = |item: &super::description::Interaction, value: Option<&Value>| {
            let Affordance::Event { cancellation, .. } = &item.kind else {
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
                for (name, item) in &td.events {
                    check(item, inputs.and_then(|values| values.get(name)))?;
                }
                Ok(())
            }
            _ if input.is_none() => Ok(()),
            _ => Err(Failure::InvalidData),
        }
    }

    /// The protocol has identified the alternative before body acquisition.
    /// Keep that classification even if collection or decoding fails.
    pub fn reply(
        &self,
        td: &Interface,
        request: &Request,
        additional: Option<usize>,
        bytes: Result<Option<&[u8]>>,
        effect: Effect,
    ) -> Outcome<Reply> {
        let (branch, repr, schema) = match additional {
            None => (Branch::Primary, &self.primary, None),
            Some(index) => {
                let response = &self.form.additional[index];
                (
                    Branch::Additional {
                        index,
                        success: response.success,
                    },
                    &self.additional[index],
                    response.schema.as_ref().map(|name| &td.schemas[name]),
                )
            }
        };
        let failure = |cause| Error {
            cause,
            effect,
            branch: Some(branch),
        };
        let value = bytes
            .map_err(failure)?
            .map(|body| repr.codec.decode(body, &repr.media_type))
            .transpose()
            .map_err(failure)?;
        match schema {
            Some(s) => optional(Some(s), value.as_ref(), Direction::FromThing),
            None => self.check_output(td, request, value.as_ref()),
        }
        .map_err(failure)?;
        Ok(Reply { branch, value })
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
            Request::Invoke { .. } => {
                if let Some(Affordance::Action {
                    output,
                    synchronous: Some(true),
                    ..
                }) = td.interaction(&self.key).map(|i| &i.kind)
                {
                    return optional(output.as_ref(), value, FromThing);
                }
                // An asynchronous acknowledgement has the binding's status
                // representation. The Action output applies to the final result.
                Ok(())
            }
            _ => Ok(()),
        }
    }
}
