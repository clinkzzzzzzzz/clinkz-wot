//! Admission has no dependency on a Servient, installed protocols or credentials.
use super::*;
use crate::Target;

pub struct Document {
    pub bytes: Arc<[u8]>,
    pub retrieved_from: Option<Name>,
}

pub struct Page {
    pub documents: Vec<Document>,
    pub next: Option<Name>,
}

/// Retrieval policy applies separately to every URL, including directory
/// continuations. A discovery result confers no authority to interact.
pub trait Discovery {
    fn retrieve(&self, url: Name) -> BoxFuture<'_, Result<Document>>;
    fn list(&self, directory_or_next: Name) -> BoxFuture<'_, Result<Page>>;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Edition {
    Td10,
    Td11,
}

/// Common source terms with original spelling, including nested extensions.
/// The original tree has slots for identity and each Form's address and
/// extension terms. Serialization fills those slots from the admitted TD.
#[derive(PartialEq, Eq)]
pub struct Vocabulary {
    pub root: Map<Value>,
    pub contexts: Map<Value>,
}

#[derive(PartialEq, Eq)]
pub struct Schema {
    pub terms: Map<Value>,
    pub alternatives: Vec<Schema>,
    pub properties: Map<Schema>,
    pub items: Vec<Schema>,
    pub read_only: bool,
    pub write_only: bool,
}

#[derive(PartialEq, Eq)]
pub enum SecurityScheme {
    Scheme {
        scheme: Name,
        parameters: Map<Value>,
    },
    AllOf(Vec<Name>),
    OneOf(Vec<Name>),
}

#[derive(PartialEq, Eq)]
pub struct Link {
    pub href: Name,
    pub rel: Name,
    pub media_type: Option<Name>,
}

#[derive(PartialEq, Eq)]
pub struct ExpectedResponse {
    pub media_type: Name,
    pub schema: Option<Name>,
    pub success: bool,
    pub terms: Map<Value>,
}

#[derive(PartialEq, Eq)]
pub struct Form {
    /// Index in document order. One Form can supply several operations.
    pub index: usize,
    pub operations: Option<Vec<Operation>>,
    pub media_type: Name,
    pub coding: Option<Name>,
    pub subprotocol: Option<Name>,
    pub security: Option<Vec<Name>>,
    pub scopes: Vec<Name>,
    pub response: ExpectedResponse,
    pub additional: Vec<ExpectedResponse>,
}

/// The entire Form extension vocabulary travels with the actual href.
/// Each binding decides which values change the mapping or only the target.
#[derive(Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub href: Name,
    pub terms: Arc<Map<Value>>,
}

#[derive(PartialEq, Eq)]
pub enum Affordance {
    Property {
        schema: Schema,
        observable: bool,
    },
    Action {
        input: Option<Schema>,
        output: Option<Schema>,
        safe: bool,
        idempotent: bool,
        synchronous: Option<bool>,
    },
    Event {
        subscription: Option<Schema>,
        data: Option<Schema>,
        data_response: Option<Schema>,
        cancellation: Option<Schema>,
    },
}

#[derive(PartialEq, Eq)]
pub struct Interaction {
    pub kind: Affordance,
    pub variables: Map<Schema>,
    pub forms: Vec<Arc<Form>>,
    pub terms: Map<Value>,
}

#[derive(PartialEq, Eq)]
pub struct Interface {
    pub edition: Edition,
    pub vocabulary: Vocabulary,
    pub profiles: Vec<Name>,
    pub links: Vec<Link>,
    pub schemas: Map<Schema>,
    pub security_definitions: Map<SecurityScheme>,
    pub security: Vec<Name>,
    pub variables: Map<Schema>,
    pub properties: Map<Interaction>,
    pub actions: Map<Interaction>,
    pub events: Map<Interaction>,
    pub forms: Vec<Arc<Form>>,
    operations: BTreeMap<Key, Vec<Arc<Form>>>,
}

impl Interface {
    pub fn operations(&self) -> &BTreeMap<Key, Vec<Arc<Form>>> {
        &self.operations
    }

    pub fn declarations(&self) -> impl Iterator<Item = crate::FormOp<'_>> + Clone {
        self.operations.iter().flat_map(|(key, forms)| {
            forms.iter().map(move |form| crate::FormOp {
                name: key.name.as_deref(),
                op: key.op,
                form: form.index,
            })
        })
    }

    pub fn interaction(&self, key: &Key) -> Option<&Interaction> {
        let name = key.name.as_ref()?;
        match key.op.target() {
            Target::Property => self.properties.get(name),
            Target::Action => self.actions.get(name),
            Target::Event => self.events.get(name),
            Target::Thing => None,
        }
    }

    pub fn variable(&self, key: &Key, name: &str) -> Option<&Schema> {
        self.interaction(key)
            .and_then(|a| a.variables.get(name))
            .or_else(|| self.variables.get(name))
    }

    pub fn requirements<'a>(&'a self, form: &'a Form) -> &'a [Name] {
        form.security.as_deref().unwrap_or(&self.security)
    }

    fn index(&mut self) -> Result<()> {
        use Operation::*;
        let mut index = BTreeMap::<Key, Vec<Arc<Form>>>::new();
        let mut add = |name: Option<&Name>, target, forms: &[Arc<Form>], defaults: &[Operation]| {
            for form in forms {
                let ops = form.operations.as_deref().unwrap_or(defaults);
                if ops.is_empty() {
                    return Err(Failure::InvalidDescription);
                }
                for &op in ops {
                    if op.target() != target {
                        return Err(Failure::InvalidDescription);
                    }
                    index
                        .entry(Key {
                            op,
                            name: name.cloned(),
                        })
                        .or_default()
                        .push(form.clone());
                }
            }
            Ok(())
        };
        for (name, a) in &self.properties {
            let Affordance::Property { schema, .. } = &a.kind else {
                return Err(Failure::InvalidDescription);
            };
            let defaults: &[Operation] = match (schema.read_only, schema.write_only) {
                (true, false) => &[ReadProperty],
                (false, true) => &[WriteProperty],
                (false, false) => &[ReadProperty, WriteProperty],
                (true, true) => return Err(Failure::InvalidDescription),
            };
            add(Some(name), Target::Property, &a.forms, defaults)?;
        }
        for (name, a) in &self.actions {
            add(Some(name), Target::Action, &a.forms, &[InvokeAction])?;
        }
        for (name, a) in &self.events {
            add(
                Some(name),
                Target::Event,
                &a.forms,
                &[SubscribeEvent, UnsubscribeEvent],
            )?;
        }
        add(None, Target::Thing, &self.forms, &[])?;
        self.operations = index;
        Ok(())
    }
}

/// All relative references are interpreted with this instance's base.
#[derive(Clone)]
pub struct Identity {
    pub id: Option<Name>,
    pub title: Name,
    pub base: Option<Name>,
    pub retrieved_from: Option<Name>,
}

impl Identity {
    pub fn base_scheme(&self) -> Option<&str> {
        self.base
            .as_deref()
            .or(self.retrieved_from.as_deref())
            .and_then(|uri| uri.split_once(':'))
            .map(|(scheme, _)| scheme)
    }
}

#[derive(Clone)]
pub struct ThingDescription {
    pub(crate) interface: Arc<Interface>,
    identity: Identity,
    endpoints: Arc<[Endpoint]>,
}

impl ThingDescription {
    pub fn interface(&self) -> &Interface {
        &self.interface
    }
    pub fn identity(&self) -> &Identity {
        &self.identity
    }
    pub fn serialize(&self) -> Result<Vec<u8>> {
        todo!("restore identity, all hrefs and scoped extension terms into preserved source slots")
    }

    pub fn endpoints(&self) -> &[Endpoint] {
        &self.endpoints
    }
    pub fn endpoint(&self, form: &Form) -> &Endpoint {
        &self.endpoints[form.index]
    }

    /// Controlled fleet construction. Substituting an address still requires
    /// validating the resulting complete document, including template scope.
    pub fn specialize(&self, identity: Identity, endpoints: Arc<[Endpoint]>) -> Result<Self> {
        if endpoints.len() != self.endpoints.len() {
            return Err(Failure::InvalidDescription);
        }
        let td = Self {
            interface: self.interface.clone(),
            identity,
            endpoints,
        };
        td.validate_instance()?;
        Ok(td)
    }

    fn validate_instance(&self) -> Result<()> {
        validate_identity(&self.interface, &self.identity)?;
        for (key, forms) in self.interface.operations() {
            for form in forms {
                validate_endpoint(self, key, self.endpoint(form))?;
            }
        }
        Ok(())
    }

    /// Independently admitted descriptions can share structurally equal
    /// semantics. Preserve every individual endpoint and the original identity.
    pub(crate) fn share(&mut self, common: &Arc<Interface>) -> Result<()> {
        if !Arc::ptr_eq(&self.interface, common) && self.interface != *common {
            return Err(Failure::Conflict);
        }
        self.interface = common.clone();
        Ok(())
    }
}

fn validate_endpoint(td: &ThingDescription, key: &Key, endpoint: &Endpoint) -> Result<()> {
    todo!("check href, variable declarations, context and extension grammar for this edition")
}

pub struct ThingModel {
    partial: Map<Value>,
    origin: Option<Name>,
}

impl ThingModel {
    pub fn terms(&self) -> &Map<Value> {
        &self.partial
    }
}

pub struct InstanceSpec {
    pub identity: Option<Identity>,
    pub substitutions: Map<Value>,
    pub optional_affordances: Vec<Name>,
    pub communication: Vec<Map<Value>>,
}

pub struct Processor {
    pub max_document_bytes: usize,
    pub max_depth: usize,
    pub contexts: Map<Value>,
    pub models: Map<ThingModel>,
}

impl Processor {
    pub fn admit(&self, input: Document) -> Result<ThingDescription> {
        self.interpret(self.parse(&input.bytes)?, input.retrieved_from)
    }

    pub fn model(&self, input: Document) -> Result<ThingModel> {
        let partial = self.parse(&input.bytes)?;
        self.validate_model(&partial)?;
        Ok(ThingModel {
            partial,
            origin: input.retrieved_from,
        })
    }

    pub fn instantiate(
        &self,
        model: &ThingModel,
        instance: InstanceSpec,
    ) -> Result<ThingDescription> {
        let expanded = self.expand(&model.partial, model.origin.as_deref())?;
        let partial = specialize(
            expanded,
            instance.substitutions,
            instance.optional_affordances,
        )?;
        let complete = complete(partial, instance.identity, instance.communication)?;
        self.interpret(complete, None)
    }

    fn interpret(&self, root: Map<Value>, origin: Option<Name>) -> Result<ThingDescription> {
        let (mut interface, identity, endpoints) = self.project(root, origin)?;
        interface.index()?;
        validate_graph(&interface)?;
        let td = ThingDescription {
            interface: Arc::new(interface),
            identity,
            endpoints,
        };
        td.validate_instance()?;
        Ok(td)
    }

    fn parse(&self, bytes: &[u8]) -> Result<Map<Value>> {
        if bytes.len() > self.max_document_bytes {
            return Err(Failure::Capacity);
        }
        todo!("strict JSON, duplicate keys, depth and numeric precision")
    }

    fn project(
        &self,
        root: Map<Value>,
        origin: Option<Name>,
    ) -> Result<(Interface, Identity, Arc<[Endpoint]>)> {
        todo!(
            "recognize edition and contexts, check all required terms and types, project every section and apply edition defaults including response media and success"
        )
    }

    fn validate_model(&self, partial: &Map<Value>) -> Result<()> {
        todo!("TM grammar including optional pointers and placeholders")
    }

    fn expand(&self, model: &Map<Value>, origin: Option<&str>) -> Result<Map<Value>> {
        todo!(
            "resolve tm:extends and tm:ref from the supplied catalog, retain contexts, reject cycles, apply merge patches"
        )
    }
}

fn specialize(
    model: Map<Value>,
    substitutions: Map<Value>,
    optional: Vec<Name>,
) -> Result<Map<Value>> {
    todo!("retain required and selected affordances, substitute values, remove TM markers")
}

fn complete(
    partial: Map<Value>,
    identity: Option<Identity>,
    communication: Vec<Map<Value>>,
) -> Result<Map<Value>> {
    todo!(
        "apply instance metadata and fill missing forms and security from publisher contributions or provisioning"
    )
}

fn validate_graph(interface: &Interface) -> Result<()> {
    if interface.security.is_empty() {
        return Err(Failure::InvalidDescription);
    }
    for names in std::iter::once(&interface.security).chain(
        interface
            .security_definitions
            .values()
            .filter_map(|s| match s {
                SecurityScheme::OneOf(v) | SecurityScheme::AllOf(v) => Some(v),
                _ => None,
            }),
    ) {
        for name in names {
            if !interface.security_definitions.contains_key(name) {
                return Err(Failure::InvalidDescription);
            }
        }
    }
    for forms in interface.operations.values() {
        for form in forms {
            for name in interface.requirements(form) {
                if !interface.security_definitions.contains_key(name) {
                    return Err(Failure::InvalidDescription);
                }
            }
            for response in &form.additional {
                if let Some(schema) = &response.schema
                    && !interface.schemas.contains_key(schema)
                {
                    return Err(Failure::InvalidDescription);
                }
            }
        }
    }
    todo!(
        "check schema constraints, presence and access flags on every affordance and cycles in all security definitions"
    )
}

fn validate_identity(interface: &Interface, identity: &Identity) -> Result<()> {
    todo!(
        "check instance fields and resolution of relative references against base and retrieval URI"
    )
}
