//! Admission has no dependency on a Servient, installed protocols or credentials.
use super::*;
use crate::Target;

pub struct Document {
    pub bytes: Arc<[u8]>,
    pub retrieved_from: Option<Name>,
}

pub struct Page {
    pub documents: Vec<Document>,
    /// Already resolved against this response location. Reapply retrieval
    /// policy on every hop and bound pages independently of document size.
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

/// Ordinary variable declarations and Forms live at one of these four scopes.
/// Names from different affordance maps may coincide.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Scope {
    Thing,
    Property(Name),
    Action(Name),
    Event(Name),
}

impl Scope {
    fn name(&self) -> Option<&Name> {
        match self {
            Self::Thing => None,
            Self::Property(n) | Self::Action(n) | Self::Event(n) => Some(n),
        }
    }
    fn target(&self) -> Target {
        match self {
            Self::Thing => Target::Thing,
            Self::Property(_) => Target::Property,
            Self::Action(_) => Target::Action,
            Self::Event(_) => Target::Event,
        }
    }
}

/// Borrow these effective terms via Form. The source still records omissions.
#[derive(PartialEq, Eq)]
pub struct FormTerms {
    pub scope: Scope,
    pub operations: Vec<Operation>,
    pub media_type: Name,
    pub coding: Option<Name>,
    pub subprotocol: Option<Name>,
    pub declared_security: Option<Vec<Name>>,
    pub scopes: Vec<Name>,
    pub response: ExpectedResponse,
    pub additional: Vec<ExpectedResponse>,
}

#[derive(PartialEq, Eq)]
pub(super) struct OccurrenceTerms {
    pub href: Name,
    pub scheme: Name, // effective scheme including base and retrieval context
    pub declared: Map<Value>,
    pub expanded: Map<Value>,          // scoped vocabulary by expanded IRI
    pub ordinary_variables: Vec<Name>, // template references, excluding security parameters
}

#[derive(PartialEq, Eq)]
pub enum AffordanceKind {
    Property {
        schema: Arc<Schema>,
        observable: bool,
    },
    Action {
        input: Option<Arc<Schema>>,
        output: Option<Arc<Schema>>,
        safe: bool,
        idempotent: bool,
        synchronous: Option<bool>,
    },
    Event {
        subscription: Option<Arc<Schema>>,
        data: Option<Arc<Schema>>,
        data_response: Option<Arc<Schema>>,
        cancellation: Option<Arc<Schema>>,
    },
}

#[derive(PartialEq, Eq)]
pub struct InteractionAffordance {
    pub kind: AffordanceKind,
    pub variables: Map<Schema>,
    pub terms: Map<Value>,
}

/// Private storage. Structural equality can share semantics and indexing.
/// It says nothing about the suitability of a binding.
#[derive(PartialEq, Eq)]
pub(crate) struct Structure {
    pub edition: Edition,
    pub contexts: Map<Value>, // resolved catalog entries actually used during projection
    pub profiles: Vec<Name>,
    pub links: Vec<Link>,
    pub schemas: Map<Schema>,
    pub security_definitions: Map<SecurityScheme>,
    pub security: Vec<Name>,
    pub variables: Map<Schema>,
    pub properties: Map<InteractionAffordance>,
    pub actions: Map<InteractionAffordance>,
    pub events: Map<InteractionAffordance>,
    pub forms: Vec<FormTerms>,
    pub operations: BTreeMap<Key, Vec<usize>>,
}

impl Structure {
    pub(super) fn interaction(&self, key: &Key) -> Option<&InteractionAffordance> {
        let name = key.name.as_ref()?;
        match key.op.target() {
            Target::Property => self.properties.get(name),
            Target::Action => self.actions.get(name),
            Target::Event => self.events.get(name),
            Target::Thing => None,
        }
    }

    fn index(&mut self) -> Result<()> {
        use Operation::*;
        self.operations.clear();
        for (slot, form) in self.forms.iter_mut().enumerate() {
            // Only omission reaches here empty. Reject an explicit empty array
            // during projection. Apply defaults before splitting by operation.
            if form.operations.is_empty() {
                form.operations = match &form.scope {
                    Scope::Property(name) => {
                        let Some(AffordanceKind::Property { schema, .. }) =
                            self.properties.get(name).map(|a| &a.kind)
                        else {
                            return Err(Failure::InvalidDescription);
                        };
                        match (self.edition, schema.read_only, schema.write_only) {
                            (Edition::Td10, ..) | (_, false, false) => {
                                vec![ReadProperty, WriteProperty]
                            }
                            (_, true, false) => vec![ReadProperty],
                            (_, false, true) => vec![WriteProperty],
                            _ => return Err(Failure::InvalidDescription),
                        }
                    }
                    Scope::Action(_) => vec![InvokeAction],
                    Scope::Event(_) if self.edition == Edition::Td10 => vec![SubscribeEvent],
                    Scope::Event(_) => vec![SubscribeEvent, UnsubscribeEvent],
                    Scope::Thing => return Err(Failure::InvalidDescription),
                };
            }
            for &op in &form.operations {
                let new = matches!(
                    op,
                    QueryAction
                        | CancelAction
                        | ObserveAllProperties
                        | UnobserveAllProperties
                        | SubscribeAllEvents
                        | UnsubscribeAllEvents
                        | QueryAllActions
                );
                if op.target() != form.scope.target() || (new && self.edition == Edition::Td10) {
                    return Err(Failure::InvalidDescription);
                }
                let key = Key {
                    op,
                    name: form.scope.name().cloned(),
                };
                let slots = self.operations.entry(key).or_default();
                if slots.last() != Some(&slot) {
                    slots.push(slot);
                }
            }
        }
        Ok(())
    }
}

/// All relative references are interpreted with this instance's base.
#[derive(Clone, PartialEq, Eq)]
pub struct Metadata {
    pub id: Option<Name>,
    pub title: Name,
    pub base: Option<Name>,
    pub retrieved_from: Option<Name>,
}

#[derive(PartialEq, Eq)]
struct Individual {
    structure: Arc<Structure>,
    metadata: Metadata,
    source: Map<Value>,
    forms: Vec<OccurrenceTerms>,
}

/// The unit of admission. No caller can supply a foreign Form or a raw slot.
#[derive(Clone)]
pub struct ThingDescription(Arc<Individual>);

#[derive(Clone, Copy)]
pub struct Form<'a> {
    td: &'a ThingDescription,
    pub(super) slot: usize,
}

impl std::ops::Deref for Form<'_> {
    type Target = FormTerms;
    fn deref(&self) -> &FormTerms {
        &self.td.structure().forms[self.slot]
    }
}

impl<'a> Form<'a> {
    pub fn description(self) -> &'a ThingDescription {
        self.td
    }
    pub fn href(self) -> &'a str {
        &self.td.0.forms[self.slot].href
    }
    pub fn scheme(self) -> &'a str {
        &self.td.0.forms[self.slot].scheme
    }
    pub fn declared(self) -> &'a Map<Value> {
        &self.td.0.forms[self.slot].declared
    }
    pub fn expanded(self) -> &'a Map<Value> {
        &self.td.0.forms[self.slot].expanded
    }
    pub fn variables(self) -> &'a [Name] {
        &self.td.0.forms[self.slot].ordinary_variables
    }
    pub fn affordance(self) -> Option<&'a InteractionAffordance> {
        self.td.affordance(&self.scope)
    }
    /// All references apply together. Each may itself name a combination.
    pub fn security(self) -> &'a [Name] {
        let s = self.td.structure();
        s.forms[self.slot]
            .declared_security
            .as_deref()
            .unwrap_or(&s.security)
    }
    /// The current structured path validates ordinary values against the TD
    /// before handoff. A protected body needs a distinct application schema.
    /// Conservatively decline even a nested alternative with that overlap.
    pub fn has_body_security(self) -> Result<bool> {
        let mut pending: Vec<_> = self.security().iter().collect();
        let mut visited = std::collections::BTreeSet::new();
        while let Some(name) = pending.pop() {
            if !visited.insert(name) {
                continue;
            }
            match self
                .td
                .security_definitions()
                .get(name)
                .ok_or(Failure::InvalidDescription)?
            {
                SecurityScheme::Scheme { parameters, .. } => {
                    if matches!(parameters.get("in"), Some(Value::Text(v)) if v.as_ref() == "body")
                    {
                        return Ok(true);
                    }
                }
                SecurityScheme::AllOf(names) | SecurityScheme::OneOf(names) => {
                    pending.extend(names)
                }
            }
        }
        Ok(false)
    }
    pub(crate) fn declaration(self, op: Operation) -> crate::FormOp<'a> {
        let scope = &self.td.structure().forms[self.slot].scope;
        crate::FormOp {
            name: scope.name().map(AsRef::as_ref),
            op,
            form: self.slot,
        }
    }
}

impl ThingDescription {
    pub(crate) fn structure(&self) -> &Structure {
        &self.0.structure
    }
    pub(crate) fn form(&self, slot: usize) -> Form<'_> {
        Form { td: self, slot }
    }
    pub(super) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    pub fn edition(&self) -> Edition {
        self.structure().edition
    }
    pub fn source(&self) -> &Map<Value> {
        &self.0.source
    }
    /// Resolved context documents used by this TD, indexed by absolute URI.
    /// Interpret them together with the inline contexts at each source node.
    pub fn contexts(&self) -> &Map<Value> {
        &self.structure().contexts
    }
    pub fn metadata(&self) -> &Metadata {
        &self.0.metadata
    }
    pub fn profiles(&self) -> &[Name] {
        &self.structure().profiles
    }
    pub fn links(&self) -> &[Link] {
        &self.structure().links
    }
    pub fn schemas(&self) -> &Map<Schema> {
        &self.structure().schemas
    }
    pub fn variables(&self) -> &Map<Schema> {
        &self.structure().variables
    }
    pub fn security(&self) -> &[Name] {
        &self.structure().security
    }
    pub fn security_definitions(&self) -> &Map<SecurityScheme> {
        &self.structure().security_definitions
    }
    pub fn properties(&self) -> &Map<InteractionAffordance> {
        &self.structure().properties
    }
    pub fn actions(&self) -> &Map<InteractionAffordance> {
        &self.structure().actions
    }
    pub fn events(&self) -> &Map<InteractionAffordance> {
        &self.structure().events
    }
    pub fn affordance(&self, scope: &Scope) -> Option<&InteractionAffordance> {
        match scope {
            Scope::Thing => None,
            Scope::Property(n) => self.properties().get(n),
            Scope::Action(n) => self.actions().get(n),
            Scope::Event(n) => self.events().get(n),
        }
    }
    pub fn variable<'a>(&'a self, scope: &Scope, name: &str) -> Result<(Scope, &'a Schema)> {
        if let Some(schema) = self.affordance(scope).and_then(|a| a.variables.get(name)) {
            Ok((scope.clone(), schema))
        } else {
            Ok((
                Scope::Thing,
                self.variables().get(name).ok_or(Failure::InvalidData)?,
            ))
        }
    }
    pub fn forms(&self) -> impl Iterator<Item = Form<'_>> {
        (0..self.0.forms.len()).map(|slot| self.form(slot))
    }
    pub fn root_forms(&self) -> impl Iterator<Item = Form<'_>> {
        self.forms().filter(|f| f.scope == Scope::Thing)
    }
    pub fn forms_at(&self, scope: Scope) -> impl Iterator<Item = Form<'_>> {
        self.forms().filter(move |f| f.scope == scope)
    }
    pub fn operations(&self) -> impl Iterator<Item = (&Key, Form<'_>)> {
        self.structure()
            .operations
            .iter()
            .flat_map(move |(key, slots)| slots.iter().map(move |&slot| (key, self.form(slot))))
    }
    pub fn serialize(&self) -> Result<Vec<u8>> {
        todo!("serialize the preserved semantic source, including scoped terms")
    }
    pub fn fixed(&self) -> Fixed {
        Fixed {
            td: self.clone(),
            values: BTreeMap::new(),
            required: BTreeMap::new(),
        }
    }
    pub fn draft(&self) -> Draft {
        Draft {
            root: self.source().clone(),
            inherited: None,
        }
    }
}

/// An assignment to existing declarations in this exact TD. A call may
/// repeat a fixed value. It cannot substitute another one.
pub struct Fixed {
    pub(super) td: ThingDescription,
    values: BTreeMap<Scope, Map<Value>>,
    required: BTreeMap<Key, std::collections::BTreeSet<(Scope, Name)>>,
}

impl Fixed {
    /// Compare the interpreted source, context, operands and requirements.
    /// Active attachment identity still uses the original owner.
    pub(crate) fn same_inputs(&self, other: &Self) -> bool {
        self.td.0 == other.td.0 && self.values == other.values && self.required == other.required
    }
    pub(crate) fn constrained(&self) -> bool {
        !self.values.is_empty() || !self.required.is_empty()
    }

    pub fn description(&self) -> &ThingDescription {
        &self.td
    }
    pub fn set(&mut self, scope: Scope, name: Name, value: Value) -> Result<()> {
        let schema = match &scope {
            Scope::Thing => self.td.variables().get(&name),
            _ => self
                .td
                .affordance(&scope)
                .and_then(|a| a.variables.get(&name)),
        }
        .ok_or(Failure::InvalidData)?;
        schema.check(data::Direction::ToThing, &value)?;
        let map = self.values.entry(scope).or_default();
        if map.contains_key(&name) {
            return Err(Failure::Conflict);
        }
        map.insert(name, value);
        Ok(())
    }
    /// Require the selected mapping to preserve this fixed resource on
    /// this operation, including an alias or a control using an issued token.
    pub fn require(&mut self, key: Key, scope: Scope, name: Name) -> Result<()> {
        if self.get(&scope, &name).is_none() || !self.td.structure().operations.contains_key(&key) {
            return Err(Failure::InvalidData);
        }
        self.required.entry(key).or_default().insert((scope, name));
        Ok(())
    }
    pub fn requirements(&self, key: &Key) -> impl Iterator<Item = &(Scope, Name)> {
        self.required.get(key).into_iter().flatten()
    }

    pub fn get(&self, scope: &Scope, name: &str) -> Option<&Value> {
        self.values.get(scope)?.get(name)
    }
    pub(super) fn merge(&self, form: Form<'_>, args: &mut Map<Value>) -> Result<()> {
        if !self.td.same(form.td) {
            return Err(Failure::Conflict);
        }
        if args.keys().any(|n| !form.variables().contains(n)) {
            return Err(Failure::InvalidData);
        }
        for name in form.variables() {
            let (scope, schema) = self.td.variable(&form.scope, name)?;
            if let Some(fixed) = self.get(&scope, name) {
                if args.get(name).is_some_and(|v| v != fixed) {
                    return Err(Failure::Conflict);
                }
                args.insert(name.clone(), fixed.clone());
            }
            if let Some(v) = args.get(name) {
                schema.check(data::Direction::ToThing, v)?;
            }
        }
        Ok(())
    }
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

/// A single model occurrence. Optional selections are the model's JSON
/// Pointers. Composition into several linked Things uses several drafts.
pub struct Choices {
    pub substitutions: Map<Value>,
    pub optional: Vec<Name>,
}

/// An ordinary TD tree under construction. Authors may append to the actual
/// forms array, complete one partial Form or deliberately edit a declaration.
/// A draft confers no right to consume, mount or provision anything.
pub struct Draft {
    root: Map<Value>,
    inherited: Option<Derivation>,
}

impl Draft {
    pub fn root_mut(&mut self) -> &mut Map<Value> {
        &mut self.root
    }
    pub fn forms_mut(&mut self, scope: Scope) -> Result<&mut Vec<Value>> {
        let mut node = &mut self.root;
        let child = match scope {
            Scope::Thing => None,
            Scope::Property(n) => Some(("properties", n)),
            Scope::Action(n) => Some(("actions", n)),
            Scope::Event(n) => Some(("events", n)),
        };
        if let Some((section, n)) = child {
            let Some(Value::Object(map)) = node.get_mut(section) else {
                return Err(Failure::InvalidDescription);
            };
            let Some(Value::Object(a)) = map.get_mut(&n) else {
                return Err(Failure::InvalidDescription);
            };
            node = a;
        }
        match node
            .entry("forms".into())
            .or_insert_with(|| Value::Array(vec![]))
        {
            Value::Array(forms) => Ok(forms),
            _ => Err(Failure::InvalidDescription),
        }
    }
}

/// Expansion records inherited semantic obligations at their final scoped
/// pointers, including the origin and context of EACH imported occurrence.
/// A new deployment-relative endpoint has no inherited absolute target.
struct Derivation {
    partial: Map<Value>,
    origins: Map<Vec<Provenance>>, // more than one constraint can survive a merge
}
struct Provenance {
    source: Option<Name>,
    contexts: Map<Value>,
    resolved_reference: Option<Name>,
}

pub struct Processor {
    pub max_document_bytes: usize,
    pub max_depth: usize,
    pub contexts: Map<Value>,
    pub models: Map<ThingModel>,
}

impl Processor {
    pub fn admit(&self, input: Document) -> Result<ThingDescription> {
        self.interpret(self.parse(&input.bytes)?, input.retrieved_from, None)
    }

    pub fn model(&self, input: Document) -> Result<ThingModel> {
        let partial = self.parse(&input.bytes)?;
        self.validate_model(&partial)?;
        Ok(ThingModel {
            partial,
            origin: input.retrieved_from,
        })
    }

    pub fn derive_partial(&self, model: &ThingModel, choices: Choices) -> Result<Draft> {
        let expanded = self.expand(&model.partial, model.origin.as_deref())?;
        let inherited = specialize(expanded, choices.substitutions, choices.optional)?;
        Ok(Draft {
            root: inherited.partial.clone(),
            inherited: Some(inherited),
        })
    }

    /// Use the final document URI for relative references. A prototype is a
    /// storage hint only. Every edit goes through full independent admission.
    pub fn complete(
        &self,
        draft: Draft,
        uri: Option<Name>,
        prototype: Option<&ThingDescription>,
    ) -> Result<ThingDescription> {
        let td = self.interpret(draft.root, uri, prototype)?;
        if let Some(original) = draft.inherited {
            self.check_derivation(&original, &td)?;
        }
        Ok(td)
    }

    fn check_derivation(&self, inherited: &Derivation, completed: &ThingDescription) -> Result<()> {
        for (pointer, origins) in &inherited.origins {
            for origin in origins {
                self.compare_meaning(pointer, origin, completed)?;
            }
        }
        todo!(
            "preserve required model constraints, contexts and security across edits and composition"
        )
    }

    fn compare_meaning(
        &self,
        _pointer: &str,
        origin: &Provenance,
        completed: &ThingDescription,
    ) -> Result<()> {
        let _from = (&origin.source, &origin.contexts, &origin.resolved_reference);
        let _to = (
            completed.metadata(),
            completed.contexts(),
            completed.source(),
        );
        todo!(
            "compare inherited terms under both scopes and bases, including moved or ambiguous references"
        )
    }

    fn interpret(
        &self,
        source: Map<Value>,
        origin: Option<Name>,
        prototype: Option<&ThingDescription>,
    ) -> Result<ThingDescription> {
        let (mut structure, metadata, forms) = self.project(&source, origin)?;
        structure.index()?;
        let td = assemble(structure, metadata, forms, source, prototype)?;
        validate_graph(&td)?;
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
        _root: &Map<Value>,
        _origin: Option<Name>,
    ) -> Result<(Structure, Metadata, Vec<OccurrenceTerms>)> {
        todo!(
            "project every scope in order, resolve contexts and base, reject empty op, apply response defaults, distinguish ordinary and protected URI variables"
        )
    }

    fn validate_model(&self, _partial: &Map<Value>) -> Result<()> {
        todo!("TM grammar including optional pointers and placeholders")
    }

    fn expand(&self, _model: &Map<Value>, _origin: Option<&str>) -> Result<Derivation> {
        todo!(
            "resolve tm:extends and tm:ref from the supplied catalog, retain contexts, reject cycles, apply merge patches"
        )
    }
}

fn specialize(
    _model: Derivation,
    _substitutions: Map<Value>,
    _optional: Vec<Name>,
) -> Result<Derivation> {
    todo!("retain required and selected affordances, substitute values, remove TM markers")
}

fn assemble(
    structure: Structure,
    metadata: Metadata,
    forms: Vec<OccurrenceTerms>,
    source: Map<Value>,
    prototype: Option<&ThingDescription>,
) -> Result<ThingDescription> {
    if forms.len() != structure.forms.len() {
        return Err(Failure::InvalidDescription);
    }
    let structure = match prototype {
        Some(other) if other.structure() == &structure => other.0.structure.clone(),
        _ => Arc::new(structure),
    };
    Ok(ThingDescription(Arc::new(Individual {
        structure,
        metadata,
        source,
        forms,
    })))
}

fn validate_graph(td: &ThingDescription) -> Result<()> {
    let s = td.structure();
    let check = |names: &[Name]| {
        if names.is_empty()
            || names
                .iter()
                .any(|name| !s.security_definitions.contains_key(name))
        {
            Err(Failure::InvalidDescription)
        } else {
            Ok(())
        }
    };
    check(&s.security)?;
    for scheme in s.security_definitions.values() {
        if let SecurityScheme::AllOf(v) | SecurityScheme::OneOf(v) = scheme {
            check(v)?;
        }
    }
    for f in td.forms() {
        check(f.security())?;
        for response in &f.additional {
            if response
                .schema
                .as_ref()
                .is_some_and(|n| !s.schemas.contains_key(n))
            {
                return Err(Failure::InvalidDescription);
            }
        }
    }
    todo!(
        "validate metadata, schemas, access flags, security cycles and locations, templates and reference resolution under the selected edition"
    )
}

#[cfg(any(test, feature = "fixtures"))]
#[path = "fixtures.rs"]
pub mod fixtures;

#[cfg(test)]
#[path = "scenarios.rs"]
mod scenarios;
