//! Hand-built projections only for tests and separately compiled examples.
//! No parser, document validation or writable access to admitted production TDs.
use super::*;
use Operation::*;

pub(super) fn text(v: &str) -> Value {
    Value::Text(v.into())
}
pub(super) fn string() -> Schema {
    Schema {
        terms: Map::from([("type".into(), text("string"))]),
        alternatives: vec![],
        properties: Map::new(),
        items: vec![],
        read_only: false,
        write_only: false,
    }
}
pub(super) fn expected() -> ExpectedResponse {
    ExpectedResponse {
        media_type: "application/json".into(),
        schema: None,
        success: false,
        terms: Map::new(),
    }
}
pub(super) fn property() -> Scope {
    Scope::Property("x".into())
}
pub fn action() -> Scope {
    Scope::Action("x".into())
}
pub fn event() -> Scope {
    Scope::Event("x".into())
}

pub(super) fn projected(
    edition: Edition,
    rows: &[(Scope, &[Operation], &str)],
    prototype: Option<&ThingDescription>,
) -> Result<ThingDescription> {
    let mut s = Structure {
        edition,
        contexts: Map::new(),
        profiles: vec![],
        links: vec![],
        schemas: Map::new(),
        security_definitions: Map::from([
            (
                "both".into(),
                SecurityScheme::AllOf(vec!["user".into(), "key".into()]),
            ),
            (
                "user".into(),
                SecurityScheme::Scheme {
                    scheme: "basic".into(),
                    parameters: Map::new(),
                },
            ),
            (
                "key".into(),
                SecurityScheme::Scheme {
                    scheme: "apikey".into(),
                    parameters: Map::new(),
                },
            ),
        ]),
        security: vec!["both".into()],
        variables: Map::from([("id".into(), string())]),
        properties: Map::new(),
        actions: Map::new(),
        events: Map::new(),
        forms: vec![],
        operations: BTreeMap::new(),
    };
    let mut addresses = vec![];
    for (scope, ops, href) in rows {
        let affordance = |kind| InteractionAffordance {
            kind,
            variables: Map::new(),
            terms: Map::new(),
        };
        match scope {
            Scope::Property(n) => {
                let mut a = affordance(AffordanceKind::Property {
                    schema: Arc::new(string()),
                    observable: true,
                });
                a.variables.insert("id".into(), string());
                s.properties.insert(n.clone(), a);
            }
            Scope::Action(n) => {
                s.actions.insert(
                    n.clone(),
                    affordance(AffordanceKind::Action {
                        input: None,
                        output: None,
                        safe: false,
                        idempotent: false,
                        synchronous: None,
                    }),
                );
            }
            Scope::Event(n) => {
                s.events.insert(
                    n.clone(),
                    affordance(AffordanceKind::Event {
                        subscription: None,
                        data: None,
                        data_response: Some(Arc::new(string())),
                        cancellation: None,
                    }),
                );
            }
            Scope::Thing => (),
        }
        s.forms.push(FormTerms {
            scope: scope.clone(),
            operations: ops.to_vec(),
            media_type: "application/json".into(),
            coding: None,
            subprotocol: None,
            declared_security: (*scope == Scope::Thing).then(|| vec!["key".into()]),
            scopes: vec![],
            response: expected(),
            additional: vec![expected()],
        });
        addresses.push(OccurrenceTerms {
            href: (*href).into(),
            scheme: "test".into(),
            declared: Map::from([("href".into(), text(href))]),
            expanded: Map::new(),
            ordinary_variables: if href.contains("{id}") {
                vec!["id".into()]
            } else {
                vec![]
            },
        });
    }
    s.index()?;
    assemble(
        s,
        Metadata {
            id: None,
            title: "fixture".into(),
            base: None,
            retrieved_from: None,
        },
        addresses,
        Map::new(),
        prototype,
    )
}
pub(super) fn td(rows: &[(Scope, &[Operation], &str)]) -> ThingDescription {
    projected(Edition::Td11, rows, None).unwrap()
}

/// A no-security local service with explicit collection POST or template GET.
pub fn local(rows: &[(Scope, &[Operation], &str)]) -> ThingDescription {
    let mut td = td(rows);
    let info = Arc::get_mut(&mut td.0).unwrap();
    let s = Arc::get_mut(&mut info.structure).unwrap();
    s.security_definitions = Map::from([(
        "local".into(),
        SecurityScheme::Scheme {
            scheme: "nosec".into(),
            parameters: Map::new(),
        },
    )]);
    s.security = vec!["local".into()];
    for (slot, form) in s.forms.iter_mut().enumerate() {
        form.declared_security = None;
        form.additional.clear();
        let terms = &mut info.forms[slot];
        terms.scheme = terms.href.split(':').next().unwrap().into();
        if form.operations.contains(&ReadMultipleProperties) && terms.href.ends_with("/selected") {
            terms.expanded.insert(
                "http://www.w3.org/2011/http#methodName".into(),
                text("POST"),
            );
        }
    }
    td
}

/// Schema pair for an explicitly approved gateway projection.
pub fn reading(href: &str, unit: &str, nested: bool) -> ThingDescription {
    let mut td = local(&[(property(), &[ReadProperty], href)]);
    let info = Arc::get_mut(&mut td.0).unwrap();
    let s = Arc::get_mut(&mut info.structure).unwrap();
    let mut field = string();
    field.terms.insert("unit".into(), text(unit));
    let schema = if nested {
        let mut schema = string();
        schema.terms = Map::from([
            ("type".into(), text("object")),
            ("required".into(), Value::Array(vec![text("reading")])),
        ]);
        schema.properties.insert("reading".into(), field);
        schema
    } else {
        field
    };
    s.properties.get_mut("x").unwrap().kind = AffordanceKind::Property {
        schema: Arc::new(schema),
        observable: false,
    };
    td
}
