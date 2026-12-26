//! Runs wherever a complete TD and target tools are available. A board
//! package supplies the translation and an emitter for its own storage.
use super::description::Form;
use super::*;
use crate::provisioned::{Image, Route};
use crate::{Answers, FormOp, Role};

/// Target-specific input for one effective operation on one Form. The
/// description supplies endpoints, extension vocabulary and referenced terms.
pub struct Input<'a> {
    pub role: Role,
    pub key: &'a Key,
    pub form: Form<'a>,
}

/// The board's toolchain chooses the concrete Code used by its Client or
/// Server. It can combine native bindings in a private enum. None declines
/// an alternative. Use references to key slots, never copied credentials.
pub trait Translator {
    type Code;

    /// Qualify the complete operation including schemas, security alternatives
    /// and facilities before translating. Retain target key slots privately.
    fn translate(&self, input: Input<'_>) -> Result<Option<Self::Code>>;
    /// Producer code describes the actual application's answer set.
    fn answers(&self, code: &Self::Code) -> Answers;
    /// Each accepted control must work together with all other accepted
    /// controls of this start. Encode any joint profile in the typed Code.
    fn connects(&self, start: &Self::Code, control: &Self::Code) -> bool;
}

/// This staging value borrows names from the admitted TD. A generator can
/// emit constants for both slices and their referenced strings, or a local
/// deployment can use the view directly while the storage is alive.
pub struct Compiled<'a, C> {
    role: Role,
    declarations: Vec<FormOp<'a>>,
    routes: Vec<Route<'a, C>>,
}

impl<C> Compiled<'_, C> {
    pub fn image(&self) -> Image<'_, C> {
        Image {
            role: self.role,
            declarations: &self.declarations,
            routes: &self.routes,
        }
    }
}

pub fn generate<'a, T: Translator>(
    td: &'a ThingDescription,
    role: Role,
    target: &T,
) -> Result<Compiled<'a, T::Code>> {
    // Snapshot every declaration before any target-specific filtering.
    let declarations = td
        .operations()
        .map(|(key, form)| form.declaration(key.op))
        .collect();
    let mut routes = vec![];
    for (key, form) in td.operations() {
        if let Some(code) = target.translate(Input { role, key, form })? {
            let answers = target.answers(&code);
            if !answers.possible(key.op)
                || (answers.continues()
                    && matches!(
                        form.affordance().map(|a| &a.kind),
                        Some(description::AffordanceKind::Action {
                            synchronous: Some(true),
                            ..
                        })
                    ))
            {
                continue;
            }
            routes.push(Route {
                declaration: form.declaration(key.op),
                answers,
                code,
            });
        }
    }
    let mut compiled = Compiled {
        role,
        declarations,
        routes,
    };
    if role == Role::Consumer {
        select(&mut compiled, target);
    }
    compiled
        .image()
        .qualify(role, |_| true, |a, b| target.connects(a, b))?;
    Ok(compiled)
}

// One compatible family per Consumer operation. A Producer keeps all Forms.
// The target has already picked a native implementation per candidate.
fn select<T: Translator>(compiled: &mut Compiled<'_, T::Code>, target: &T) {
    let routes = &compiled.routes;
    let mut keep = vec![false; routes.len()];
    'start: for (i, start) in routes.iter().enumerate() {
        let op = start.declaration;
        if op.op.is_control()
            || routes[..i]
                .iter()
                .zip(&keep)
                .any(|(r, used)| *used && op.covers(&r.declaration, Role::Consumer))
        {
            continue;
        }
        let mut chosen = vec![i];
        for &control in op.op.controls() {
            let related = |d: &FormOp<'_>| d.name == op.name && d.op == control;
            if !compiled.declarations.iter().any(related) {
                continue;
            }
            let Some(j) = routes.iter().position(|r| {
                start.answers.continues()
                    && related(&r.declaration)
                    && target.connects(&start.code, &r.code)
            }) else {
                continue 'start;
            };
            chosen.push(j);
        }
        for j in chosen {
            keep[j] = true;
        }
    }
    let mut keep = keep.into_iter();
    compiled.routes.retain(|_| keep.next().unwrap());
}

/// Check the emitted declarations against the independent admitted TD.
/// Target tests must also verify Code, string storage and security slots.
pub fn audit<C>(td: &ThingDescription, image: &Image<'_, C>) -> Result<()> {
    if !td
        .operations()
        .map(|(key, form)| form.declaration(key.op))
        .eq(image.declarations.iter().copied())
    {
        return Err(Failure::InvalidDescription);
    }
    Ok(())
}
