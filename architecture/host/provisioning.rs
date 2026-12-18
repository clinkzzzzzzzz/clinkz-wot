//! Runs wherever a complete TD and target tools are available. A board
//! package supplies the translation and an emitter for its own storage.
use super::description::{Form, Interface};
use super::*;
use crate::provisioned::{Image, Route};
use crate::{FormOp, Role};

/// Target-specific input for one effective operation on one Form. The
/// description supplies endpoints, extension vocabulary and referenced terms.
pub struct Input<'a> {
    pub role: Role,
    pub td: &'a ThingDescription,
    pub key: &'a Key,
    pub form: &'a Form,
}

impl<'a> Input<'a> {
    fn declaration(&self) -> FormOp<'a> {
        FormOp {
            name: self.key.name.as_deref(),
            op: self.key.op,
            form: self.form.index,
        }
    }
}

/// The board's toolchain chooses the concrete Code used by its Client or
/// Server. It can combine native bindings in a private enum. None declines
/// an alternative. Use references to key slots, never copied credentials.
pub trait Translator {
    type Checks;
    type Security;
    type Code;

    fn schemas(&self, input: &Input<'_>) -> Result<Option<Self::Checks>>;
    fn security(
        &self,
        input: &Input<'_>,
        definitions: &Interface,
        requirements: &[Name],
    ) -> Result<Option<Self::Security>>;
    fn translate(
        &self,
        input: &Input<'_>,
        checks: Self::Checks,
        security: Self::Security,
    ) -> Result<Option<Self::Code>>;
    fn continues(&self, code: &Self::Code) -> bool;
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
    let interface = td.interface();
    // Snapshot the complete contract before any target-specific filtering.
    let declarations = interface.declarations().collect();
    let mut routes = vec![];
    for (key, forms) in interface.operations() {
        for form in forms {
            let input = Input {
                role,
                td,
                key,
                form,
            };
            let Some(checks) = target.schemas(&input)? else {
                continue;
            };
            let Some(security) =
                target.security(&input, interface, interface.requirements(form))?
            else {
                continue;
            };
            let Some(code) = target.translate(&input, checks, security)? else {
                continue;
            };
            routes.push(Route {
                declaration: input.declaration(),
                continues: target.continues(&code),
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
                start.continues && related(&r.declaration) && target.connects(&start.code, &r.code)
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
