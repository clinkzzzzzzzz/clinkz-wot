//! Supply selected instructions to either a local or a remote owner.
//! Code is the binding's application agreement and executable information.
//! Keep references to credential slots here, never the credentials.
use crate::{
    Answers, Failure, FormOp, Role,
    plan::{Branches, Plan, Route},
    retained::{
        Fixed, Result, Scope, Value,
        binding::{Family, PreparedForm},
        description::AffordanceKind,
        preparation::{Budget, Search, prepare_path},
    },
};

/// A consumer mapper sees the same tuple and fixed operands as a live
/// binding. A producer must cover the full address domain on each Form.
pub struct Input<'a> {
    pub path: &'a PreparedForm,
    pub family: Option<Family<'a>>,
}

pub trait Translator {
    type Code;

    /// Include representations, constraints, protection, native identity,
    /// application data, and any outstanding installation obligations.
    /// None declines this tuple. A hard error ends the search.
    fn translate(&self, input: Input<'_>) -> Result<Option<Self::Code>>;
    fn answers(&self, _code: &Self::Code) -> Answers {
        Answers::Finish
    }
    fn confines(
        &self,
        _code: &Self::Code,
        _scope: &Scope,
        _name: &str,
        _value: &Value,
    ) -> Result<bool> {
        Ok(false)
    }
    /// All connected controls work jointly for every issued token.
    fn connects(&self, _start: &Self::Code, _control: &Self::Code) -> bool {
        false
    }
}

pub struct Compiled<'a, C> {
    target: &'a Fixed,
    role: Role,
    declarations: Vec<FormOp<'a>>,
    routes: Vec<Route<'a, C>>,
}

impl<C> Compiled<'_, C> {
    pub fn plan(&self) -> Plan<'_, C> {
        Plan {
            role: self.role,
            declarations: &self.declarations,
            routes: &self.routes,
        }
    }

    /// Hold the reference compilation at the provisioning authority. Compare
    /// with the actual target reader's result, including executable fields.
    /// Code equality must include all behaviorally significant dependencies.
    /// This detects substitution and transfer errors. A wrong compiler can
    /// still agree with itself. Exercise real behavior independently.
    pub fn verify(&self, target: &Fixed, role: Role, read_back: &Plan<'_, C>) -> Result<()>
    where
        C: Eq,
    {
        if !self.target.same_inputs(target)
            || role != self.role
            || role != read_back.role
            || self.declarations != read_back.declarations
            || self.routes != read_back.routes
        {
            return Err(Failure::InvalidDescription);
        }
        Ok(())
    }
}

fn translate<'a, T: Translator>(
    target: &'a Fixed,
    translator: &T,
    path: &PreparedForm,
    family: Option<Family<'_>>,
) -> Result<Option<Route<'a, T::Code>>> {
    let Some(code) = translator.translate(Input { path, family })? else {
        return Ok(None);
    };
    for (scope, name) in target.requirements(path.key()) {
        if !translator.confines(&code, scope, name, target.get(scope, name).unwrap())? {
            return Ok(None);
        }
    }
    let answers = translator.answers(&code);
    if !answers.possible(path.key().op) || !path.accepts_continuation(answers.continues()) {
        return Ok(None);
    }
    let form = target.description().form(path.declaration().form);
    let unit = match form.affordance().map(|a| &a.kind) {
        Some(AffordanceKind::Property { schema, .. }) => match schema.terms.get("unit") {
            Some(Value::Text(u)) => Some(u.as_ref()),
            Some(_) => return Err(Failure::InvalidDescription),
            None => None,
        },
        _ => None,
    };
    Ok(Some(Route {
        declaration: form.declaration(path.key().op),
        answers,
        additional: Branches::new(form.additional.iter().map(|r| r.success))?,
        unit,
        code,
    }))
}

/// A finite budget is charged to the same ordered Consumer search used for
/// retained methods. The translator chooses one implementation per tuple.
pub fn prepare<'a, T: Translator>(
    target: &'a Fixed,
    role: Role,
    translator: &T,
    steps: usize,
) -> Result<Compiled<'a, T::Code>> {
    let td = target.description();
    let declarations = td
        .operations()
        .map(|(key, form)| form.declaration(key.op))
        .collect();
    let mut routes = vec![];
    let mut budget = Budget(steps);
    match role {
        Role::Consumer => {
            let search = Search {
                fixed: target,
                codecs: &[],
            };
            for (key, slots) in &td.structure().operations {
                if key.op.is_control() {
                    continue;
                }
                let chosen =
                    search.choose(key, slots, &mut budget, &[translator], |&mapper, family| {
                        let mut candidates: Vec<Route<'_, T::Code>> = vec![];
                        for path in family.paths() {
                            let Some(candidate) = translate(target, mapper, path, Some(family))?
                            else {
                                return Ok(None);
                            };
                            if let Some(start) = candidates.first()
                                && (!start.answers.continues()
                                    || !mapper.connects(&start.code, &candidate.code))
                            {
                                return Ok(None);
                            }
                            candidates.push(candidate);
                        }
                        Ok(Some(candidates))
                    })?;
                routes.extend(chosen);
            }
        }
        Role::Producer => {
            if target.constrained() {
                return Err(Failure::Conflict);
            }
            for (key, form) in td.operations() {
                budget.step()?;
                if form.has_body_security()? {
                    return Err(Failure::Unsupported);
                }
                let path = prepare_path(&[], td, key, form.declaration(key.op).form);
                routes
                    .push(translate(target, translator, &path, None)?.ok_or(Failure::Unsupported)?);
            }
        }
    }
    let compiled = Compiled {
        target,
        role,
        declarations,
        routes,
    };
    compiled
        .plan()
        .qualify(role, |_| Ok(()), |a, b| translator.connects(a, b))?;
    Ok(compiled)
}
