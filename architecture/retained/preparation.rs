//! A selection belongs to one role and individual. A Producer also binds the
//! actual application before choosing any route. No mounts or I/O here.
use super::binding::*;
use super::producer::Offer;
use super::runtime::{Obligation, Preparation, Refusal, Run};
use super::*;
use crate::FormOp;

pub struct PreparedConsumer {
    pub(super) scope: Arc<Run>,
    pub(super) selected: Arc<Selection>,
}

pub(super) struct Selection {
    pub target: Arc<Fixed>,
    pub methods: BTreeMap<Key, Method>,
}

pub(super) struct Method {
    pub primary: Arc<Installed>,
    pub controls: Vec<Arc<Installed>>,
    pub client: Arc<dyn ClientMethod>,
    pub progress: crate::Controls,
}

/// A read-only view of the installed mapping. No method or secret slots.
pub struct Installed {
    pub(super) path: Arc<PreparedForm>,
    inputs: Map<Operand>,
}

pub struct Operand {
    pub scope: Scope,
    pub usage: Input,
    pub fixed: Option<Value>,
}

impl Installed {
    pub fn key(&self) -> &Key {
        self.path.key()
    }
    pub fn form(&self) -> description::Form<'_> {
        self.path.form()
    }
    pub fn inputs(&self) -> &Map<Operand> {
        &self.inputs
    }

    fn new(path: Arc<PreparedForm>, client: &dyn ClientMethod, fixed: &Fixed) -> Result<Arc<Self>> {
        let mut inputs = Map::new();
        for name in path.form().variables() {
            let (scope, _) = path.td.variable(&path.form().scope, name)?;
            let usage = client.input(&path, name);
            let fixed = fixed.get(&scope, name).cloned();
            if usage == Input::Derived && fixed.is_some() {
                return Err(Failure::Conflict);
            }
            inputs.insert(
                name.clone(),
                Operand {
                    scope,
                    usage,
                    fixed,
                },
            );
        }
        Ok(Arc::new(Self { path, inputs }))
    }

    pub(super) fn call(&self, owner: &Arc<runtime::Access>, options: Options) -> Result<Exchange> {
        let call = Exchange::new(owner, self.path.clone(), options)?;
        for (name, operand) in &self.inputs {
            let provided = call.options.variables.contains_key(name);
            if matches!(
                (operand.usage, provided),
                (Input::Required, false) | (Input::Derived, true)
            ) {
                return Err(Failure::InvalidData);
            }
        }
        Ok(call)
    }
}

pub struct PreparedProducer {
    pub(super) scope: Arc<Run>,
    pub(super) target: Arc<Fixed>,
    pub(super) routes: Vec<Route>,
    pub(super) behavior: Arc<dyn Behavior>,
    pub(super) sources: Arc<BTreeMap<Scope, Vec<Name>>>,
}

pub(crate) struct Budget(pub(crate) usize);
impl Budget {
    pub(crate) fn step(&mut self) -> Result<()> {
        self.0 = self.0.checked_sub(1).ok_or(Failure::Capacity)?;
        Ok(())
    }
}

impl Preparation {
    pub(super) fn refused(
        &self,
        role: Role,
        path: FormOp<'_>,
        obligation: Obligation,
        cause: Failure,
    ) {
        if let Some(report) = &self.report {
            report(Refusal {
                role,
                operation: path.op,
                form: path.form,
                obligation,
                cause,
            });
        }
    }
    pub(super) fn accepts(&self, owner: &Arc<Run>) -> Result<()> {
        if !Arc::ptr_eq(&self.scope, owner) {
            return Err(Failure::Conflict);
        }
        owner.check()
    }
    fn path(&self, td: &ThingDescription, key: &Key, slot: usize) -> Arc<PreparedForm> {
        prepare_path(&self.codecs, td, key, slot)
    }
}

pub(crate) fn prepare_path(
    codecs: &[Arc<dyn Codec>],
    td: &ThingDescription,
    key: &Key,
    slot: usize,
) -> Arc<PreparedForm> {
    let form = td.form(slot);
    let representation = |media: &Name| Representation {
        media_type: media.clone(),
        coding: form.coding.clone(),
        codec: codecs
            .iter()
            .find(|c| c.supports(media, form.coding.as_deref()))
            .cloned(),
    };
    Arc::new(PreparedForm {
        key: key.clone(),
        td: td.clone(),
        slot,
        request: representation(&form.media_type),
        primary: representation(&form.response.media_type),
        additional: form
            .additional
            .iter()
            .map(|r| representation(&r.media_type))
            .collect(),
    })
}
impl Consumer {
    pub fn prepare(&self, td: &ThingDescription) -> Result<PreparedConsumer> {
        self.prepare_fixed(td.fixed())
    }
    pub fn prepare_fixed(&self, target: Fixed) -> Result<PreparedConsumer> {
        Ok(PreparedConsumer {
            scope: self.preparation.scope.clone(),
            selected: self.select(Arc::new(target))?,
        })
    }

    pub(super) fn select(&self, target: Arc<Fixed>) -> Result<Arc<Selection>> {
        self.preparation.scope.check()?;
        let mut methods = BTreeMap::new();
        let td = target.description();
        let index = &td.structure().operations;
        let mut budget = Budget(self.preparation.steps);
        for (key, slots) in index {
            let report = |cause| {
                self.preparation.refused(
                    Role::Consumer,
                    td.form(slots[0]).declaration(key.op),
                    Obligation::Family,
                    cause,
                )
            };
            if !is_start(td, key).inspect_err(|&cause| report(cause))? {
                continue;
            }
            let method = self
                .choose(&target, key, slots, &mut budget)
                .inspect_err(|&e| report(e))?;
            methods.insert(key.clone(), method);
        }
        self.preparation.scope.check()?;
        Ok(Arc::new(Selection { target, methods }))
    }

    fn choose(
        &self,
        fixed: &Fixed,
        key: &Key,
        slots: &[usize],
        budget: &mut Budget,
    ) -> Result<Method> {
        let search = Search {
            fixed,
            codecs: &self.preparation.codecs,
        };
        search.choose(key, slots, budget, &self.bindings, |binding, family| {
            let Some(client) = binding.clone().qualify(family)? else {
                return Ok(None);
            };
            for path in family.paths() {
                for (scope, name) in fixed.requirements(path.key()) {
                    if !client.confines(path, scope, name, fixed.get(scope, name).unwrap())? {
                        return Ok(None);
                    }
                }
            }
            let primary = Installed::new(family.start.clone(), client.as_ref(), fixed)?;
            let controls = family
                .controls
                .iter()
                .map(|p| Installed::new(p.clone(), client.as_ref(), fixed))
                .collect::<Result<_>>()?;
            Ok(Some(Method {
                primary,
                controls,
                progress: client.progress(),
                client,
            }))
        })
    }
}

/// A declared control is covered by a start tuple or refuses the whole Thing.
pub(crate) fn is_start(td: &ThingDescription, key: &Key) -> Result<bool> {
    if !key.op.is_control() {
        return Ok(true);
    }
    if !td
        .structure()
        .operations
        .contains_key(&key.related(key.op.primary()))
    {
        return Err(Failure::Unsupported);
    }
    Ok(false)
}

/// One ordering, search allowance and error policy for live methods and
/// preselected instructions. A binding judges the entire proposed tuple.
pub(crate) struct Search<'a> {
    pub fixed: &'a Fixed,
    pub codecs: &'a [Arc<dyn Codec>],
}

impl Search<'_> {
    pub fn choose<P, R>(
        &self,
        key: &Key,
        slots: &[usize],
        budget: &mut Budget,
        providers: &[P],
        mut qualify: impl FnMut(&P, Family<'_>) -> Result<Option<R>>,
    ) -> Result<R> {
        let td = self.fixed.description();
        for &slot in slots {
            budget.step()?;
            let primary = prepare_path(self.codecs, td, key, slot);
            if primary.form().has_body_security()? {
                continue;
            }
            for provider in providers {
                if let Some(choice) =
                    self.try_family(&primary, &mut vec![], budget, &mut |f| qualify(provider, f))?
                {
                    return Ok(choice);
                }
            }
        }
        Err(Failure::Unsupported)
    }

    // Depth is bounded by the number of control kinds, currently two.
    fn try_family<R>(
        &self,
        start: &Arc<PreparedForm>,
        controls: &mut Vec<Arc<PreparedForm>>,
        budget: &mut Budget,
        qualify: &mut impl FnMut(Family<'_>) -> Result<Option<R>>,
    ) -> Result<Option<R>> {
        let td = self.fixed.description();
        for &op in start.key().op.controls() {
            if controls.iter().any(|p| p.key().op == op) {
                continue;
            }
            let key = start.key().related(op);
            let Some(slots) = td.structure().operations.get(&key) else {
                continue;
            };
            // This contract resolves controls only against continuing work.
            // Even a willing foreign adapter cannot create such an origin here.
            if !start.accepts_continuation(true) {
                return Ok(None);
            }
            for &slot in slots {
                budget.step()?;
                if td.form(slot).has_body_security()? {
                    continue;
                }
                controls.push(prepare_path(self.codecs, td, &key, slot));
                if let Some(result) = self.try_family(start, controls, budget, qualify)? {
                    return Ok(Some(result));
                }
                controls.pop();
            }
            return Ok(None);
        }
        budget.step()?;
        qualify(Family {
            start,
            controls,
            fixed: self.fixed,
        })
    }
}

#[derive(Clone)]
pub(super) struct Route {
    pub path: Arc<PreparedForm>,
    pub server: Arc<dyn ServerMethod>,
    pub answers: Answers,
    resolver: Option<Arc<dyn Resolver>>,
}

impl Producer {
    pub fn prepare(
        &self,
        td: &ThingDescription,
        behavior: Arc<dyn Behavior>,
    ) -> Result<PreparedProducer> {
        self.preparation.scope.check()?;
        let mut budget = Budget(self.preparation.steps);
        let mut groups = BTreeMap::<Key, Vec<Vec<Route>>>::new();
        let mut sources = BTreeMap::new();
        for (key, form) in td.operations() {
            let report = |stage, cause| {
                self.preparation
                    .refused(Role::Producer, form.declaration(key.op), stage, cause)
            };
            budget
                .step()
                .inspect_err(|&e| report(Obligation::Provider, e))?;
            if form.has_body_security()? {
                report(Obligation::Provider, Failure::Unsupported);
                return Err(Failure::Unsupported);
            }
            let path = self.preparation.path(td, key, form.slot);
            let offer = Offer::for_path(&path, behavior.as_ref(), &mut sources, || budget.step())
                .inspect_err(|&e| report(Obligation::Behavior, e))?;
            let mut candidates = vec![];
            for binding in &self.bindings {
                let candidate = budget
                    .step()
                    .and_then(|_| binding.clone().qualify(&path, &offer))
                    .inspect_err(|&e| report(Obligation::Provider, e))?;
                if let Some(server) = candidate {
                    let carries = server.answers();
                    if carries != offer.answers && carries != Answers::Either {
                        continue;
                    }
                    candidates.push(Route {
                        path: path.clone(),
                        resolver: server.resolver(),
                        server,
                        answers: offer.answers,
                    });
                }
            }
            if candidates.is_empty() {
                report(Obligation::Provider, Failure::Unsupported);
                return Err(Failure::Unsupported);
            }
            groups
                .entry(key.related(key.op.primary()))
                .or_default()
                .push(candidates);
        }
        let mut routes = vec![];
        for rows in groups.values() {
            routes.extend(assign(rows, &mut budget).inspect_err(|&cause| {
                self.preparation.refused(
                    Role::Producer,
                    rows[0][0].path.declaration(),
                    Obligation::Correlation,
                    cause,
                )
            })?);
        }
        self.preparation.scope.check()?;
        Ok(PreparedProducer {
            scope: self.preparation.scope.clone(),
            target: Arc::new(td.fixed()),
            routes,
            behavior,
            sources: Arc::new(sources),
        })
    }
}

// Each candidate requires one selected neighbor per declared related kind.
// A control needs a continuing origin. A terminal start needs no neighbors.
type Neighbors = BTreeMap<Operation, Vec<(usize, usize)>>;

fn assign(rows: &[Vec<Route>], budget: &mut Budget) -> Result<Vec<Route>> {
    let mut needs: Vec<Vec<Neighbors>> = rows
        .iter()
        .map(|row| vec![Neighbors::new(); row.len()])
        .collect();
    let controls: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r[0].path.key.op.is_control())
        .collect();
    for &(j, row) in &controls {
        for required in &mut needs[j] {
            required.insert(row[0].path.key.op.primary(), vec![]);
        }
    }
    for (i, row) in rows
        .iter()
        .enumerate()
        .filter(|(_, r)| r[0].answers.continues())
    {
        for (a, start) in row.iter().enumerate() {
            for &(j, alternatives) in &controls {
                let op = alternatives[0].path.key.op;
                needs[i][a].entry(op).or_default();
                for (b, control) in alternatives.iter().enumerate() {
                    budget.step()?;
                    if let (Some(x), Some(y)) = (&start.resolver, &control.resolver)
                        && Arc::ptr_eq(x, y)
                        && x.connects(&start.path, &control.path)
                    {
                        needs[i][a].get_mut(&op).unwrap().push((j, b));
                        needs[j][b]
                            .get_mut(&start.path.key.op)
                            .unwrap()
                            .push((i, a));
                    }
                }
            }
        }
        if needs[i].iter().all(|n| n.values().any(Vec::is_empty)) {
            return Err(Failure::Unsupported);
        }
    }
    if needs
        .iter()
        .any(|row| row.iter().all(|n| n.values().any(Vec::is_empty)))
    {
        return Err(Failure::Unsupported);
    }
    // Iterative prefix search. The all-first case costs one scan even for
    // a large unambiguous group. Backtrack at the first impossible prefix.
    let mut choices = vec![0; rows.len()];
    loop {
        budget.step()?;
        let mut failed_at = None;
        'check: for (i, &candidate) in choices.iter().enumerate() {
            budget.step()?;
            for alternatives in needs[i][candidate].values() {
                let mut last = i;
                let mut found = false;
                for &(j, b) in alternatives {
                    budget.step()?;
                    last = last.max(j);
                    if choices[j] == b {
                        found = true;
                        break;
                    }
                }
                if !found {
                    failed_at = Some(last);
                    break 'check;
                }
            }
        }
        let Some(last) = failed_at else {
            return Ok(rows
                .iter()
                .zip(choices)
                .map(|(row, k)| row[k].clone())
                .collect());
        };
        let Some(index) = (0..=last).rev().find(|&i| choices[i] + 1 < rows[i].len()) else {
            return Err(Failure::Unsupported);
        };
        budget.0 = budget
            .0
            .checked_sub(rows.len() - index)
            .ok_or(Failure::Capacity)?;
        choices[index] += 1;
        choices[index + 1..].fill(0);
    }
}
