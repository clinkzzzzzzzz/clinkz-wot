//! A prepared value is a completed assignment for one admitted individual.
//! Only its live configured role can install it. A new individual always
//! starts with all providers, which may share their own compiled instructions.
use super::binding::*;
use super::runtime::{Preparation, Run};
use super::*;
use crate::linked;

pub struct PreparedConsumer {
    pub(super) scope: Arc<Run>,
    pub(super) selected: Arc<Selection>,
}

pub(super) struct Selection {
    pub target: Arc<Fixed>,
    pub methods: BTreeMap<Key, Method>,
}

pub(super) struct Method {
    pub primary: Arc<PreparedForm>,
    pub controls: Vec<Arc<PreparedForm>>,
    pub client: Arc<dyn ClientMethod>,
}

pub struct PreparedProducer {
    pub(super) scope: Arc<Run>,
    pub(super) target: Arc<Fixed>,
    pub(super) routes: Arc<[Route]>,
}

impl Preparation {
    pub(super) fn accepts(&self, owner: &Arc<Run>) -> Result<()> {
        if !Arc::ptr_eq(&self.scope, owner) {
            return Err(Failure::Conflict);
        }
        owner.check()
    }
    fn path(&self, td: &ThingDescription, key: &Key, slot: usize) -> Arc<PreparedForm> {
        let form = td.form(slot);
        let representation = |media: &Name| Representation {
            media_type: media.clone(),
            coding: form.coding.clone(),
            codec: self
                .codecs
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

    /// TD order within each operation, registration order within each Form.
    /// Keep just the in-progress tuple. Never pre-filter a control on its own.
    pub(super) fn select(&self, target: Arc<Fixed>) -> Result<Arc<Selection>> {
        self.preparation.scope.check()?;
        let mut methods = BTreeMap::new();
        let td = target.description();
        let index = &td.structure().operations;
        'operation: for (key, slots) in index {
            if key.op.is_control() {
                if !index.contains_key(&key.related(key.op.primary())) {
                    return Err(Failure::Unsupported);
                }
                continue;
            }
            for &slot in slots {
                let primary = self.preparation.path(td, key, slot);
                for binding in &self.bindings {
                    let mut controls = vec![];
                    if let Some(client) = self.try_family(
                        &target,
                        binding,
                        &primary,
                        key.op.controls(),
                        &mut controls,
                    )? {
                        methods.insert(
                            key.clone(),
                            Method {
                                primary,
                                controls,
                                client,
                            },
                        );
                        continue 'operation;
                    }
                }
            }
            return Err(Failure::Unsupported);
        }
        self.preparation.scope.check()?;
        Ok(Arc::new(Selection { target, methods }))
    }

    // Depth is the number of control kinds in the operation vocabulary
    // (at most two), independent of the number of Forms in an input TD.
    fn try_family(
        &self,
        fixed: &Fixed,
        binding: &Arc<dyn ClientBinding>,
        start: &PreparedForm,
        remaining: &[Operation],
        controls: &mut Vec<Arc<PreparedForm>>,
    ) -> Result<Option<Arc<dyn ClientMethod>>> {
        let Some((&op, tail)) = remaining.split_first() else {
            return binding.clone().qualify(Family {
                start,
                controls,
                fixed,
            });
        };
        let key = start.key.related(op);
        let td = fixed.description();
        let Some(slots) = td.structure().operations.get(&key) else {
            return self.try_family(fixed, binding, start, tail, controls);
        };
        for &slot in slots {
            controls.push(self.preparation.path(td, &key, slot));
            if let Some(client) = self.try_family(fixed, binding, start, tail, controls)? {
                return Ok(Some(client));
            }
            controls.pop();
        }
        Ok(None)
    }
}

#[derive(Clone)]
pub(super) struct Route {
    pub path: Arc<PreparedForm>,
    pub server: Arc<dyn ServerMethod>,
}

impl Producer {
    pub fn prepare(&self, td: &ThingDescription) -> Result<PreparedProducer> {
        let target = Arc::new(td.fixed());
        let routes = self.select(&target.td)?;
        Ok(PreparedProducer {
            scope: self.preparation.scope.clone(),
            target,
            routes,
        })
    }

    pub(super) fn select(&self, td: &ThingDescription) -> Result<Arc<[Route]>> {
        self.preparation.scope.check()?;
        let mut groups = BTreeMap::<Key, Vec<Vec<Route>>>::new();
        for (key, form) in td.operations() {
            let path = self.preparation.path(td, key, form.slot);
            let mut candidates = vec![];
            for binding in &self.bindings {
                if let Some(server) = binding.clone().qualify(&path)? {
                    if !path.accepts_continuation(server.continues()) {
                        continue;
                    }
                    candidates.push(Route {
                        path: path.clone(),
                        server,
                    });
                }
            }
            if candidates.is_empty() {
                return Err(Failure::Unsupported);
            }
            groups
                .entry(key.related(key.op.primary()))
                .or_default()
                .push(candidates);
        }
        let mut routes = vec![];
        for choices in groups.values() {
            routes.extend(assign(choices)?);
        }
        self.preparation.scope.check()?;
        Ok(routes.into())
    }
}

// Only ambiguous publishers introduce additional combinations. Keep one
// assignment in memory, with no recursion proportional to the TD size.
fn assign(choices: &[Vec<Route>]) -> Result<Vec<Route>> {
    let mut indices = vec![0; choices.len()];
    loop {
        let selected = choices
            .iter()
            .zip(&indices)
            .map(|(choices, &i)| &choices[i]);
        if linked(
            selected.clone(),
            |r: &Route| r.path.declaration(),
            |r| r.server.continues(),
            |start, control| match (start.server.resolver(), control.server.resolver()) {
                (Some(a), Some(b)) => Arc::ptr_eq(&a, &b) && a.connects(&start.path, &control.path),
                _ => false,
            },
        ) {
            return Ok(selected.cloned().collect());
        }
        let Some(i) = (0..indices.len())
            .rev()
            .find(|&i| indices[i] + 1 < choices[i].len())
        else {
            return Err(Failure::Unsupported);
        };
        indices[i] += 1;
        indices[i + 1..].fill(0);
    }
}
