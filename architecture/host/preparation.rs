//! Prepare shared candidates first. Only attachment and exposure promise
//! complete coverage for a particular instance. Neither path sends a request.
use super::binding::*;
use super::description::{Form, Interface};
use super::runtime::{Deployment, Preparation, validate_variables};
use super::*;
use crate::{FormOp, linked};

struct Candidate<M: ?Sized> {
    path: Arc<PreparedForm>,
    mapping: Arc<M>,
}

pub struct PreparedConsumer {
    pub(crate) deployment: Arc<Deployment>,
    interface: Arc<Interface>,
    candidates: BTreeMap<Key, Vec<Candidate<dyn ClientMapping>>>,
}

pub(crate) struct Method {
    pub primary: Arc<PreparedForm>,
    pub controls: BTreeMap<Operation, BoundControl>,
    pub client: Arc<dyn ClientMethod>,
}

#[derive(Clone)]
pub(crate) struct BoundControl {
    pub path: Arc<PreparedForm>,
    pub method: Arc<dyn Control>,
}

pub struct PreparedProducer {
    pub(crate) deployment: Arc<Deployment>,
    interface: Arc<Interface>,
    // Each advertised operation/Form pair has its own list of publishers.
    candidates: Vec<Vec<Candidate<dyn ServerMapping>>>,
}

impl PreparedForm {
    pub fn declaration(&self) -> FormOp<'_> {
        FormOp {
            op: self.key.op,
            name: self.key.name.as_deref(),
            form: self.form.index,
        }
    }
}

impl Instance {
    fn qualify(&mut self, interface: &Arc<Interface>) -> Result<()> {
        self.td.share(interface)?;
        for (&index, variables) in &self.variables {
            let op = interface
                .declarations()
                .find(|decl| decl.form == index)
                .ok_or(Failure::InvalidData)?;
            let key = Key {
                name: op.name.map(Name::from),
                op: op.op,
            };
            validate_variables(interface, &key, variables)?;
        }
        Ok(())
    }
}

impl Preparation {
    fn path(
        &self,
        td: &Interface,
        key: &Key,
        form: &Arc<Form>,
    ) -> Result<Option<Arc<PreparedForm>>> {
        let security = td.requirements(form).to_vec();
        let representation = |media: &Name| {
            self.codecs
                .iter()
                .find(|c| c.supports(media, form.coding.as_deref()))
                .map(|codec| Representation {
                    media_type: media.clone(),
                    codec: codec.clone(),
                })
        };
        let Some(request) = representation(&form.media_type) else {
            return Ok(None);
        };
        let Some(primary) = representation(&form.response.media_type) else {
            return Ok(None);
        };
        let Some(additional) = form
            .additional
            .iter()
            .map(|r| representation(&r.media_type))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        Ok(Some(Arc::new(PreparedForm {
            key: key.clone(),
            form: form.clone(),
            security,
            request,
            primary,
            additional,
        })))
    }
}

impl Consumer {
    pub fn prepare(&self, td: &ThingDescription) -> Result<PreparedConsumer> {
        let interface = td.interface();
        let mut candidates = BTreeMap::new();
        for (key, forms) in interface.operations() {
            let mut choices = vec![];
            for form in forms {
                let Some(path) = self.preparation.path(interface, key, form)? else {
                    continue;
                };
                for binding in &self.bindings {
                    if let Some(mapping) = binding.clone().compile(interface, &path)? {
                        choices.push(Candidate {
                            path: path.clone(),
                            mapping,
                        });
                    }
                }
            }
            if choices.is_empty() {
                return Err(Failure::Unsupported);
            }
            candidates.insert(key.clone(), choices);
        }
        Ok(PreparedConsumer {
            deployment: self.preparation.deployment.clone(),
            interface: td.interface.clone(),
            candidates,
        })
    }
}

impl PreparedConsumer {
    pub(crate) fn select(&self, instance: &mut Instance) -> Result<BTreeMap<Key, Method>> {
        instance.qualify(&self.interface)?;
        let mut methods = BTreeMap::new();
        for (key, choices) in &self.candidates {
            if key.op.is_control() {
                continue;
            }
            // Preserve TD and binding order, but commit only after every
            // declared control can address this particular primary.
            'primary: for candidate in choices {
                let primary = &candidate.path;
                if !self
                    .deployment
                    .security
                    .supports(Role::Consumer, instance, primary)?
                {
                    continue;
                }
                let Some(ClientRoute::Start(client, domain)) =
                    candidate.mapping.clone().bind(instance, primary)?
                else {
                    continue;
                };
                let mut controls = BTreeMap::new();
                for &op in key.op.controls() {
                    let Some(alternatives) = self.candidates.get(&key.related(op)) else {
                        continue;
                    };
                    let Some(origin) = &domain else {
                        continue 'primary;
                    };
                    let mut selected = None;
                    for alternative in alternatives {
                        let path = &alternative.path;
                        if !self
                            .deployment
                            .security
                            .supports(Role::Consumer, instance, path)?
                        {
                            continue;
                        }
                        if let Some(ClientRoute::Control(method, target)) =
                            alternative.mapping.clone().bind(instance, path)?
                            && origin.connects(&target, instance, primary, path)
                        {
                            selected = Some(BoundControl {
                                path: path.clone(),
                                method,
                            });
                            break;
                        }
                    }
                    let Some(control) = selected else {
                        continue 'primary;
                    };
                    controls.insert(op, control);
                }
                methods.insert(
                    key.clone(),
                    Method {
                        primary: primary.clone(),
                        client,
                        controls,
                    },
                );
                break;
            }
            if !methods.contains_key(key) {
                return Err(Failure::Unsupported);
            }
        }
        // A standalone control cannot silently disappear.
        if methods
            .values()
            .map(|m| 1 + m.controls.len())
            .sum::<usize>()
            != self.candidates.len()
        {
            return Err(Failure::Unsupported);
        }
        Ok(methods)
    }
}

impl Producer {
    pub fn prepare(&self, td: &ThingDescription) -> Result<PreparedProducer> {
        let mut candidates = vec![];
        for (key, forms) in td.interface().operations() {
            for form in forms {
                let path = self
                    .preparation
                    .path(td.interface(), key, form)?
                    .ok_or(Failure::Unsupported)?;
                let mut choices = vec![];
                for binding in &self.bindings {
                    if let Some(mapping) = binding.compile(td.interface(), &path)? {
                        choices.push(Candidate {
                            path: path.clone(),
                            mapping,
                        });
                    }
                }
                if choices.is_empty() {
                    return Err(Failure::Unsupported);
                }
                candidates.push(choices);
            }
        }
        Ok(PreparedProducer {
            deployment: self.preparation.deployment.clone(),
            interface: td.interface.clone(),
            candidates,
        })
    }
}

#[derive(Clone)]
pub(crate) struct Route {
    pub path: Arc<PreparedForm>,
    pub server: ServerRoute,
}

impl PreparedProducer {
    pub(crate) fn select(&self, instance: &mut Instance) -> Result<Vec<Route>> {
        instance.qualify(&self.interface)?;
        let mut groups = BTreeMap::<Key, Vec<Vec<Route>>>::new();
        for publishers in &self.candidates {
            if !self
                .deployment
                .security
                .supports(Role::Producer, instance, &publishers[0].path)?
            {
                return Err(Failure::Unsupported);
            }
            let mut routes = vec![];
            for candidate in publishers {
                let path = &candidate.path;
                if let Some(server) = candidate.mapping.clone().bind(instance, path)? {
                    routes.push(Route {
                        path: path.clone(),
                        server,
                    });
                }
            }
            let key = &routes.first().ok_or(Failure::Unsupported)?.path.key;
            groups
                .entry(key.related(key.op.primary()))
                .or_default()
                .push(routes);
        }
        let mut routes = vec![];
        for choices in groups.values() {
            // Search within one related set only. No listener is touched here.
            routes.extend(assign(instance, choices)?);
        }
        Ok(routes)
    }
}

// Only ambiguous publishers introduce additional combinations. Keep one
// assignment in memory, with no recursion proportional to the TD size.
fn assign(instance: &Instance, choices: &[Vec<Route>]) -> Result<Vec<Route>> {
    let mut indices = vec![0; choices.len()];
    loop {
        let selected = choices
            .iter()
            .zip(&indices)
            .map(|(choices, &i)| &choices[i]);
        if linked(
            selected.clone(),
            |r: &Route| r.path.declaration(),
            |start, control| match (&start.server.domain, &control.server.domain) {
                (Some(a), Some(b)) => a.connects(b, instance, &start.path, &control.path),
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
