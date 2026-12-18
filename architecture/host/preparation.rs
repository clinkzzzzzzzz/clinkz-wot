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
    candidates: BTreeMap<Key, Vec<Candidate<dyn ClientBinding>>>,
    controls: BTreeMap<Key, Vec<Arc<PreparedForm>>>,
}

pub(crate) struct Method {
    pub primary: Arc<PreparedForm>,
    pub controls: BTreeMap<Operation, Arc<PreparedForm>>,
    pub client: Arc<dyn ClientMethod>,
}

pub struct PreparedProducer {
    pub(crate) deployment: Arc<Deployment>,
    interface: Arc<Interface>,
    // Each advertised operation/Form pair has its own list of publishers.
    candidates: Vec<Vec<Candidate<dyn ServerBinding>>>,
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

impl TargetConfig {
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
    fn path(&self, td: &Interface, key: &Key, form: &Arc<Form>) -> Arc<PreparedForm> {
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
            form: form.clone(),
            security: td.requirements(form).to_vec(),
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
        let interface = td.interface();
        let mut candidates = BTreeMap::new();
        let mut controls = BTreeMap::new();
        for (key, forms) in interface.operations() {
            let paths = forms
                .iter()
                .map(|f| self.preparation.path(interface, key, f));
            if key.op.is_control() {
                controls.insert(key.clone(), paths.collect());
                continue;
            }
            let mut choices = vec![];
            for path in paths {
                for compile in &self.bindings {
                    if let Some(mapping) = compile(interface, &path)? {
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
            controls,
        })
    }
}

impl PreparedConsumer {
    pub(crate) fn select(&self, instance: &mut TargetConfig) -> Result<BTreeMap<Key, Method>> {
        instance.qualify(&self.interface)?;
        let mut methods = BTreeMap::new();
        let security = &self.deployment.security;
        for (key, choices) in &self.candidates {
            // A terminal-only route cannot be the sole witness for a TD
            // that also declares controls. Try the next compatible start.
            'primary: for candidate in choices {
                let primary = &candidate.path;
                if !security.supports(Role::Consumer, instance, primary)? {
                    continue;
                }
                let Some(client) = candidate.mapping.clone().bind(instance, primary)? else {
                    continue;
                };
                let mut controls = BTreeMap::new();
                for &op in key.op.controls() {
                    let Some(alternatives) = self.controls.get(&key.related(op)) else {
                        continue;
                    };
                    for path in alternatives {
                        if security.supports(Role::Consumer, instance, path)?
                            && client.supports_control(instance, primary, path)?
                        {
                            controls.insert(op, path.clone());
                            break;
                        }
                    }
                    if !controls.contains_key(&op) {
                        continue 'primary;
                    }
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
        // A control without its originating operation is unusable here.
        if methods.values().map(|m| m.controls.len()).sum::<usize>() != self.controls.len() {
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
                let path = self.preparation.path(td.interface(), key, form);
                let mut choices = vec![];
                for compile in &self.bindings {
                    if let Some(mapping) = compile(td.interface(), &path)? {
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
    pub server: Arc<dyn ServerMethod>,
}

impl PreparedProducer {
    pub(crate) fn select(&self, instance: &mut TargetConfig) -> Result<Vec<Route>> {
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
fn assign(instance: &TargetConfig, choices: &[Vec<Route>]) -> Result<Vec<Route>> {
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
                (Some(a), Some(b)) => {
                    Arc::ptr_eq(&a, &b) && a.connects(instance, &start.path, &control.path)
                }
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
