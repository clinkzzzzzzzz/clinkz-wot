//! One compilation per interface, role, deployment and base scheme.
//! Only the final instance check sees a particular device address.
use super::binding::*;
use super::description::{Form, Interface};
use super::runtime::{Deployment, Preparation};
use super::*;
use std::collections::BTreeSet;

type Paths = BTreeMap<Key, Vec<Arc<PreparedForm>>>;

pub struct PreparedConsumer {
    pub(crate) deployment: Arc<Deployment>,
    pub(crate) base_scheme: Option<Name>,
    pub(crate) interface: Arc<Interface>,
    pub(crate) methods: BTreeMap<Key, Method>,
}

pub(crate) struct Method {
    pub primary: Arc<PreparedForm>,
    pub controls: BTreeMap<Operation, Arc<PreparedForm>>,
    pub client: Arc<dyn ClientMethod>,
}

pub struct PreparedProducer {
    pub(crate) deployment: Arc<Deployment>,
    pub(crate) base_scheme: Option<Name>,
    pub(crate) interface: Arc<Interface>,
    pub(crate) routes: Vec<(Arc<PreparedForm>, Arc<dyn ServerMethod>)>,
}

impl Preparation {
    fn path(
        &self,
        role: Role,
        td: &Interface,
        key: &Key,
        form: &Arc<Form>,
    ) -> Result<Option<Arc<PreparedForm>>> {
        let Some(security) = self.deployment.security.select(role, td, form)? else {
            return Ok(None);
        };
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
    pub fn prepare(&self, td: &ThingDescription) -> Result<Arc<PreparedConsumer>> {
        let interface = td.interface();
        let mut paths = Paths::new();
        for (key, forms) in interface.operations() {
            let mut choices = vec![];
            for form in forms {
                if let Some(path) = self
                    .preparation
                    .path(Role::Consumer, interface, key, form)?
                {
                    choices.push(path);
                }
            }
            if choices.is_empty() {
                return Err(Failure::Unsupported);
            }
            paths.insert(key.clone(), choices);
        }

        let mut methods = BTreeMap::new();
        let mut covered = BTreeSet::new();
        for (key, alternatives) in &paths {
            if key.op.is_control() {
                continue;
            }
            let mut controls = BTreeMap::new();
            for &op in key.op.controls() {
                if let Some(choices) = paths.get(&key.related(op)) {
                    controls.insert(op, choices.clone());
                }
            }
            let method = self.select(
                interface,
                td.identity().base_scheme(),
                alternatives,
                &controls,
            )?;
            covered.insert(key.clone());
            covered.extend(method.controls.keys().map(|&op| key.related(op)));
            methods.insert(key.clone(), method);
        }
        // A description may be valid but have a standalone control that this
        // deployment cannot associate with an original invocation.
        if covered.len() != paths.len() {
            return Err(Failure::Unsupported);
        }
        Ok(Arc::new(PreparedConsumer {
            deployment: self.preparation.deployment.clone(),
            base_scheme: td.identity().base_scheme().map(Name::from),
            interface: td.interface.clone(),
            methods,
        }))
    }

    fn select(
        &self,
        interface: &Interface,
        base_scheme: Option<&str>,
        alternatives: &[Arc<PreparedForm>],
        controls: &BTreeMap<Operation, Vec<Arc<PreparedForm>>>,
    ) -> Result<Method> {
        for primary in alternatives {
            let offer = Offer {
                interface,
                primary,
                controls,
                base_scheme,
            };
            for binding in &self.bindings {
                let Some(selection) = binding.clone().compile(&offer)? else {
                    continue;
                };
                let mut chosen = BTreeMap::new();
                for (&op, choices) in controls {
                    let index = selection.controls.get(&op).ok_or(Failure::Unsupported)?;
                    chosen.insert(op, choices[*index].clone());
                }
                return Ok(Method {
                    primary: primary.clone(),
                    controls: chosen,
                    client: selection.method,
                });
            }
        }
        Err(Failure::Unsupported)
    }
}

impl Producer {
    pub fn prepare(&self, td: &ThingDescription) -> Result<Arc<PreparedProducer>> {
        let mut routes = vec![];
        for (key, forms) in td.interface().operations() {
            // A publisher is responsible for every advertised form, including
            // alternatives the local Consumer would never select.
            for form in forms {
                let path = self
                    .preparation
                    .path(Role::Producer, td.interface(), key, form)?
                    .ok_or(Failure::Unsupported)?;
                let mut selected = None;
                for binding in &self.bindings {
                    selected =
                        binding.compile(td.interface(), &path, td.identity().base_scheme())?;
                    if selected.is_some() {
                        break;
                    }
                }
                routes.push((path, selected.ok_or(Failure::Unsupported)?));
            }
        }
        Ok(Arc::new(PreparedProducer {
            deployment: self.preparation.deployment.clone(),
            base_scheme: td.identity().base_scheme().map(Name::from),
            interface: td.interface.clone(),
            routes,
        }))
    }
}
