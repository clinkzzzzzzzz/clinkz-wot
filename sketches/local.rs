//! In-process test binding. The target names an application. Invocations
//! return a job handle and subscriptions return a receiver directly.
//! The private "fixture" scheme has no wire format.
use super::{Mount, Routes};
use serde_json::{Value, json};
use sketch::{
    Actions, Binding, BoxFuture, Error, Form, Invocation, Notifications, Result, Source,
    Subscription,
};
use std::sync::Arc;

// This publisher needs both capabilities. The application implements
// them independently and need not import the binding.
pub trait Handlers: Actions + Notifications {}
impl<T: Actions + Notifications> Handlers for T {}

#[derive(Clone)]
pub struct Local(Arc<Routes<dyn Handlers>>);

impl Local {
    pub fn new() -> Self {
        Self(Arc::new(Routes::new()))
    }

    pub fn mount<'a>(
        &'a self,
        name: &str,
        td: &mut Value,
        app: Arc<dyn Handlers>,
    ) -> Result<Mount<'a, dyn Handlers>> {
        for (section, op) in [
            (
                "properties",
                json!(["observeproperty", "unobserveproperty"]),
            ),
            (
                "actions",
                json!(["invokeaction", "queryaction", "cancelaction"]),
            ),
            ("events", json!(["subscribeevent", "unsubscribeevent"])),
        ] {
            for (key, item) in td[section].as_object_mut().ok_or(Error::Description)? {
                if section == "properties" && item["observable"] != true {
                    continue;
                }
                let form = json!({"href": format!("fixture://{name}/{section}/{key}"), "op":op});
                super::add_form(item, form);
            }
        }
        self.0.insert(name, app)
    }

    fn route<'a>(&self, href: &'a str, section: &str) -> Result<(Arc<dyn Handlers>, &'a str)> {
        let (name, path) = href
            .strip_prefix("fixture://")
            .and_then(|s| s.split_once('/'))
            .ok_or(Error::Description)?;
        let (kind, key) = path.split_once('/').ok_or(Error::Description)?;
        if kind != section {
            return Err(Error::Description);
        }
        Ok((self.0.lookup(name)?, key))
    }
}

impl Binding for Local {
    fn invoke<'a>(
        &'a self,
        form: Form<'a>,
        input: &'a Value,
    ) -> Result<Option<BoxFuture<'a, Invocation>>> {
        // This fixture uses a single target for the whole action.
        if !super::plain_json(form)
            || !form.declares("queryaction")?
            || !form.declares("cancelaction")?
        {
            return Ok(None);
        }
        Ok(Some(Box::pin(async move {
            let (app, name) = self.route(form.href, "actions")?;
            app.invoke(name, input)
        })))
    }

    fn listen<'a>(
        &'a self,
        form: Form<'a>,
    ) -> Result<Option<BoxFuture<'a, Box<dyn Subscription>>>> {
        if !super::plain_json(form) {
            return Ok(None);
        }
        Ok(Some(Box::pin(async move {
            match form.op {
                "observeproperty" => {
                    let (app, p) = self.route(form.href, "properties")?;
                    app.watch(Source::Property(p))
                }
                "subscribeevent" => {
                    let (app, e) = self.route(form.href, "events")?;
                    app.watch(Source::Event(e))
                }
                _ => Err(Error::Unsupported),
            }
        })))
    }
}
