//! In-process transport double. A target resolves to an application by
//! name. An invocation returns the specific job and a watch returns the
//! receiver directly. The private "fixture" scheme has no wire contract.
use super::{Mount, Routes};
use serde_json::{Value, json};
use sketch::{Binding, Error, Feed, Form, Invocation, Live, Result, Watch, Work};
use std::sync::Arc;

#[derive(Clone)]
pub struct Local(Arc<Routes<dyn Live>>);

impl Local {
    pub fn new() -> Self {
        Self(Arc::new(Routes::new()))
    }

    pub fn mount<'a>(
        &'a self,
        name: &str,
        td: &mut Value,
        app: Arc<dyn Live>,
    ) -> Result<Mount<'a, dyn Live>> {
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

    fn route<'a>(&self, href: &'a str, section: &str) -> Result<(Arc<dyn Live>, &'a str)> {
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
    ) -> Result<Option<Work<'a, Invocation>>> {
        // This fixture uses a single target for the whole action.
        if !super::plain_json(form)
            || !form.offers("queryaction")?
            || !form.offers("cancelaction")?
        {
            return Ok(None);
        }
        Ok(Some(Box::pin(async move {
            let (app, name) = self.route(form.href, "actions")?;
            app.invoke(name, input)
        })))
    }

    fn listen<'a>(&'a self, form: Form<'a>) -> Result<Option<Work<'a, Box<dyn Feed>>>> {
        if !super::plain_json(form) {
            return Ok(None);
        }
        Ok(Some(Box::pin(async move {
            match form.op {
                "observeproperty" => {
                    let (app, p) = self.route(form.href, "properties")?;
                    app.watch(Watch::Property(p))
                }
                "subscribeevent" => {
                    let (app, e) = self.route(form.href, "events")?;
                    app.watch(Watch::Event(e))
                }
                _ => Err(Error::Unsupported),
            }
        })))
    }
}
