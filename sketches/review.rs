//! Phase 1 downstream application and executable examples.
//! Compiled separately from host.rs. Only public interfaces are available.
mod http;
mod lamp;
mod local;

use lamp::Lamp;
use local::Local;
use serde_json::{Value, json};
use sketch::{ConsumedThing, Error, Invocation, Properties, Read, Result, Servient};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

// The example bindings only understand a single representation.
// Other binding authors can choose a codec and handle their own subprotocol.
fn plain_json(form: sketch::Form<'_>) -> bool {
    let raw = form.raw;
    raw.get("contentType")
        .is_none_or(|v| v == "application/json")
        && [
            "contentCoding",
            "subprotocol",
            "response",
            "additionalResponses",
        ]
        .iter()
        .all(|k| raw.get(k).is_none())
}

// When more than one publisher serves an affordance, keep all its forms.
fn add_form(context: &mut Value, form: Value) {
    if let Some(forms) = context["forms"].as_array_mut() {
        forms.push(form);
    } else {
        context["forms"] = Value::Array(vec![form]);
    }
}

struct Routes<T: ?Sized>(Mutex<HashMap<String, Arc<T>>>);

struct Mount<'a, T: ?Sized> {
    routes: &'a Routes<T>,
    name: String,
}

impl<T: ?Sized> Routes<T> {
    fn new() -> Self {
        Self(Mutex::new(HashMap::new()))
    }

    fn insert(&self, name: &str, app: Arc<T>) -> Result<Mount<'_, T>> {
        let mut map = self.0.lock().unwrap();
        if map.contains_key(name) {
            return Err(Error::Conflict);
        }
        map.insert(name.to_owned(), app);
        Ok(Mount {
            routes: self,
            name: name.to_owned(),
        })
    }

    fn lookup(&self, name: &str) -> Result<Arc<T>> {
        self.0.lock().unwrap().get(name).cloned().ok_or(Error::Gone)
    }
}

impl<T: ?Sized> Drop for Mount<'_, T> {
    fn drop(&mut self) {
        // No user callbacks under the route lock. Existing calls retain their Arc.
        let removed = self.routes.0.lock().unwrap().remove(&self.name);
        drop(removed);
    }
}

// The application knows its chosen publishers. No runtime producer registry.
struct Exposure<'a> {
    td: Value,
    _http: Mount<'a, dyn Properties>,
    _local: Mount<'a, dyn local::Handlers>,
}

impl Exposure<'_> {
    fn describe(&self) -> Vec<u8> {
        serde_json::to_vec(&self.td).unwrap()
    }
}

fn expose<'a>(
    model: &Value,
    name: &str,
    app: Arc<Lamp>,
    http: &'a http::Server,
    local: &'a Local,
) -> Result<Exposure<'a>> {
    // The example model is fully expanded, with no optional or placeholder fields.
    let mut td = model.clone();
    td.as_object_mut().unwrap().remove("@type");
    td["title"] = json!(name);
    td["securityDefinitions"] = json!({"loopback":{"scheme":"nosec"}});
    td["security"] = json!("loopback");
    let web = http.mount(name, &mut td, app.clone())?;
    let direct = local.mount(name, &mut td, app)?;
    Ok(Exposure {
        td,
        _http: web,
        _local: direct,
    })
}

#[tokio::test]
async fn two_things_one_connection() {
    tokio::time::timeout(Duration::from_secs(5), example())
        .await
        .unwrap()
        .unwrap();
}

async fn example() -> Result<()> {
    let (client, server, drivers) = http::pair().await;
    let local = Local::new();
    let mut servient = Servient::default();
    servient.register("http", client)?;
    servient.register("fixture", local.clone())?;

    let model = lamp::model();
    // Force a conflict in the second publisher. The first lease must
    // unwind so the following exposure can reuse the same path.
    let held = local.mount("desk", &mut model.clone(), Lamp::new())?;
    assert!(matches!(
        expose(&model, "desk", Lamp::new(), &server, &local),
        Err(Error::Conflict)
    ));
    drop(held);

    let lamp = Lamp::new();
    let a = expose(&model, "desk", lamp.clone(), &server, &local)?;
    let b = expose(&model, "hall", Lamp::new(), &server, &local)?;
    let desk = servient.consume(&a.describe())?;
    let hall = servient.consume(&b.describe())?;

    let read = desk.reader(Read::Property("level"))?;
    let write = desk.writer("level")?;
    let all = desk.reader(Read::All)?;
    let other = hall.reader(Read::Property("level"))?;
    assert_eq!(write(json!(101)).await, Err(Error::Input));
    assert_eq!(read().await?, 0);
    let mut observation = desk.observe("level").await?;
    let mut event = desk.subscribe("high").await?;
    assert_eq!(lamp.receivers(), (1, 1));

    let Invocation::Running(mut first) = desk.invoke("waitAbove", json!(50)).await? else {
        panic!()
    };
    assert_eq!(first.status().await?, "pending");
    first.cancel().await?;
    assert_eq!(first.status().await?, "cancelled");
    let Invocation::Running(mut second) = desk.invoke("waitAbove", json!(80)).await? else {
        panic!()
    };
    assert_eq!(first.cancel().await, Err(Error::Conflict));
    write(json!(42)).await?;
    assert_eq!(second.status().await?, "pending");
    write(json!(89)).await?;
    assert_eq!(second.status().await?, json!({"output":89}));
    assert_eq!(observation.next().await?, Some(json!(89)));
    assert_eq!(event.next().await?, Some(json!(89)));
    assert_eq!(all().await?, json!({"level":89}));
    assert_eq!(other().await?, 0);

    for high in [88, 89, 90] {
        write(json!(0)).await?;
        write(json!(high)).await?;
    }
    assert_eq!(event.next().await, Err(Error::Lagged(1)));
    assert_eq!(event.next().await?, Some(json!(89)));
    event.stop().await?;
    drop(observation);
    assert_eq!(lamp.receivers(), (0, 0));

    selection_examples(&a.td, &servient).await?;
    assert!(matches!(
        expose(&model, "desk", Lamp::new(), &server, &local),
        Err(Error::Conflict)
    ));
    assert_eq!(read().await?, 90);
    // Dropping the consumer's ticket does not cancel the producer's job.
    drop(desk.invoke("waitAbove", json!(90)).await?);
    assert!(matches!(
        desk.invoke("waitAbove", json!(90)).await,
        Err(Error::Conflict)
    ));
    write(json!(91)).await?;
    let mut remaining = desk.observe("level").await?;
    let Invocation::Running(mut third) = desk.invoke("waitAbove", json!(90)).await? else {
        panic!()
    };
    drop(lamp);
    drop(a); // Unmount both routes. Last app owner closes channels and ends the wait.
    assert_eq!(remaining.next().await?, None);
    assert_eq!(third.status().await, Err(Error::Gone));
    assert_eq!(read().await, Err(Error::Gone));
    assert_eq!(other().await?, 0);

    drop((read, write, all, other));
    drop((desk, hall, b));
    drop(servient); // Last HTTP sender closes. Await both sides of the socket.
    for task in drivers {
        task.await.unwrap().unwrap();
    }
    Ok(())
}

async fn selection_examples(td: &Value, servient: &Servient) -> Result<()> {
    let mut copy = td.clone();
    copy["securityDefinitions"]["restricted"] = json!({"scheme":"basic"});
    copy["security"] = json!("restricted");
    let blocked = servient.consume(&serde_json::to_vec(&copy).unwrap())?;
    assert!(matches!(blocked.writer("level"), Err(Error::Security)));

    let form = &mut copy["properties"]["level"]["forms"][0];
    form["security"] = json!("loopback");
    form["op"] = json!("writeproperty");
    form["htv:methodName"] = json!("POST");
    let write_only: ConsumedThing<'_> = servient.consume(&serde_json::to_vec(&copy).unwrap())?;
    assert!(matches!(
        write_only.reader(Read::Property("level")),
        Err(Error::Unsupported)
    ));
    write_only.writer("level")?(json!(90)).await?;
    copy["properties"]["level"]["forms"][0]["htv:methodName"] = json!("DELETE");
    let unsupported = servient.consume(&serde_json::to_vec(&copy).unwrap())?;
    assert!(matches!(
        unsupported.writer("level"),
        Err(Error::Unsupported)
    ));
    Ok(())
}
