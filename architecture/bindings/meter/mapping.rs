//! Qualify once for live use or emission. The application can also install a
//! read-back selection into a retained method, with the same TD checks.
use super::{Bank, Port, Read, Stored, exchange};
use std::sync::Arc;
use wot::{
    Failure,
    Operation::ReadProperty,
    provisioning,
    retained::{
        binding::*,
        description::{AffordanceKind, SecurityScheme},
        *,
    },
};

pub struct Mapper<'a> {
    pub port: &'a dyn Port,
    pub key_slot: u8,
}

/// This private convention maps one fixed resource to two equivalent banks.
/// Refuse a different key location, extra conjunct, unit or response contract.
fn compile(family: Family<'_>, key_slot: u8) -> Result<Option<Read>> {
    let path = family.start;
    let form = path.form();
    let td = path.description();
    let Some(AffordanceKind::Property { schema, .. }) = form.affordance().map(|a| &a.kind) else {
        return Ok(None);
    };
    let [failure] = form.additional.as_slice() else {
        return Ok(None);
    };
    let [security] = form.security() else {
        return Ok(None);
    };
    let Some(SecurityScheme::Scheme { scheme, parameters }) =
        td.security_definitions().get(security)
    else {
        return Ok(None);
    };
    if !td.profiles().is_empty()
        || path.key().op != ReadProperty
        || path.key().name.as_deref() != Some("x")
        || !family.controls.is_empty()
        || !schema.string_with_unit()
        || !matches!(schema.terms.get("unit"),Some(Value::Text(u)) if matches!(u.as_ref(),"C"|"F"))
        || !schema.read_only
        || scheme.as_ref() != "apikey"
        || !matches!(parameters.get("in"),Some(Value::Text(t)) if t.as_ref()=="header")
        || !matches!(parameters.get("name"),Some(Value::Text(t)) if t.as_ref()=="X-Meter-Key")
        || form.subprotocol.is_some()
        || form.coding.is_some()
        || !form.expanded().is_empty()
        || form.media_type.as_ref() != "application/json"
        || form.response.media_type != form.media_type
        || failure.success
        || failure.media_type != form.media_type
        || !failure
            .schema
            .as_ref()
            .and_then(|n| td.schemas().get(n))
            .is_some_and(|s| s.plain_string())
        || !form.scopes.is_empty()
        || !matches!(form.variables(),[n] if n.as_ref()=="id")
    {
        return Ok(None);
    }
    let (scope, var) = td.variable(&form.scope, "id")?;
    let Some(Value::Text(id)) = family.fixed.get(&scope, "id") else {
        return Ok(None);
    };
    let Ok(resource) = id.parse::<u16>() else {
        return Ok(None);
    };
    if scope != form.scope || !var.plain_string() || resource.to_string() != id.as_ref() {
        return Ok(None);
    }
    let Some((address, path)) = form
        .href()
        .strip_prefix("http://")
        .and_then(|s| s.split_once('/'))
    else {
        return Ok(None);
    };
    let Ok(endpoint) = address.parse() else {
        return Ok(None);
    };
    let bank = match path {
        "a/{id}" => Bank::A,
        "b/{id}" => Bank::B,
        _ => return Ok(None),
    };
    Ok(Some(Read {
        endpoint,
        bank,
        resource,
        key_slot,
    }))
}

fn confines(read: Read, scope: &Scope, name: &str, value: &Value) -> bool {
    matches!(scope,Scope::Property(p) if p.as_ref()=="x")
        && name == "id"
        && matches!(value,Value::Text(s) if s.as_ref()==read.resource.to_string())
}

impl provisioning::Translator for Mapper<'_> {
    type Code = Read;
    fn translate(&self, input: provisioning::Input<'_>) -> Result<Option<Read>> {
        let Some(family) = input.family else {
            return Ok(None);
        };
        let Some(code) = compile(family, self.key_slot)? else {
            return Ok(None);
        };
        match self.port.available(code) {
            Ok(()) => Ok(Some(code)),
            Err(Failure::Unsupported) => Ok(None),
            Err(cause) => Err(cause),
        }
    }
    fn confines(&self, code: &Read, scope: &Scope, name: &str, value: &Value) -> Result<bool> {
        Ok(confines(*code, scope, name, value))
    }
}

pub struct Binding<P> {
    pub port: Arc<P>,
    pub key_slot: u8,
    /// Pin the read-back choice. Refuse stale instructions until replaced.
    pub selected: Option<Stored>,
}

struct Method<P> {
    port: Arc<P>,
    code: Read,
}
impl<P: Port + Send + Sync + 'static> ClientBinding for Binding<P> {
    fn qualify(self: Arc<Self>, family: Family<'_>) -> Result<Option<Arc<dyn ClientMethod>>> {
        let Some(mut code) = compile(family, self.key_slot)? else {
            return Ok(None);
        };
        if let Some(stored) = &self.selected {
            let plan = stored.plan();
            let chosen = &plan.routes[0];
            if chosen.declaration != family.start.declaration() {
                return Ok(None);
            }
            let unit = family
                .start
                .form()
                .affordance()
                .and_then(|a| match &a.kind {
                    AffordanceKind::Property { schema, .. } => schema.terms.get("unit"),
                    _ => None,
                });
            if chosen.code != code
                || !matches!(unit,Some(Value::Text(u)) if chosen.unit==Some(u.as_ref()))
                || !family
                    .start
                    .description()
                    .operations()
                    .map(|(k, f)| wot::FormOp {
                        op: k.op,
                        name: k.name.as_deref(),
                        form: f.index(),
                    })
                    .eq(plan.declarations.iter().copied())
            {
                return Err(Failure::Conflict);
            }
            code = chosen.code;
        }
        match self.port.available(code) {
            Ok(()) => Ok(Some(Arc::new(Method {
                port: self.port.clone(),
                code,
            }))),
            Err(Failure::Unsupported) => Ok(None),
            Err(cause) => Err(cause),
        }
    }
}

impl<P: Port + Send + Sync> ClientMethod for Method<P> {
    fn confines(&self, _: &PreparedForm, scope: &Scope, name: &str, value: &Value) -> Result<bool> {
        Ok(confines(self.code, scope, name, value))
    }
    fn start<'a>(&'a self, call: Exchange, _: &'a Request) -> BoxFuture<'a, Outcome<Started>> {
        Box::pin(async move {
            call.admit().map_err(Error::before)?;
            let mut output = [0; 128];
            let (branch, body) =
                exchange(self.port.as_ref(), self.code, &mut output).map_err(|e| Error {
                    cause: e.cause,
                    dispatch: e.dispatch,
                    response: None,
                })?;
            let response = call.path().response(branch).map_err(Error::accepted)?;
            let len = body.map_err(|cause| response.failed(cause))?;
            let s = std::str::from_utf8(&output[..len])
                .map_err(|_| response.failed(Failure::InvalidData))?;
            Ok(Started::Finished(Reply {
                response,
                value: Some(Value::Text(s.into())),
            }))
        })
    }
}
