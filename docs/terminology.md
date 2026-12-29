# ClinkZ-WoT Engine · fourth Rust architecture draft

**Decision under review.** Define an interaction by its intended operation, original target, admissible data, protection, outcome and obligations until retirement. Supply the information needed to execute it when convenient. Choose ownership according to how long work must live. These are separate decisions.

A **Thing** can be physical or virtual. A **Thing Description** (TD) describes its WoT Interface. The software behind a Thing need never have used ClinkZ. The **Engine** connects that description with application behavior and protocol services. A Consumer uses the interface. An application exposing the interface supplies behavior through the Producer facilities. A gateway can do both. See [terminology and standards](#how-to-read-the-sources).

## Start with an interaction

A meter application wants to read the string Property `x` of resource 17. The [document](../architecture/checks/meter.td.json) omits `op`. Its read-only flag narrows the default to Read. Two Forms offer alternative endpoints, each with a header credential and a declared diagnostic branch. The installed mapping must preserve the selected resource, the Form-local response meaning and the unit. An absent status, a stale account and an authenticated negative reply can require three different application decisions.

```mermaid
flowchart TD
    D["TD bytes and retrieval context"] --> T["Admitted individual and effective operations"]
    T --> I["Inspect without any installed binding"]
    T --> Q["Qualify operation families and actual application obligations"]
    C["Policy, facilities, ordinary operands and limits"] --> Q
    Q --> M["Ready methods or instructions"]
    M --> P["Optionally transfer and verify"]
    P --> A["Install with current peer, behavior and resources"]
    M --> A
    A --> R["Retain work beyond the call"]
    A --> S["Borrow work within a scope"]
    R --> W["Apply the interaction contract to each attempt"]
    S --> W
    W --> B["Binding and driven communication service"]
    W --> O["Evidence, controls and retirement"]
```

**What a supported operation promises.** For the same interpreted individual and effective mapping, ordinary arguments, service assumptions and external events, the peer should see the intended operation on the same resource with the agreed representation and protection. Applications should see the same meaning of the reply, control the original work, and know what evidence and cleanup responsibilities remain. Legal schedules and buffer representations may differ. A change of unit, addressed member, principal, job, or strength of delivery evidence requires a new agreement. Refuse unsupported configurations before activation. A known handoff followed by a fault must remain distinguishable from refusal before that handoff.

| Decision | Typical choices | Where to start |
|---|---|---|
| Which capability is needed? | Inspect the TD, consume a Thing, expose a Thing, or combine roles | [Application](../architecture/application.rs) and [coverage](#what-counts-toward-coverage) |
| When can knowledge be prepared? | At each use, once in memory, in a separate tool, or at installation | [Selection](../architecture/retained/preparation.rs) and [provisioning](#preparation-and-provisioning) |
| Who must keep work alive? | An independent owner or the caller's loan | [Retained](../architecture/retained/consumer.rs) and [scoped](../architecture/scoped.rs) |
| Which communication service performs it? | Existing pool, listener, SDK, driven session or driver | [Binding example](../architecture/bindings/meter.rs) and [integration obligations](#implementing-a-binding) |
| What evidence exists? | Executed document-to-peer slice, controlled scenarios, target compilation or a proposed contract | [Reproduction and limits](#what-can-be-checked) |

The [shared types and rules](../architecture/lib.rs) and [plans](../architecture/plan.rs) need only `core`. The `std` feature adds the processor, preparation, translation and retained implementation. The two ownership mechanisms can be used in one program. `retained` describes the ability to keep work independently. `scoped` limits a loan to its supporting owners. The methods, plans, role handles and adapter traits are draft Rust interfaces. Stable wire formats, full TD admission and production bindings remain open.

**ClinkZ product contract.** Admit a complete TD independently of protocols installed in the deployment. A Consumer must have a usable mapping for each effective operation at its declared scope. A Producer must serve each operation on every advertised Form. Include defaults, Thing-level operations, data and response branches, applicable security and required controls. Reject incomplete coverage before handing out a Thing. A complete selection establishes a capability under stated assumptions. Permission, present resource availability, successful delivery and a physical effect are separate facts.

**Application boundary.** Giving someone a direct reference delegates the operations reachable through it. ClinkZ assumes trusted local callers and conforming adapters. Applications manage distribution, retention, onward transfer and changes of business entitlement. The Engine has no registry of holders. It still keeps original work associated with its target, checks local retirement and reports what happened. Protocol enforcement and protection of credentials remain necessary even in a single-user process.

## Using the roles

The following fragments use the [public application types](../architecture/retained.rs). They assume a configured role, a compatible TD, ordinary Rust error propagation, and an application deadline. See [executable paired calls](../architecture/checks/equivalence.rs) for configuration and error assertions.

```rust
use wot::{Operation, retained::*};

fn meter(td: &ThingDescription) -> Result<Fixed> {
    let mut target = td.fixed();
    let scope = Scope::Property("x".into());
    target.set(scope.clone(), "id".into(), Value::Text("17".into()))?;
    target.require(Key::named(Operation::ReadProperty, "x".into()), scope, "id".into())?;
    Ok(target)
}

async fn read(consumer: &Consumer, td: &ThingDescription, options: Options) -> Outcome<Reply> {
    let target = meter(td).map_err(Error::before)?;
    let thing = consumer.consume_fixed(target).map_err(Error::before)?;
    thing.read("x".into(), options).await
}
```

Inspect `reply.response.branch()` before treating a value as a reading. Use `Consumer::prepare_fixed` followed by `attach` for repeated activation. To serve an application, use `producer.expose(td, behavior).await`. The returned `ExposedThing` owns the mounts. Its drop or `withdraw()` closes that exposure. See [two roles in one process](../architecture/application.rs) and [the mixed gateway](../architecture/checks/equivalence.rs).

A caller with a trusted, selected plan can use the same Read intent while lending storage. The callback runs while the exchange still owns its bytes. Here an independent application value crosses that boundary. A no-allocator caller can copy into its own destination, decode, or use the view immediately as shown in [firmware](../architecture/firmware.rs).

```rust
use wot::{Branch, Error, Outcome, plan::Plan, scoped::{Buffers, Client, ConsumedThing}};

async fn sample<B: Client>(plan: Plan<'_, B::Code>, client: &B, peer: B::Peer)
    -> Outcome<(Branch, Vec<u8>)>
{
    let thing = ConsumedThing::install(plan, client, peer).map_err(Error::before)?;
    let mut packet = [0; 128];
    let storage = Buffers { input: &[], output: &mut packet, scratch: &mut [] };
    thing.read("x", storage, |id, bytes| Ok((id.branch, bytes.to_vec()))).await
}
```

For other operations use `thing.execute(request, options)` with retained results or `thing.begin(name, operation, buffers)` followed by polling a scoped interaction. A scoped Producer calls `ExposedThing::<_, _, N>::install(plan, server, application)` and advances its driver, handlers, intake and Event responses. [The downstream scenarios](../architecture/checks/scoped.rs) show complete implementations. Client and Server here are adapter roles. A Consumer can need a callback listener and a Producer can use a broker client.

## How to read the sources

| Publication and status | What to take from it |
| --- | --- |
| [Original Architecture §6.4][arch20] and [original Thing Description §5][td20], W3C Recommendations, 9 April 2020 | The interaction model, [Servient reference model][arch20s] and original TD vocabulary. Check the edition when interpreting omitted values. |
| [Architecture 1.1 §3][arch] and [TD 1.1 §5][terms], Recommendations, 5 December 2023 | Use [Architecture conformance][archCon] and [TD conformance][tdCon] to identify applicable requirements. [Architecture §6][system] contains requirements. [§8][archServ] is an informative reference architecture. |
| [WoT Discovery §§6–7][intro], Recommendation, 5 December 2023 | Introduction finds an exploration entry point. [Exploration][explore] obtains metadata. A caller may already have the TD. |
| [WoT Scripting API][script], Group Note, 3 October 2023 | [ConsumedThing][scriptC], [ExposedThing][scriptP] and [InteractionOutput][scriptOut] illustrate an application API. They do not prescribe Rust object lifetimes. |
| WoT Binding Templates, [May 2024 Group Note §4.1](https://www.w3.org/TR/2024/NOTE-wot-binding-templates-20240528/#x4-1-protocol-binding-templates), [retired 4 November 2025][templates] | Historical mapping examples. Check the applicable protocol, vocabulary and profile for actual wire rules. TD 1.1 itself supplies [HTTP defaults][http]. |
| [TD 2.0][td2], First Public Working Draft, [Binding Registry][registry], Draft Registry, and [Profiles][profiles], Working Draft, all dated 4 November 2025 | Evolving work. The asynchronous Action example illustrates a possible profile. This proposal makes no general claim of support for these publications. |

References point to dated editions. A normative assertion binds its specified subject. An informative diagram, a draft, a product coverage rule and a deployment's timeout policy have different authority. The sketches contain unfinished algorithms and make no conformance claim.

## Things, roles and interfaces

The main vocabulary comes from [Architecture 1.1 §3][arch]. The [software representations in §8.4][archThings] are illustrative.

| Term | Meaning and boundary | Representation here |
| --- | --- | --- |
| **Thing** | A physical or virtual entity abstracted for interaction. Its behavior, state and physical identity can outlive any local handle. | Concept only. No required base object or global device registry. |
| **Consumer** | An entity that uses a Thing through its described interface. | Public `Consumer` prepares descriptions and creates local handles. The application supplies intent. |
| **Producer** | In the [Architecture definition][archProducer], an entity capable of creating a TD for a Thing. **Exposure** is the act of making interactions available. | ClinkZ uses `Producer` for the exposure capability. `Processor` and application inputs can create the TD separately. A TD author need never open a listener. |
| **Servient** | Software stack that hosts Consumers, exposes Things or both. Network client and server directions depend on the binding. | Public `Servient` is the application's handle to configured roles and optional supervision. The entire deployment includes more than this value. |
| **Consumed Thing** | Local representation through which a Consumer uses one described target. Repeated consumption creates independent access. | Public `ConsumedThing` owns selected methods and a share of the target's local authority. |
| **Exposed Thing** | Local representation serving a Thing's interactions. The application supplies behavior. | Public `ExposedThing` owns the mounted routes. Each ingress retains its behavior and original target. |
| **Intermediary** | An entity that proxies, combines or augments Things behind a new WoT Interface. See [§6.1.3][archInter]. | An application such as [`Gateway`](../architecture/application.rs). Its two interactions have independent policy, outcomes and disclosure rules. |
| **WoT Interface** | The network-facing interface described by a TD. | The Rust TD and its Form views describe this interface. |
| **WoT Runtime** | Execution environment providing applications with WoT facilities. See [§8.2][archRt] and [alternative implementations][archImpl]. | A stack can distribute these jobs across library, application and SDK. No required `Runtime` object. |

### Interaction vocabulary

The [Interaction Model][archModel] maps application intent to the kinds of interaction a Thing offers. An [Interaction Affordance][core] describes an opportunity. A call is one use of it. The public description view `InteractionAffordance` holds common terms, variable schemas and Forms. `AffordanceKind` holds their differences.

| Term | What it means | How to read the TD and source |
| --- | --- | --- |
| [**Property**][property] | State that can be read, written or observed as described. | Check access flags and effective operations. An observation delivers state. Reading once creates no subscription. |
| [**Action**][action] | A request to perform a function or process. | Input, output, safety, idempotence and synchronicity describe different facts. Missing `synchronous` gives no timing promise. Acceptance and completion may be separate. |
| [**Event**][event] | An occurrence a Thing can report. | Distinguish subscription input, occurrence data, possible data response and cancellation input. Event history cannot generally be represented by the latest value. |
| [**Form**][form] | Instructions for performing one or more operations, including target, representation and applicable security. | `Form` borrows one occurrence from its TD. It includes the actual address, scope, vocabulary and all effective operations. |
| [**Link**][link] | A typed relationship to another resource. | `Link` supports navigation. A linked URL alone supplies no executable operation. |
| **Operation** | The intended interaction, such as `readproperty` or `queryaction`. | `Operation` names it, `Key` adds scope and name, `PreparedForm` binds one operation to one Form. `FormOp` stores that association in a plan. A Thing-level operation has no named affordance. |
| [**Protocol Binding**][archBind] | The mapping from abstract interaction to messages of a protocol. | Distinguish the mapping described by a Form from the software adapter implementing it and the SDK performing I/O. |

### What counts toward coverage

[TD 1.1 §5.3.4.2][form] gives the operation vocabulary. The table groups [Thing-level Forms][top] separately. A control is an operation associated with earlier work in this design.

| Scope | Effective operations in TD 1.1 |
| --- | --- |
| Property | `readproperty`, `writeproperty`, `observeproperty`, `unobserveproperty` |
| Action | `invokeaction`, `queryaction`, `cancelaction` |
| Event | `subscribeevent`, `unsubscribeevent` |
| Thing | `readallproperties`, `writeallproperties`, `readmultipleproperties`, `writemultipleproperties`, `observeallproperties`, `unobserveallproperties`, `subscribeallevents`, `unsubscribeallevents`, `queryallactions` |

An explicit `op` selects the declared operations. For an omitted `op`, compare [TD 2020 §5.4][defaults20] with [TD 1.1 §5.4][defaults]. The [2020 vocabulary][ops20] is smaller.

| Form location | 2020 default | 1.1 default |
| --- | --- | --- |
| Property | Read and write | Read and write, narrowed to read for `readOnly` or write for `writeOnly` |
| Action | Invoke | Invoke |
| Event | Subscribe | Subscribe and unsubscribe |
| Thing | No default | No default |

Thus a 1.1 Event Form without `op` needs a working unsubscription path. A Consumer cannot quietly ignore it. A single Thing-level read of all Properties also has its own semantics. Iterating individual reads does not establish support.

## Descriptions, authoring and identity

[TD terminology][td], [vocabulary][terms], [validation][validation], [context extensions][context] and [Thing Models][tm] inform the [description types](../architecture/retained/description.rs). Distinguish the externally observable meaning from the choice of Rust storage.

| Concept | What a caller can rely on in the proposal |
|---|---|
| TD Document | `Document` carries bytes and the retrieval URI. The processor is intended to preserve the semantic tree. Byte order, whitespace and original JSON encoding have no round-trip guarantee. A different retrieval URI may change resolution. |
| Admitted individual | `ThingDescription` is cheap to clone. Read metadata, schemas, links, profiles, security definitions, Properties, Actions, Events and the complete declared tree via `source()`. Use `contexts()` together with inline contexts to interpret vocabulary at the original scope. The public API exposes no editable admitted tree. |
| Form | `forms()` visits each occurrence. `root_forms()` and `forms_at(Scope)` select a scope. Inspect `declared()`, expanded terms, `href()`, effective scheme, variables, declared security override, applicable `security()`, scopes, representation and ordered responses. The view carries its TD and can navigate to the declaring affordance. |
| Operation | `operations()` yields a scoped key and a Form for each effective use. A multi-operation Form has one source occurrence. A single use gets its own operation-specific mapping. A root key has no name. |
| Identity | A TD ID, inventory entry, endpoint, credential account, local attachment, invocation token and human caller answer different questions. Applications establish physical identity, including replacement. The Engine never joins work by matching titles, URLs or IDs. See [privacy][privacy]. |
| Storage | The individual owns source, metadata and Form occurrences. An internal `Structure` stores terms, schemas and operation indexes. Completing a draft can share it after full projection and structural equality. Address and extension changes can still alter binding eligibility. The complete source and individual terms cost space. Sharing is an optimization, with no memory or throughput claim. |

A Form carries the meaning of terms in scope. Unknown annotations may be retained. A binding must understand every convention needed for the behavior it advertises. Neither term preservation nor an unfamiliar prefix decides compatibility. Fail when required meaning cannot be established. Keep [public security metadata][security] separate from secrets. [An explicit Form selection replaces the Thing selection][security-use]. Multiple named requirements apply together. Follow referenced [combination schemes][combo], alternatives and scopes.

### Executable document subset

The [reader](../architecture/retained/document.rs) uses a duplicate-rejecting JSON visitor with byte and depth limits. It admits a closed subset using the TD 1.1 context, a title, string Properties, access flags, optional unit, simple string variables, hierarchical absolute or root-relative Form URLs with whole-segment variables, read/write operations, no-security and header API key definitions, media types and additional responses with optional string schema references. The reader preserves the declared tree, resolves the template against an explicit base or retrieval context and indexes defaults once. It rejects unknown terms and unsupported shapes. A recognized document can still have no usable Binding. The [tests](../architecture/checks/equivalence.rs) inspect a CoAP endpoint without an installed CoAP adapter.

The [informative validation schema](https://www.w3.org/2022/wot/td-schema/v1.1) linked from [TD 1.1 Appendix B](https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#json-schema-for-validation) provides a separate structural check. It cannot establish semantic preservation or communication behavior.

The standard [TD `profile` field][thing] is metadata. The reader accepts absolute URI values and makes them inspectable. A Binding must determine which conventions it can honor. Dedicated implementation of the W3C Profiles draft is outside this proposal. A private job convention or the meter example does not imply support for a published profile.

Richer types in the Rust view describe the intended vocabulary. Projections for Actions, Events, root Forms, combinations, object schemas and the 2020 edition in the runtime tests are constructed synthetically. The reader does not provide general JSON-LD expansion, full URI Templates, graph validation or Thing Model processing. Do not ship a build with the `fixtures` feature.

### Fixed and per-call values

An ordinary call needs only `consumer.consume(td)`. [`Fleet`](../architecture/application.rs) shows both a parameterized service and individually described devices.

* Use `td.fixed()` and `Fixed::set` to assign ordinary declared variables persistently. The value stays paired with this exact TD. `consume_fixed` and `prepare_fixed` accept that pair. No separate routing map or credential selector is required. A prepared selection belongs to its complete set of fixed operands.
* Name a declaration by `Scope` and variable name. A Thing variable used in six templates can be set once. An affordance's own declaration of the same spelling shadows it. Merge only ordinary variables used by the selected template. Validate scalar values and reject conflicts, unknown inputs and attempts to supply a reserved credential slot. Equal repeats are accepted. An omitted optional expansion and an empty string can mean different things. [TD variables][variables] · [Thing scope][thing] · [URI templates][template]
* A fixed variable constrains uses of that declaration. A Form that never references it gains no such constraint. Call `fixed.require(key, scope, name)` to require a provider commitment on a particular operation. The selected method must attest confinement to that fixed resource, including expansion, redirects and any token or alias it relies on. The default is to decline. A fixed value alone does not imply this commitment. `Fleet::meter` requires it on every operation, including controls. It can open one meter even when the unconstrained service is ineligible. A dedicated mapping still depends on trusted knowledge of the service. The adapter must retain the original membership or operands so later control arguments cannot redirect work, even when independently valid. Some controls legitimately need new input, such as a server-issued identifier.
* On a new description, deliberately resolve names again. A title or base edit does not rewrite absolute addresses. A Consumer's local restriction does not justify advertising a parameterized Producer route while serving only one value.

**Inspect the installed selection.** The full TD lists possibilities. `thing.selected(&key)` returns the installed `Form`, scoped key and ordinary inputs for that operation. `Installed::inputs()` supplies the effective declaration scope, any fixed value, and whether a caller input is required, optional or derived by the adapter. Retrieve the schema through `form.description().variable(&form.scope, name)`. Supply required values without a fixed assignment. Omit derived values. The Engine rejects overrides before dispatch. The binding must make omission of an optional input meaningful. Credentials never appear in this view. The TD and ordinary values may themselves be sensitive.

A retained `Invocation` keeps `start`, `query_path` and `cancel_path`. A `Subscription` retains `start` and `stop_path`. These views survive handoff without retaining the original Thing's entire method table. Each control can need different input. On ingress the original `Job` or `Interest` receives the current peer, path, validated operands and deadline. The resolver must establish the association before dispatch. The application can use a new detail option without being able to retarget a job by changing its ID.

### From model to individual

[TD §9.4][tmtd] describes derivation through a partial TD. `Processor::derive_partial` takes `Choices` containing substitutions and selected optional affordance pointers. Resolve extension/import dependencies from the supplied catalog, preserve required content and contexts, apply model choices and remove model markers. Keep model origin for reference resolution and the final document URI for the individual. A composition may need separate linked TDs for different submodel occurrences. The author coordinates those drafts and links. A flattening must disambiguate affected names and references. No automatic flattening is assumed.

The author can edit the actual `Draft` tree. `forms_mut` distinguishes root, Property, Action and Event, including identical names across maps. [`complete_level`](../architecture/application.rs) refuses an ambiguous match and fills only a missing `href`. Append another entry to offer an alternative. To replace one deliberately, inspect the expected entry in this draft and change that entry. Retain response and extension terms in their original scopes. Supply security definitions in the named map, activate references at the Thing and any overriding Forms, and add individual metadata to the root. Contributors must resolve conflicting edits explicitly. A positional list of unrelated communication fragments cannot say which of these actions was intended.

`Processor::complete` must check inherited model constraints and admit the whole edited document by the same rules as a supplied TD. A fresh independent author can supply a complete document directly. A draft cannot be consumed or exposed. If a listener has to reserve a public address first, its owner can keep that reservation inactive during authoring, then transfer it to the selected mount or release it on failure. That transfer is a facility responsibility. Expansion and specialization must preserve per-occurrence provenance, including multiple surviving obligations at one escaped pointer. Compare inherited scoped contexts, resolved targets and protection with the **interpreted final TD** including its retrieval URI. A new relative endpoint can intentionally bind at deployment. An inherited reference tied to another base needs its original meaning preserved or an explicit refusal. The source shows the information flow. The model APIs currently return `Unsupported`. Full resolution, comparison, projection and semantic round trips remain open.

Discovery owns resolution of each relative next link at the actual page location and reapplies retrieval policy at each hop. Limit pages, recursive imports, expansion, context resolution and document size separately. Discovery gives neither execution authority nor a consistent inventory snapshot.

## Retained selection and activation

A configured [`Builder`](../architecture/retained/runtime.rs) accepts clients and servers independently. Use one Servient for shared closure or separate owners to close the roles independently. Applications can supply already-driven facilities. An SDK can serve more than one client. A configured role can create new work, so distributing it delegates more than distributing one continuation.

1. **Select.** [Preparation](../architecture/retained/preparation.rs) sees an individual TD and this role's configured providers. Offer a primary Form and an ordered tuple containing one alternative per declared control to a Consumer binding. Try Forms in TD order, bindings in registration order, then control combinations. A finite primary has an empty tuple. An orphan control or uncovered operation prevents attachment. This design allows controls only against continuing work. A synchronous-only start with a required continuing control cannot supply this family. Ordinary consumption builds the selected table directly without lists of rejected candidates.
2. **Qualify together.** A binding inspects the complete TD through the path and commits to the tuple's representations, response branches, applicable protection, actual service association, unresolved operands and correlation. A Consumer must realize a complete applicable security choice. A Producer must honor all security alternatives it advertises. Two separate positive answers from a security provider and a protocol binding can have no choice in common. The configured binding must obtain a coherent answer. Providers may share verification or credential services. `Ok(None)` is an unsupported candidate. An error such as denial, conflict or capacity aborts selection. A failed call never triggers silent fallback or replay.
3. **Reuse.** Consumer preparation selects methods. Producer preparation also takes and retains the application behavior. Only the originating live role can install a prepared value. Codecs have stable capabilities. Every provider must opt into `reusable` for a role to reuse a selection. That pledge covers declines, correlation and sharing for the role lifetime. Dynamic providers must preserve a valid association through activation and enforce changes during use. Otherwise `attach` or `expose_prepared` selects again from the saved inputs, including the earlier declines. This can retain two sets of methods and change the chosen Form. Prefer direct `consume` or `expose` for one use. Changing the TD starts full selection again.
4. **Activate the Consumer.** Create fresh access to the target even when methods are shared. Inspect the actual mapping after attachment. One start must support all declared controls together. Profiles requiring mutually exclusive starts need a different, explicit pre-call choice. Reusing a parsed structure, an adapter's private instructions or an SDK session never by itself establishes fresh eligibility.
5. **Prepare and activate the Producer.** `producer.prepare(&td, behavior)` fixes a stable application commitment for each operation/Form pair. `Behavior::answers` declares `Finish`, `Continue` or `Either`. Successful subscriptions continue, finite operations finish and Actions can allow both. A synchronous Action cannot continue. The selected `ServerMethod` must cover the entire offered set. A terminal-only mapping can serve a terminal application when synchronicity is unspecified. Alternate branches remain part of qualification. Match declarations before mounting and check actual results again after a handler. No type prevents an integration from misrepresenting its abilities. `expose_prepared(&prepared)` uses that same behavior. Prepare again to change it.
6. **Correlate before effects.** Each continuing start must have a compatible path for each declared control kind. Each control route requires a continuing origin. Shared resolver identity is necessary in the retained assignment algorithm. A positive `connects` commits to **every token** the start issues, together with the other connected controls. An issuer of either X or Y cannot claim success with Query only accepting X and Cancel only accepting Y. Refuse or specialize the issuer. Endpoints must share a wire convention regardless of Rust identity. Mount selected routes while inactive, then open ingress once. Interrupted or failed installation drops provisional reservations. A late reservation conflict fails exposure. No implicit second attempt follows an effect.

### Cost and refusal

The Consumer walks combinations in bounded depth. The Producer groups related routes, builds compatibility lists, rejects rows with no viable candidate and skips suffixes that cannot repair a failed prefix. This keeps cooperating publishers and avoids testing resolver relationships on every combination. The graph costs storage and worst-case assignment is still combinatorial.

`Builder::selection_limit` sets a fresh search allowance per selection. The draft default of 65,536 units is a tuning choice. Units cover considered Forms, candidate probes, control alternatives, offered publication members, candidate links and search scans/backtracking. Exhaustion returns `Capacity`, leaving feasibility undecided. `Unsupported` means no supported mapping was found after applicable exclusions. Neither result activates a subset. `on_refusal` optionally reports a single role, operation, TD Form index, obligation and cause for common coverage and mounting failures. Family and correlation errors identify a representative. Use `td.forms().nth(index)` in a trusted diagnostic context. No raw parameters or rejected-candidate log is needed.

This bounds the enumerated search, with a separate allowance for every fresh attempt. It gives no time or byte bound on callbacks, representations, schema traversals, graph entry contents, an individual allocation or repeated admissions. Deployments must bound those costs independently. Provider ordering is a deployment choice. Exclude any mapping below the minimum acceptable protection.

| Workload | What may be shared | What still varies |
|---|---|---|
| Sparse inventory | Stored TDs, prototypes and application records | Active access only when needed |
| Frequent attachment turnover | Stable completed selections, qualified code and clients | Fresh local authority per independent use |
| Many active Things | Immutable structures, instructions and eligible driven facilities | Individual operands, compatible service leases and live exchanges |
| Long-lived subscriptions | Compatible sessions and filters | Each logical queue, membership, progress, overflow behavior and original reply opportunities |

## Security and communication boundaries

**Application.** Choose a trusted recipient for an entire handle or retain the handle and provide a narrower service. A mutable receiver can stop and retrieve a backlog, and `next` can yield an owned `EventReply`. An `Invocation` can permit both query and cancel through a shared reference. A shared Thing can issue operations and produce owned continuations. Acquiring the weak revoker requires mutable access. A shared exposure can publish and choose a response sink. Copies of data, peer facts, the TD and diagnostics can themselves be sensitive. If a business entitlement must change at release time, the application must control the actual release. Trusted local delegation establishes no sandbox for hostile callers. [Architecture §10.2.1][isolation] · [credential isolation][custody]

**Engine.** Interpret effective TD security. Keep the selected work, original description, activation state and evidence together. Validate operation kinds, ordinary data and control relationships. Check a new local step before its handoff, including delivery after a wait. A business policy change alone makes no transition in this state. A new local holder has no effect on a protocol session.

**Adapter and facility.** Treat external TDs, redirects, callback URLs, job addresses, inbound data and claims as separate trust decisions. Confine document and context retrieval. Check actual destinations after expansion and at each redirect or retry. Keep secret URI and body parameters out of ordinary operands, logs and caches. Protect credentials in providers and constrain session reuse, refresh, revocation and reconnects. A changed account, trust domain or capability may require new qualification. A credential change alone cannot recall queued data. Apply the relevant [transport requirements][transport], including secure transport for a Thing open to anyone on the public Internet. [TD security configurations][secBeh] · [private security data][archPrivate]

**Producer.** Accept a verified `Peer` or an explicitly anonymous one from the trusted binding. Capture the exposure, operation, request and one-use return path before waiting. A request to query, cancel or stop reaches the original `Job` or `Interest` with the current caller. Enforce application policy there or in the trusted resolver when needed. Checking only the start handler would miss these controls. A name in a payload cannot attest the sender. When only a broker is authenticated, do not invent an end user. The integration must convey any additional required facts or enforce that constraint at its own boundary.

### Concrete paths

* [HTTP](../architecture/bindings/http.rs) reads effective operations, expanded terms and representation choices. For `readmultipleproperties`, [TD 1.1 §5.3.1.1][thing] gives a default array of names, [§6.3.9.6][top] illustrates a template convention and [§8.3.1][http] gives the HTTP GET default. [RFC 9110 §9.3.1][get] cautions against GET content without specific support. The example selects a static explicit POST with a request codec or a qualified GET variable derived from the requested names. The latter uses a private comma-separated convention, declines ambiguous names and refuses a competing fixed selector. A caller override fails locally. The adapter supplies exactly one `HttpPayload`. The SDK must encode the agreed template and actual destination and cannot silently substitute another list. Unsupported GET mappings decline. This example does not cover every HTTP convention.
* [MQTT](../architecture/bindings/mqtt.rs) shows a narrow bodyless membership profile. The SDK owns buffering, reporting loss, sharing and eventual cleanup. Filter, audience, delivery options and protection must be compatible. Correlate each stop with the original membership. Preserve an interrupted receive or signal a gap. See [membership turnover](#lifetime-authority-and-occupancy).
* [Gateway](../architecture/application.rs) exposes approved scalar reads. Check the installed upstream and advertised downstream paths, refuse variables or alternatives outside this mapping and compare supported schema terms including unit. Export only the approved string or a required string field. Check the caller and record the complete upstream result privately. A different business meaning still requires explicit translation. The account, original return path, outcome and withdrawal of each leg remain separate.
* [Data](../architecture/retained/data.rs) distinguishes application values, wire classification and profile envelopes. See [media types][archMedia], [schemas][schema] and the informative [operation table][op-data]. The executable subset covers strings, an optional unit annotation and constrained objects. Extra received fields can be retained while Consumer-generated undeclared fields are refused, following [TD §8.2][data]. Other schemas return `Unsupported`. Complete evaluation, including tuple items, remains open. The adapter must qualify and validate its native envelopes including QueryAllActions, acknowledgements, callbacks and successful alternatives. Decline any profile it cannot interpret. No universal status-list schema is inferred. Streams admit a write into caller memory before waiting. Cancelled or failed reads may leave provisional bytes. Only verified EOF establishes `Complete`. Verified-only release needs private staging or another suitable representation.

**Protected bodies.** [TD §5.3.3.1][security] allows a security parameter at an existing or inserted body location. An ordinary input and a complete wire object can have different required fields. Both preparation paths conservatively declines a Form with reachable body protection, including through a combination. A separate admissible header Form can still qualify for a Consumer. A Producer must cover every advertised Form and therefore refuses that exposure. A denial never selects a weaker mechanism. Full support needs application and wire constraints qualified together with private insertion/extraction, collision handling and the actual security choice. The provisioner must reject mappings it cannot protect. These checks depend on correct projection of effective terms and do not implement a verifier.

### Source, membership and audience

A source identifies which state changed or which Event happened. Membership determines which subscriptions match it. Audience policy determines who may receive it. For each observable member, the application declares canonical ordinary variable names through `Behavior::source`. A local declaration shadows a Thing declaration. An explicit empty list means one source. Omitting the commitment declines support. The same names serve all routes for that member. A provider must establish the meaning of aliases, including root and named routes, or decline during qualification.

Use `property_changed` or `emit` for single sources. For a parameterized source call `publish` with an `Occurrence` containing a member, resource values and data. The Engine checks the declared resource fields and schemas before offering the update to matching mounts. A binding retains resource and membership evidence, authorizes each recipient, validates inbound sources against the original selection and retains the response sink for that exact emission. The Engine cannot infer a physical identity from two equal names. [The meter scenario](../architecture/checks/publication.rs) supplies an explicit alias convention, distinguishes two equal scalar updates and delivers a late Event answer to its original sink.

## Continuing work and outcomes

See [Consumer](../architecture/retained/consumer.rs), [Producer](../architecture/retained/producer.rs) and the common [outcome types](../architecture/lib.rs).

| Term | Meaning and ownership |
| --- | --- |
| **Invocation** | One request to perform an Action. It may finish immediately, continue remotely or have an unknown outcome. The optional `Invocation` handle owns control capability, selected control paths and the original access. A Producer's application owns the actual `Job`. |
| **Observation** | Continuing interest in Property state. It can report changes without guaranteeing an exhaustive history. A recovery read is an application decision. |
| **Subscription** | Continuing interest in Events. The retained `Subscription` handle also serves observations. It owns a binding `Source` and an optional termination Form. |
| **Logical subscription** | One receiver's interest, delivery options and right to detach. A `next` call borrows that receiver. Waiting alone consumes no global Engine permit. |
| **Physical subscription** | Protocol state backing one or more logical interests. The SDK or binding decides when session, filter, principal and delivery options permit sharing and when to remove it. |
| **Occurrence** | One Event happening or Property update. `Occurrence` names the member, source operands and data. The application owns the business meaning of loss or duplication. |
| **Notification** | Delivery of an occurrence to one receiver. The optional `EventReply` owns one return opportunity for that original occurrence and peer. Dropping it abandons that opportunity. |
| **Publication** | Here, offering an occurrence to matching mounted routes. `Receipt` reports each path's local enqueue result. `Responses` can report multiple replies. Unknown or silent recipients may be impossible to enumerate. Publishing a TD in a directory is a separate concern. |
| **Response** | A recognized reply to a particular operation. A retained `ResponseId` retains the original TD, Form, operation and primary or [additional branch][additional]. A scoped `Coordinate` is relative to the agreed plan and must travel with operation and attempt context. Additional branches can be successful. `Reply` carries the value. Consumer `Response` also distinguishes finished, accepted, subscribed and recoverable acknowledgement failure. |
| **Outcome** | What the caller learned from this attempt. `Outcome<T>` returns a result or `Error` with a cause, dispatch evidence and optional response coordinate. A declared negative reply is still a reply. A query may yield an alternative reply without a status. |
| **Effect** | A change in the Thing or external world. No universal `Effect::Confirmed` survives. `Dispatch` records only whether handoff to the relevant service was excluded, possible or accepted. Acknowledgement, completed Action and physical effect require different evidence. |

A timeout after a write may leave the effect unknown. A recognized response followed by malformed bytes retains its branch. A membership established before disclosure fails still counts as accepted. At ingress, `DispatchError` distinguishes rejection, handler failure, invalid output, withheld disclosure and failed reply delivery. A handler may have moved equipment before it failed. The [gateway](../architecture/application.rs) records the upstream outcome separately, then translates under its own TD. An application decides whether to repeat or compensate. The Engine never treats a missing response as proof that a second attempt is safe.

### When the acknowledgement is damaged

An accepted Action may still have a usable reference. In the [private job profile](../architecture/application/jobs.rs), the returned URI is an RPC operand for Query and the actual HTTP destination for Cancel. Verify the account, actual respondent, association, audience, integrity and expiry. The service can attest an independent location. The profile must separately agree. A valid acknowledgement can also support a body-dependent reference. A positive attached response with a failed body or invalid acknowledgement schema can yield `Response::Recovery { failure, invocation }` only with independent evidence, declared controls and live local access. The failure retains the original response. A denial, foreign coordinate, negative branch or absent evidence cannot authorize recovery. `inspect_recovery` borrows the result so even a failed Query preserves the handle. A primary Query needs status. A negative alternative has none. Only a completed status carries final output, checked against the Action. A profile must reconcile any encoded envelope with the typed status.

The draft [Profiles example][profiles] uses both Location and a body. The example here assumes its own agreement. A success code cannot establish that agreement. Never replay merely because a result is unavailable. See [RFC 9110 §9.2.2][retry]. A cancelled future may leave no result recipient. The binding owns abandonment of registrations and native resources, the Producer owns execution and job expiry, and deployments needing later reconciliation must arrange it before submission. No durable lookup or cancellation follows from Drop. Expiring a lookup does not recall a previously resolved job.

## Lifetime, authority and occupancy

The following table describes the retained facilities. See [unfinished work](#decisions-about-unfinished-work) for the scoped equivalents.

**Object lifetime** answers who can still use storage. **Execution authority** answers which new steps may be accepted. **Resource occupancy** answers what is still held, by whom. A revoked receiver can still own a queue. A dropped control can leave a remote Action running. A single connection can support many active targets.

| Term | Promise and limit in this proposal |
| --- | --- |
| **Activation** | Open local admission once. During exposure the Engine checks behavior and stages all mounts before activation. Failure drops provisional mounts. No distributed transaction is implied. |
| **Revocation** | `ConsumedThing::revoke` or a retained weak `Revoker` closes one attachment to new admissions. The final successful local check accepts that step. Work already accepted can be submitted later. Pending waits need not wake immediately. Disclosure has its own check. |
| **Withdrawal** | `ExposedThing::withdraw` or its destructor revokes access and releases its own mounts. An old ingress, job key or reply path cannot be redirected to a replacement. Application job retention and directory updates have separate owners. |
| **Cancellation** | Cancelling a Rust future stops polling it. Requesting Action cancellation is a new authorized interaction. Its response may acknowledge only the request. |
| **Detachment** | Release one receiver's interest. Ordinary destruction of a subscription delegates local release to the binding. A shared broker filter can remain live for others. |
| **Termination** | `stop(&mut self, …)` requests the declared operation. Invalid input preserves the receiver. Inspect `termination()` after failure or interruption. `Receiving` means still attached, `Detached` means local release only, `Pending` means cleanup is outstanding, `Confirmed` needs physical evidence and `Uncertain` means the binding cannot establish the result. A retained receiver may support resuming or retrying. Optional `settle` only observes an existing attempt, even after retirement. No automatic replay. |
| **Draining** | An application sequence, such as ceasing new requests, stopping desired subscriptions and waiting for owned tasks. The Engine has no universal work counter or public `drain`. Issue desired controls before revoking authority. |
| **Shutdown** | `Servient::shutdown` closes deployment admission and awaits explicitly supervised services. Interrupted or failed joins remain observable on the owner. Success says nothing about external SDKs, retained handles, application tasks or remote operations. |
| **Cleanup** | Release what the owner acquired. A binding owns native cleanup and pending teardown. Optional managed startup records the current service before awaiting it. Failure signals closure in reverse order and polls joins together so a dependent service can make progress. Completed joins stay recorded through an interrupted wait. Failed joins remain retryable. After interruption the caller can await `Startup::rollback`. |
| **Drop** | Rust's synchronous destruction hook cannot await confirmation. Dropping a `ConsumedThing` releases its methods. Independent invocations, subscriptions and replies keep their original access. The last strong owner releases local target state. Dropping a Servient signals closure without observing joins. |

For the [MQTT example](../architecture/bindings/mqtt.rs), two receivers can share one filter. The first leaves locally. Only the final departure might send an unsubscribe. Losing the acknowledgement can leave the last receiver uncertain. The binding owns the token and must keep progress observable across interrupted waits. Local abandonment remains possible even when authorization for a new protocol operation has been revoked. [MQTT 5 §§3.10.4 and 3.11.3][mqtt] allow buffered messages and require per-filter results. Match the connection, packet and corresponding reason. A new connection can independently receive the same publication if the broker processed its subscription first. Local send order across connections establishes no freshness boundary. A stronger business guarantee needs a source sequence or another protocol agreement.

`Origin` compares one local registration via a weak reference. `Revoker` is a separate weak right to close an attachment, including sibling continuations. An outstanding revoker keeps no target alive. Neither value can reopen a receiver or identify an application tenant. A caller holding a configured role can request another attachment. Revoking one use cannot prevent that independent creation.

If local admission wins a race with closure, the accepted step can execute later. A fresh delivery following a suspended wait must check again. Evidence about an accepted handoff, including an error delivered to the original publication sink, can remain observable after closure. No guarantee of forced wake, callback silence, acknowledged wire cancellation or immediate reclamation follows. A bounded cleanup promise requires cooperation at the actual queue, driver or writer. The application owns its tasks and retained references. Bindings and Engine code remain responsible for references and resources they keep themselves.

## Preparation and provisioning

**Configuration** supplies facilities, application behavior, ordinary operands, security policy, key references and limits. **Preparation** derives usable operations from one individual and these assumptions. **Provisioning** supplies prepared knowledge to an owner. **Installation** binds a selection to live collaborators, reservations and access. **Execution** checks each use and carries work through settlement. The application may combine several stages. Replacing a deployment never edits the meaning of already submitted work.

1. **Derive.** The [index](../architecture/retained/description.rs) expands effective operations once. A global prohibition must be evaluated before search. The shared `Search` walks primary Forms, providers and related control tuples lazily. Both the retained Consumer and [translator](../architecture/provisioning.rs) stop at a complete qualified family. An unexamined alternative cannot veto a winner. A decline permits another choice. A denial encountered in search aborts. Budget exhaustion is distinct. The retained search can try multiple providers. A translator is one concrete provider that may combine protocols. The control tuple, fixed values and individual are available to both. A translation receives representation metadata without runtime codec objects and must supply its own encodings.
2. **Choose how to store the result.** A retained selection includes live methods, TD and origin. A `Compiled` value keeps the intended `Fixed` inputs, all declarations and exact selected routes. Its borrowed `Plan` can be consumed in process or emitted. A `Route` carries scoped declaration, answer set, ordered additional success bits, Property unit where present and private code. This encoding can represent at most 32 additional branches per selected Form. Exceeding that bound returns `Capacity`. Richer schema, resource, source, credential and continuation rules have to survive in code, an agreed type or supporting storage. The unit check alone cannot establish domain compatibility.
3. **Verify the transfer.** Compare the actual target reader's output against the retained reference using `Compiled::verify`. This checks the intended role, interpreted source including contextual metadata, fixed values and confinement requests, declarations, selected routes and code equality. A fresh interpretation of the identical source at the same location can compare equal. Even an editorial change can require renewed preparation. `Code: Eq` must include every relevant dependency, including referenced data or immutable version identity. This check detects substitution relative to the reference held by the provisioning authority. It cannot detect an erroneous interpretation shared by writer and verifier. Test with independent inputs and peer observations. The [transfer helper](../architecture/application.rs) requires read-back after writing.
4. **Install.** A plan is a trusted input. A source-free worker cannot authenticate it or reconstruct omitted information. `Plan::qualify` checks role, coverage against supplied declarations, route membership, duplicates, answers, support and connected controls. The Producer also checks the actual application against the whole selected route before mounting. A scoped Producer with fixed restrictions is refused during translation. A parameterized advertised interface must serve its entire domain. Match code version, unit, actual address rules, supported encodings, source and security context at the integration boundary. Refuse changed assumptions. A role may independently retain the same prepared instructions. The [meter Binding](../architecture/bindings/meter/mapping.rs) can pin a decoded selection when qualifying a retained method. It still checks the individual and uses the retained owner. This is one implementation of reuse, with no general portable executable format.
5. **Run and replace.** The binding checks actual destinations, current credentials and capacity before submission. A rotated secret under the same account may remain eligible. Changed identity, audience, service association or representation can invalidate a path or require migration. A selected plan has no fallback. Replace it explicitly. A fresh retained attachment with mutable providers reconsiders all candidates. Existing attachments never silently redirect committed work. Keep old storage and native generations until late traffic is harmless, or quiesce and accept downtime. Separate systems must arrange authenticated transport, rollback and freshness. No shared pointer, clock, secret store or shared address space is required.

The [instrument convention](../architecture/bindings/meter.rs) shows the cost of specialization. A 14-byte versioned record fixes one or two ordered Forms, one string Read of `x`, the application unit, endpoint, bank, canonical numeric resource and key slot. The version fixes the role, branch grammar and representation. The static declaration array lives in the reader. A new mapping can need a new reader. Raw records are **not self-authenticating**. Testing a changed byte exercises decode and reference comparison. A changed valid record used without that verification can address a different resource.

## Implementing a Binding

Keep protocol vocabulary, mapping defaults, native identity and service integration in a concrete Binding. The Engine establishes the role, operation and occurrence, required related paths, known evidence and ownership. The application decides the business effect. Refuse an unsupported combination, including an incompatible schedule.

| Responsibility | Retained integration | Scoped integration |
|---|---|---|
| Finite Consumer | Qualify a `Family` and return a `ClientMethod`. Validate before handoff and recognize the reply under its Form. | Translate the same family or supply a trusted equivalent. Implement `Client::supports`, `start` and a work value with `poll` and `output`. No control implementation needed for a finite mapping. |
| Continuing Consumer | Hand off an owned Action control or a logical receiver and independent reply opportunity where supported. | Keep native work under the loan. Implement compatible controls, serial correlation, response opportunity, observable termination and driver cleanup for the capabilities claimed. |
| Producer | Match an application offer, compatible resolvers and a mount per advertised path. Preserve the original return path. | Check the route and application agreement, reserve all paths, resolve each inbound peer and token, and transfer any continuation before disclosure. `Server<'plan>::mount` can retain the loaned table. |
| Data | The Engine checks structured data in its supported subset. A codec handles representation. Native services must validate envelopes. | The mapping must validate input, member and resource, representation, schema and protection before effects and disclosure. The Engine checks structural evidence and the length of the view it hands out. |
| Progress | SDKs can be externally driven. Supervision is optional. | A driver or application loop advances remaining work. Short-lived inputs to synchronous registration, control, reply or publish calls must be consumed, copied or declined before returning. |

See the [mapper](../architecture/bindings/meter/mapping.rs), [shared operation](../architecture/bindings/meter.rs) and [caller-owned service](../architecture/checks/equivalence.rs). The mapper decides eligibility, security slot and target. The two adapters use the same operation to recheck availability, hand off the GET, classify status and inspect decoded output. Here 404 maps to one declared diagnostic by private agreement. TD metadata alone cannot imply that mapping. The port privately supplies a test header. Its synchronous bridge to a current-thread Tokio runtime is suitable for this synchronous test caller. Inside an async runtime use a native asynchronous adapter or separate driver. The meter adapter refuses unknown `profile` values because it cannot establish compatibility. Ordinary WoT use needs no such metadata.

The retained implementation uses `Arc`, `Send + Sync` facilities, owned values and erased futures to support heterogeneous registrations and handoff. The scoped implementation uses generic associated work types to borrow a client, peer and buffers. The latter trait is [not dyn-compatible](https://doc.rust-lang.org/reference/items/traits.html#dyn-compatibility). A smaller borrowed `&dyn Port` behind a concrete driver still works with a non-`Send` service. [`no_std`](https://doc.rust-lang.org/reference/names/preludes.html#the-no_std-attribute) changes library linkage and prelude. A deployment can provide `alloc` separately. [`Arc`](https://doc.rust-lang.org/alloc/sync/struct.Arc.html) needs pointer atomics. These are capability choices. A fixed Linux gateway and runtime-configurable firmware can share the same record reader. A [device][archDevice] is equipment, firmware is software, and host and embedded describe deployment circumstances.

## Decisions about unfinished work

The identity chain is the installed individual and role, selected operation/Form, intended resource, native work or membership, and current attempt or occurrence. A binding can implement these associations with an owned handle, a typed loan, or a checked native slot. The discriminator for reused slots must remain valid after a loan ends. Two Invokes on one attachment are still separate. Neither TD identity nor a response coordinate authenticates a particular call.

* **Result.** [`Branch`, `ReplyKind` and `Error::checked`](../architecture/lib.rs) provide common rules. Retained results also check the individual and scoped key. Scoped reports must match the work's start or an outstanding tagged attempt, the actual Form, the ordered branch and success bit, the permitted result and the disclosed range. A trustworthy response survives a later data error. A foreign coordinate is removed while independent dispatch evidence survives. A stale control completion cannot complete the current one. Errors from the application handler and the return path describe different handoffs. Native peer and packet correlation remain binding duties.
* **Starting.** A scoped `begin` obtains local work. Controls open only after a valid `Accepted`, a supported `Recovery` or a validated `Subscribed`. A driver must independently verify the token before reporting recovery. A rejected, terminal or failed start cannot authorize later controls. The scoped Action Query reports a typed state or an allowed additional reply. Its mapping checks any final output and the status envelope. Cancellation success may mean only receipt of the cancellation request.
* **Progress.** Check `ConsumedThing::progress(action)` on the retained role or `progress()` on the scoped handle before invoking. The commitment is fixed at selection or installation and follows a retained `Invocation` through delegation. `Serial` promises no overlap. A stalled Query can prevent timely Cancel. A scoped serial mapping refuses an overlapping control with `Conflict`. `Independent` commits the driver to progress Cancel while Query is outstanding. The scoped implementation permits one outstanding attempt per kind with distinct serials. The retained API can issue concurrent calls, but only an explicit mapping commitment and a driven service justify relying on progress. Neither mode promises deadlines or fairness by itself.
* **Subscription.** An acknowledgement and the first value have different meanings. A scoped Event response stays attached to its occurrence. Polling or controlling while the opportunity is open returns `Conflict`. Respond once or explicitly discard it before advancing. A failed response consumes the opportunity. Native expiry can still prevent a reply. Use a retained `EventReply` if another task or a later poll must precede the response. For a scoped stop, finish polling the submitted attempt, inspect `termination()`, then use `poll_settle` where supported to observe pending or uncertain cleanup without a new request. The mapping owns physical retirement after Drop. An application needing later evidence must preserve an observer.
* **Producer.** The [scoped scheduler](../architecture/scoped.rs) rotates across `N` pending handlers and preserves independent driver progress under full intake. Advance the driver, accepted work, response intake and new requests fairly. `N` does not bound native jobs, queues or emission registrations. A handler holding the final slot cannot depend on another request entering that same set. Transfer the job or membership promptly with `Completion::issued`, provide independent service, or decline at qualification. The Engine cannot infer dependency cycles in arbitrary behavior. The same hazard exists in listener pools. Before fan-out the server must validate the canonical source, data and required responses across routes. Track the original emission, membership, respondent and expiry. Local enqueue is per route and gives no guarantee for all recipients.

## Alternatives and costs

* Keeping independent public interpretations for each deployment would require every change in operation and error semantics to be rediscovered and tested twice. The design shares interpretation, selection and cheap checks. Adapter-specific validation still needs differential tests, especially for generated code.
* A universal borrowed driver would force dynamic plugin users to adapt around generic lifetimes. Requiring independent retained handles everywhere would impose ownership and synchronization costs on synchronous integrations. Use separate Rust lifetimes at the point where work can escape. Moving an application that delegates a reply requires a longer-lived owner, a bounded slot or a change to the service.
* Requiring a universal executable image would make direct SDKs implement an extra language and make its representation expensive to revise. Today a plan binds one concrete code type. An enum can combine bindings at a cost determined by its largest case. A separate tool or an application can provide policy and packaging. The price is trust in the translator, the reader and the equality of code. Revisit this choice if independently distributed implementations need a stable artifact format.
* Table qualification performs repeated scans, on the order of declarations times routes plus routes squared, excluding callbacks and string costs. Route lookup is linear. Compare real inventories before indexing. Measure flash, allocation, stack, queue high water, withdrawal, control latency and abandonment under load before choosing a production mechanism. A simpler implementation meeting both sets of lifetime obligations at measured cost would justify consolidation. A real protocol with the necessary identity or progress evidence that the interfaces cannot express would justify revising them.

## What can be checked

From the repository root with Rust 1.95.0, Cargo, rustfmt, Clippy and the two target libraries installed, run the following. The workspace builds the Engine, downstream adapters, the application and the firmware as distinct, unpublished packages. Test-only synthetic constructors are enabled by the application dev dependency. The separate target builds disable default features and use only the Engine, adapters and firmware.

```sh
set -eu
export RUSTFLAGS=-Dwarnings RUSTDOCFLAGS=-Dwarnings
cargo fmt --all -- --check
rustfmt --edition 2024 --check architecture/checks/layout.rs
cargo build --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo doc --locked --workspace --no-deps
cargo test --locked --workspace
cargo test --locked --workspace --release
for target in thumbv6m-none-eabi thumbv7em-none-eabihf; do
  cargo build --locked --target "$target" --no-default-features -p wot -p adapters -p firmware
  cargo build --locked --target "$target" --no-default-features -p wot -p adapters -p firmware --release
done
```

| Evidence | What it establishes and where it stops |
|---|---|
| [Document and peer comparison](../architecture/checks/equivalence.rs) | Reads a [TD](../architecture/checks/meter.td.json) through the public Processor. A separately scripted TCP peer observes Hyper requests, including the selected resource and a dummy header. Tests both owners and a pinned retained method, 404, malformed JSON value, lost connection, changed eligibility, credential reference, key rotation and a saturated permit. Mixed gateway ingress is injected. No TLS or real authentication. |
| [Transfer and replacement](../architecture/checks/equivalence.rs) | Mutates each byte of an independently expected record. Exercises source, unit, context, branch, security and operand mismatches. A non-thread-safe simulated port reads C, F, C across runtime changes on the test machine. Only the meter convention has this translation evidence. |
| [Structured scenarios](../architecture/retained/scenarios.rs) and [downstream tests](../architecture/checks/main.rs) | Synthetic projections cover directional validation, selection, controls, retirement and failure. [HTTP](../architecture/checks/requests.rs) includes six real loopback requests, including both named Reads. Cross-protocol jobs are scripted. [Publication](../architecture/checks/publication.rs) and [route assignment](../architecture/checks/routing.rs) use controlled collaborators. |
| [Scoped scenarios](../architecture/checks/scoped.rs) | Native view versus caller destination, forged reports, serial pressure, pending Query during Cancel, stop settlement, source validation, unit refusal, native slot reuse and rotating dispatch. These are controlled schedules. No real asynchronous Action or interrupt latency follows. |

For the optional [MQTT 5 experiment](../architecture/checks/broker.rs), use an isolated IPv4 loopback broker and a free port. The test exercises a shared filter, a one-item queue, an interrupted stop, a suppressed acknowledgement and a replacement connection. It uses a small test client, clean sessions and QoS 0.

```sh
out=$(mktemp -d)
printf 'listener 28883 127.0.0.1\nallow_anonymous true\npersistence false\n' > "$out/test.conf"
mosquitto -c "$out/test.conf" > "$out/broker.log" 2>&1 &
broker=$!
trap 'kill "$broker" 2>/dev/null || true' EXIT
sleep 1
kill -0 "$broker"
export WOT_TEST_PORT=28883
cargo test --locked -p application --test integrations -- --ignored --exact broker::shared_filter_gap_lost_completion_and_rejoin
cargo test --locked -p application --test integrations --release -- --ignored --exact broker::shared_filter_gap_lost_completion_and_rejoin
kill "$broker"
wait "$broker" || true
trap - EXIT
```

For the [layout probe](../architecture/checks/layout.rs), use the release artifacts above with Cargo's default target directory.

```sh
dir=target/thumbv6m-none-eabi/release
rustc --edition 2024 -D warnings --crate-type lib --target thumbv6m-none-eabi \
  -C opt-level=3 --emit=llvm-ir architecture/checks/layout.rs \
  --extern wot="$dir/libwot.rlib" --extern adapters="$dir/libadapters.rlib" \
  --extern firmware="$dir/libfirmware.rlib" -L dependency="$dir/deps" -o "$dir/layout.ll"
grep -E '^; layout::|ret i32' "$dir/layout.ll"
```

This toolchain produced 16 bytes for a declaration, 44 for a meter route, 48 for the decoded selection, 20 for a plan view, 72 for the particular interaction, 28 for a report and 332 for the meter future. These layouts overlap in ownership. Do not add them as a memory budget. The future includes private receive storage. Referenced tables, caller destination, communication service, executor and stack have separate costs. Compilation establishes neither board operation nor a throughput or capacity guarantee. The proposal makes no standards conformance, production security, universal interoperability or readiness claim.

[get]: https://www.rfc-editor.org/rfc/rfc9110.html#section-9.3.1
[retry]: https://www.rfc-editor.org/rfc/rfc9110.html#section-9.2.2
[mqtt]: https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html
[arch20]: https://www.w3.org/TR/2020/REC-wot-architecture-20200409/#x6-4-interaction-model
[arch20s]: https://www.w3.org/TR/2020/REC-wot-architecture-20200409/#x8-abstract-servient-architecture
[td20]: https://www.w3.org/TR/2020/REC-wot-thing-description-20200409/#x5-td-information-model
[defaults20]: https://www.w3.org/TR/2020/REC-wot-thing-description-20200409/#x5-4-default-value-definitions
[ops20]: https://www.w3.org/TR/2020/REC-wot-thing-description-20200409/#x5-3-4-2-form
[intro]: https://www.w3.org/TR/2023/REC-wot-discovery-20231205/#x6-introduction-mechanisms
[explore]: https://www.w3.org/TR/2023/REC-wot-discovery-20231205/#x7-exploration-mechanisms
[script]: https://www.w3.org/TR/2023/NOTE-wot-scripting-api-20231003/#sotd
[scriptC]: https://www.w3.org/TR/2023/NOTE-wot-scripting-api-20231003/#x8-the-consumedthing-interface
[scriptP]: https://www.w3.org/TR/2023/NOTE-wot-scripting-api-20231003/#x9-the-exposedthing-interface
[scriptOut]: https://www.w3.org/TR/2023/NOTE-wot-scripting-api-20231003/#x7-2-the-interactionoutput-interface
[templates]: https://www.w3.org/TR/2025/NOTE-wot-binding-templates-20251104/#sotd
[arch]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x3-terminology
[archCon]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x2-conformance
[system]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x6-abstract-wot-system-architecture
[archServ]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x8-abstract-servient-architecture
[archRt]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x8-2-wot-runtime
[archThings]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x8-4-exposed-thing-and-consumed-thing-abstractions
[archImpl]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x8-8-alternative-servient-and-wot-implementations
[archProducer]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#dfn-producer
[archInter]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x6-1-3-intermediaries
[archModel]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x6-5-interaction-model
[archBind]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x6-7-protocol-bindings
[archMedia]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x6-8-media-types
[archDevice]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#dfn-device
[archPrivate]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x8-5-private-security-data
[td]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x3-terminology
[tdCon]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x2-conformance
[validation]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x6-5-validation
[terms]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-td-information-model
[core]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-1-2-interactionaffordance
[action]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-1-4-actionaffordance
[property]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-1-3-propertyaffordance
[event]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-1-5-eventaffordance
[schema]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-2-1-dataschema
[security]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-3-1-securityscheme
[security-use]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x6-3-4-securitydefinitions-and-security
[link]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-4-1-link
[form]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-4-2-form
[op-data]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-4-2-1-mapping-op-values-to-data-schemas
[additional]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-4-4-additionalexpectedresponse
[defaults]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-4-default-value-definitions
[top]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x6-3-9-6-top-level-forms
[variables]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x6-3-9-1-urivariables
[context]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x7-td-context-extensions
[behave]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x8-behavioral-assertions
[data]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x8-2-data-schemas
[http]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x8-3-1-protocol-binding-based-on-http
[tm]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x9-thing-model
[tmtd]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x9-4-derivation-of-thing-description-instances
[privacy]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x11-privacy-considerations
[td2]: https://www.w3.org/TR/2025/WD-wot-thing-description-2.0-20251104/#sotd
[registry]: https://www.w3.org/TR/2025/DRY-wot-binding-registry-20251104/#sotd
[profiles]: https://www.w3.org/TR/2025/WD-wot-profile-20251104/#async-action-response
[thing]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-1-1-thing
[combo]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x5-3-3-4-combosecurityscheme
[template]: https://www.rfc-editor.org/rfc/rfc6570.html#section-2.3
[isolation]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x10-2-1-cross-script-security-risk
[custody]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x10-3-2-security-credentials-storage-risk
[transport]: https://www.w3.org/TR/2023/REC-wot-architecture11-20231205/#x10-5-secure-transport
[secBeh]: https://www.w3.org/TR/2023/REC-wot-thing-description11-20231205/#x8-1-security-configurations
