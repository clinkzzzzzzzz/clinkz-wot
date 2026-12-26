# ClinkZ-WoT Engine · architecture and terminology

**Status** · This is an architectural proposal. The [Rust source](../architecture/lib.rs) makes ownership, selection, dispatch, termination and several failure paths concrete. [Executable scenarios](../architecture/host/scenarios.rs) use hand-built projections and test doubles. Parsing, substantial validation and real SDKs remain open. See [what can be checked](#what-can-be-checked) before drawing conclusions from the sketches.

## The model at a glance

A **Thing** is a physical or virtual entity with a network-facing WoT Interface. A **Thing Description** (TD) says how to interact with it. The software behind a Thing need never have used ClinkZ. The **Engine** interprets that description and makes the declared interactions available in a configured **Servient**. An application decides which Things to use, the effects it intends, what to expose and who gets access.

```mermaid
flowchart TD
    M["Thing Model and choices"] --> D["Partial TD owned by the author"]
    D -->|complete| A["Independent admission"]
    J["TD document with retrieval context"] --> A
    A --> T["Individual ThingDescription"]
    T --> I["Inspect the TD and its Forms"]
    T --> C["Select one usable family per Consumer operation"]
    T --> P["Select every advertised Producer path"]
    T --> B["Translate declarations and routes for a target"]
    C -->|attach| U["Independent ConsumedThing"]
    P -->|check behavior and reserve routes| X["ExposedThing"]
    U --> W["Original interaction and continuation"]
    X --> W
    B --> F["Provisioned client or server"]
    W --> S["Bindings and driven facilities"]
    F --> S
```

**Product contract.** Admit a complete TD independently of protocols installed in the deployment. A Consumer must have a usable mapping for each effective operation at its declared scope. A Producer must serve each operation on every advertised Form. Include defaults, Thing-level operations, data and response branches, applicable security and required controls. Reject incomplete coverage before handing out a Thing. A complete selection establishes a capability under stated assumptions. Permission, present resource availability, successful delivery and a physical effect are separate facts.

**Application boundary.** Giving someone a direct reference delegates the operations reachable through it. ClinkZ assumes trusted local callers and conforming adapters. Applications manage distribution, retention, onward transfer and changes of business entitlement. The Engine has no registry of holders. It still keeps original work associated with its target, checks local retirement and reports what happened. Protocol enforcement and protection of credentials remain necessary even in a single-user process.

Start with [application composition](../architecture/application.rs). A reader with their own TD can skip discovery and model derivation. A binding author can start with the [SPI](../architecture/host/binding.rs). For borrowed device execution see [firmware](../architecture/firmware.rs).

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
| **Operation** | The intended interaction, such as `readproperty` or `queryaction`. | `Operation` names it, `Key` adds scope and name, `PreparedForm` binds one operation to one Form. `FormOp` stores that association in an image. A Thing-level operation has no named affordance. |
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

[TD terminology][td], [vocabulary][terms], [validation][validation], [context extensions][context] and [Thing Models][tm] inform the [description types](../architecture/host/description.rs). Distinguish the externally observable meaning from the choice of Rust storage.

| Concept | What a caller can rely on in the proposal |
|---|---|
| TD Document | `Document` carries bytes and the retrieval URI. The processor is intended to preserve the semantic tree. Byte order, whitespace and original JSON encoding have no round-trip guarantee. A different retrieval URI may change resolution. |
| Admitted individual | `ThingDescription` is cheap to clone. Read metadata, schemas, links, profiles, security definitions, Properties, Actions, Events and the complete declared tree via `source()`. Use `contexts()` together with inline contexts to interpret vocabulary at the original scope. The public API exposes no editable admitted tree. |
| Form | `forms()` visits each occurrence. `root_forms()` and `forms_at(Scope)` select a scope. Inspect `declared()`, expanded terms, `href()`, effective scheme, variables, declared security override, applicable `security()`, scopes, representation and ordered responses. The view carries its TD and can navigate to the declaring affordance. |
| Operation | `operations()` yields a scoped key and a Form for each effective use. A multi-operation Form has one source occurrence. A single use gets its own operation-specific mapping. A root key has no name. |
| Identity | A TD ID, inventory entry, endpoint, credential account, local attachment, invocation token and human caller answer different questions. Applications establish physical identity, including replacement. The Engine never joins work by matching titles, URLs or IDs. See [privacy][privacy]. |
| Storage | The individual owns source, metadata and Form occurrences. An internal `Structure` stores terms, schemas and operation indexes. Completing a draft can share it after full projection and structural equality. Address and extension changes can still alter binding eligibility. The complete source and individual terms cost space. Sharing is an optimization, with no memory or throughput claim. |

A Form carries the meaning of terms in scope. Unknown annotations may be retained. A binding must understand every convention needed for the behavior it advertises. Neither term preservation nor an unfamiliar prefix decides compatibility. Fail when required meaning cannot be established. Keep [public security metadata][security] separate from secrets. [An explicit Form selection replaces the Thing selection][security-use]. Multiple named requirements apply together. Follow referenced [combination schemes][combo], alternatives and scopes.

### Fixed and per-call values

An ordinary call needs only `consumer.consume(td)`. [`Fleet`](../architecture/application.rs) shows both a parameterized service and individually described devices.

* Use `td.fixed()` and `Fixed::set` to assign ordinary declared variables persistently. The value stays paired with this exact TD. `consume_fixed` and `prepare_fixed` accept that pair. No separate routing map or credential selector is required. A prepared selection belongs to its complete set of fixed operands.
* Name a declaration by `Scope` and variable name. A Thing variable used in six templates can be set once. An affordance's own declaration of the same spelling shadows it. Merge only ordinary variables used by the selected template. Validate scalar values and reject conflicts, unknown inputs and attempts to supply a reserved credential slot. Equal repeats are accepted. An omitted optional expansion and an empty string can mean different things. [TD variables][variables] · [Thing scope][thing] · [URI templates][template]
* A fixed variable constrains uses of that declaration. A Form that never references it gains no such constraint. A fleet application needing device confinement must select a mapping that enforces that boundary. The adapter must retain the original membership or operands so later control arguments cannot redirect work, even when independently valid. Some controls legitimately need new input, such as a server-issued identifier.
* On a new description, deliberately resolve names again. A title or base edit does not rewrite absolute addresses. A Consumer's local restriction does not justify advertising a parameterized Producer route while serving only one value.

### From model to individual

[TD §9.4][tmtd] describes derivation through a partial TD. `Processor::derive_partial` takes `Choices` containing substitutions and selected optional affordance pointers. Resolve extension/import dependencies from the supplied catalog, preserve required content and contexts, apply model choices and remove model markers. Keep model origin for reference resolution and the final document URI for the individual. A composition may need separate linked TDs for different submodel occurrences. The author coordinates those drafts and links. A flattening must disambiguate affected names and references. No automatic flattening is assumed.

The author can edit the actual `Draft` tree. `forms_mut` distinguishes root, Property, Action and Event, including identical names across maps. [`complete_level`](../architecture/application.rs) refuses an ambiguous match and fills only a missing `href`. Append another entry to offer an alternative. To replace one deliberately, inspect the expected entry in this draft and change that entry. Retain response and extension terms in their original scopes. Supply security definitions in the named map, activate references at the Thing and any overriding Forms, and add individual metadata to the root. Contributors must resolve conflicting edits explicitly. A positional list of unrelated communication fragments cannot say which of these actions was intended.

`Processor::complete` must check inherited model constraints and admit the whole edited document by the same rules as a supplied TD. A fresh independent author can supply a complete document directly. A draft cannot be consumed or exposed. If a listener has to reserve a public address first, its owner can keep that reservation inactive during authoring, then transfer it to the selected mount or release it on failure. That transfer is a facility responsibility. The model processor, fidelity checks and projection remain sketches.

## Selection and activation

A configured [`Builder`](../architecture/host/runtime.rs) accepts clients and servers independently. Use one Servient for shared closure or separate owners to close the roles independently. Applications can supply already-driven facilities. An SDK can serve more than one client. A configured role can create new work, so distributing it delegates more than distributing one continuation.

1. **Select.** [Preparation](../architecture/host/preparation.rs) sees an individual TD and this role's configured providers. Offer a primary Form and an ordered tuple containing one alternative per declared control to a Consumer binding. Try Forms in TD order, bindings in registration order, then control combinations. A finite primary has an empty tuple. An orphan control or uncovered operation prevents attachment. Ordinary consumption builds the selected table directly without lists of rejected candidates.
2. **Qualify together.** A binding inspects the complete TD through the path and commits to the tuple's representations, response branches, applicable protection, actual service association, unresolved operands and correlation. A Consumer must realize a complete applicable security choice. A Producer must honor all security alternatives it advertises. Two separate positive answers from a security provider and a protocol binding can have no choice in common. The configured binding must obtain a coherent answer. Providers may share verification or credential services. `Ok(None)` is an unsupported candidate. An error such as denial, conflict or capacity aborts selection. A failed call never triggers silent fallback or replay.
3. **Reuse.** `prepare` produces a completed selection specific to the individual, operands and configured role. Installation requires the originating role, even when a prepared value survives closure. Codecs have stable capabilities in a built configuration. Providers opt into `reusable` at build time only if decisions including declines, correlation and shareability are stable for that role's lifetime. All providers must opt in. Otherwise `attach` or `expose_prepared` reselects from all providers. The safe default can duplicate selection work. Use direct `consume` or `expose` for one use. Dynamic facilities must hold a valid association through activation and enforce changes during use.
4. **Activate the Consumer.** A reusable installation shares the selected methods and immutable target. Allocate fresh independent access. A method may return its existing adapter or use instructions privately compiled during qualification. A provider needing unique state can select afresh. Across TDs start with complete selection again. A binding can reuse an internal decoder while reconsidering a changed address, profile or extension. Rechecking only the old winner would miss a previously rejected alternative that has become usable.
5. **Activate the Producer.** [Producer preparation](../architecture/host/preparation.rs) groups candidates by operation and related controls. Search for a connected assignment covering every advertised operation/Form pair. A terminal action may finish without a job. A continuing route must connect to applicable controls and each control needs a continuing origin. [Exposure](../architecture/host/producer.rs) then checks this particular behavior, mounts all reservations while inactive and opens ingress once. Interrupted or failed installation drops provisional mounts. A reusable selection cannot reserve a listener twice. A late mount conflict fails exposure. The sketch does not search all alternative reservations after effects have started.

**Trade-offs.** One Consumer start must support all its declared controls together. This can decline profiles that require multiple incompatible starts. The Producer search may be expensive for ambiguous related groups. Provider order is a deployment choice. If a weaker alternative would violate the intended minimum, exclude it in the configured facility. A layout match alone can never justify reusing a completed selection. No capacity estimates follow from the algorithm.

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

* [HTTP](../architecture/bindings/http.rs) reads effective operations, expanded terms and representation choices. See [TD 1.1 HTTP defaults][http]. The configured pool qualifies a service. An acceptance indicating continuing work needs the explicit [job profile](../architecture/application/jobs.rs). The returned URI is an RPC query operand and a different HTTP operation's destination. A resolver relates authenticated issuer and subject, original exposure, action and native key. Removing an entry prevents future lookup. Previously resolved work may still exist.
* [MQTT](../architecture/bindings/mqtt.rs) shows a direct adapter with a narrow bodyless membership profile. A session decides whether a filter, audience, representation and delivery options are shareable. A receiver must match actual control operands to the original membership. A conforming source preserves an interrupted receive or reports a gap, and stops yielding after detachment. Buffer limits, loss reporting and deferred cleanup need a real SDK contract.
* [Gateway](../architecture/application.rs) checks the inbound caller, maps a named read, clears unrelated variables and records the upstream outcome privately. Its shared upstream service account represents a separate association. The downstream handler can fail or be withdrawn after a valid upstream reply. Upstream evidence does not automatically belong to the downstream caller.
* [Data](../architecture/host/data.rs) has a structured path and an optional streamed read. See [media types][archMedia], [data schemas][schema] and the informative [operation mapping][op-data]. Parsing a TD cannot verify the Thing's [live behavior][behave]. The adapter owns wire classification and any profile envelope. The Engine checks selected branch, directional data and final Action output. See [TD §8.2][data] on extra returned members and tuple items. Filtering information for onward release remains an application concern. The stream admits each buffer write before handing memory to the adapter. Only verified EOF establishes `Complete`. A cancelled or failed read may leave provisional bytes. A deployment promising verified-only release needs private staging or a suitable representation.

## Continuing work and outcomes

See [Consumer](../architecture/host/consumer.rs), [Producer](../architecture/host/producer.rs) and the common [outcome types](../architecture/lib.rs).

| Term | Meaning and ownership |
| --- | --- |
| **Invocation** | One request to perform an Action. It may finish immediately, continue remotely or have an unknown outcome. The optional `Invocation` handle owns control capability, selected control paths and the original access. A Producer's application owns the actual `Job`. |
| **Observation** | Continuing interest in Property state. It can report changes without guaranteeing an exhaustive history. A recovery read is an application decision. |
| **Subscription** | Continuing interest in Events. The Rust `Subscription` handle also serves observations. It owns a binding `Source` and an optional termination Form. |
| **Logical subscription** | One receiver's interest, delivery options and right to detach. A `next` call borrows that receiver. Waiting alone consumes no global Engine permit. |
| **Physical subscription** | Protocol state backing one or more logical interests. The SDK or binding decides when session, filter, principal and delivery options permit sharing and when to remove it. |
| **Occurrence** | One Event happening or Property update. `Occurrence` names the member and data. The application owns the business meaning of loss or duplication. |
| **Notification** | Delivery of an occurrence to one receiver. The optional `EventReply` owns one return opportunity for that original occurrence and peer. Dropping it abandons that opportunity. |
| **Publication** | Here, offering an occurrence to matching mounted routes. `Receipt` reports each path's local enqueue result. `Responses` can report multiple replies. Unknown or silent recipients may be impossible to enumerate. Publishing a TD in a directory is a separate concern. |
| **Response** | A recognized reply to a particular operation. Host `ResponseId` retains the original TD, Form, operation and primary or [additional branch][additional]. The provisioned `Coordinate` is relative to one image. Additional branches can be successful. `Reply` carries the value. Consumer `Response` also distinguishes finished, accepted and subscribed results. |
| **Outcome** | What the caller learned from this attempt. `Outcome<T>` returns a result or `Error` with a cause, dispatch evidence and optional response coordinate. A declared negative reply is still a reply. A query may yield an alternative reply without a status. |
| **Effect** | A change in the Thing or external world. No universal `Effect::Confirmed` survives. `Dispatch` records only whether handoff to the relevant service was excluded, possible or accepted. Acknowledgement, completed Action and physical effect require different evidence. |

A timeout after a write may leave the effect unknown. A recognized response followed by malformed bytes retains its branch. A membership established before disclosure fails still counts as accepted. At ingress, `DispatchError` distinguishes rejection, handler failure, invalid output, withheld disclosure and failed reply delivery. A handler may have moved equipment before it failed. The [gateway](../architecture/application.rs) records the upstream outcome separately, then translates under its own TD. An application decides whether to repeat or compensate. The Engine never treats a missing response as proof that a second attempt is safe.

## Lifetime, authority and occupancy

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
| **Cleanup** | Release what the owner acquired. A binding owns native cleanup and pending teardown. Optional managed startup records the current service before awaiting it. Failure requests reverse closure and awaits joins. After interruption the caller can await `Startup::rollback`. |
| **Drop** | Rust's synchronous destruction hook cannot await confirmation. Dropping a `ConsumedThing` releases its methods. Independent invocations, subscriptions and replies keep their original access. The last strong owner releases local target state. Dropping a Servient signals closure without observing joins. |

For the [MQTT example](../architecture/bindings/mqtt.rs), two receivers can share one filter. The first leaves locally. Only the final departure might send an unsubscribe. Losing the acknowledgement can leave the last receiver uncertain. The binding owns the token and must keep progress observable across interrupted waits. Local abandonment remains possible even when authorization for a new protocol operation has been revoked.

`Origin` compares one local registration via a weak reference. `Revoker` is a separate weak right to close an attachment, including sibling continuations. An outstanding revoker keeps no target alive. Neither value can reopen a receiver or identify an application tenant. A caller holding a configured role can request another attachment. Revoking one use cannot prevent that independent creation.

If local admission wins a race with closure, the accepted step can execute later. A fresh delivery following a suspended wait must check again. Evidence about an accepted handoff, including an error delivered to the original publication sink, can remain observable after closure. No guarantee of forced wake, callback silence, acknowledged wire cancellation or immediate reclamation follows. A bounded cleanup promise requires cooperation at the actual queue, driver or writer. The application owns its tasks and retained references. Bindings and Engine code remain responsible for references and resources they keep themselves.

## Deployment language and provisioning

These are engineering choices unless attributed to WoT. Select them independently of the WoT role.

| Term | Recommended use |
| --- | --- |
| **Engine** | The Rust library providing description semantics, role preparation, operation selection, interaction identity and outcomes. It owns the storage it creates and the supervision it explicitly accepts. |
| **Deployment** | One configured combination of application, libraries, policies, execution and resources. The internal `Run` shares the local close flag across roles and their work. |
| **Host** | Convenient name for the `std` implementation in `host`. It uses runtime selection, shared allocations, dynamic dispatch and boxed futures. It can run on embedded Linux. |
| **Embedded** | A deployment context with particular resource, timing and integration constraints. Neither an OS nor an allocation model. |
| [**Device**][archDevice] and **firmware** | A device is physical equipment. Firmware is software provisioned to run on it. Either a device or a gateway can host many Things. Firmware may have runtime configuration. |
| **Runtime** and **executor** | Qualify runtime as WoT environment, Rust async runtime or execution time. An executor schedules tasks and polls futures. The application chooses it. `host::runtime` contains composition and authority, with no required executor trait. |
| **Driver** and **facility** | A driver advances a protocol or device. A facility is informal shorthand for a shared client, session, listener or pool. Neither requires universal Engine registration. A `Managed` service is optional when supervision is delegated. |
| **Provisioning** | Supplying a target with definitions, executable mappings, address operands and references to local security material. It can happen at build, installation or startup time. |

### Two construction paths

| Dimension | Runtime configuration | Provisioned execution |
| --- | --- | --- |
| Interpret and compile | `Processor` and role preparation in the process | A tool or capable device admits a TD or instantiates a TM, then runs [`generate`](../architecture/host/provisioning.rs) |
| Store and select | Shared semantics, exact selections and optional binding-owned compilation. The Producer may stage alternative assignments before mounting. | The target translator prepares schema checks and security slots and lowers the protocol mapping into its own `Code`. Select before emitting the image. |
| Execute | Trait objects and asynchronous calls into usable SDKs | [`Image`](../architecture/provisioned.rs) borrows the complete declarations and selected `Route<C>` slice. Each route couples a declaration to binding instructions. A concrete client or server checks actual support and dispatches directly. |
| Progress and storage | Application runtime and SDK. Continuing handles own their state. | Board loop, RTOS task or executor. Work can borrow buffers and peer state. Producer slots bound the actual stored handlers and reply paths. |

The [application tool](../architecture/application.rs) hands the image to a board-specific emitter. It must preserve both slices and their referenced data together. [Firmware](../architecture/firmware.rs) may borrow generated constants or provisioned storage. Coverage checks catch missing routes relative to those declarations. Trust in the projection itself belongs at provisioning. There is no assumed interchange format or universal instruction set.

A fixed board can use `no_std` without allocation. An RTOS target with `alloc` can own tables or replace images between uses. A runtime-configurable device can obtain a freshly translated image without parsing TDs locally. A general-purpose OS can also use fixed tables. Shared code covers operation relationships, Form coverage, delivery matching and outcome vocabulary. Scheduling, dispatch, storage and the lifetime of work can differ. A borrowed interaction ends within its supporting storage's lifetime. An independently retained interaction needs an owner that lasts long enough.

**Still open.** The public streaming surface, limits on ambiguous route selection, details of profile interoperability and storage for particular boards need evidence from real integrations. The names here identify responsibilities without settling those API choices.

The translator must encode compatible control choices together. The provisioned path assumes pairwise connection checks compose for that target's code. A target unable to make that commitment must reject the combination. An `Interaction` has a single borrowed reply opportunity for the current Event. Respond before polling again. Its adapter owns native correlation and expiry. The server checks route and buffer coordinates and keeps each pending handler beside its original reply. Native schema validation, authenticated peer evidence, transport progress, response branches and correct emitted code still require a trustworthy integration.

## What can be checked

Run these source-level checks from the repository root with an edition 2024 toolchain and the `thumbv6m-none-eabi` standard libraries installed. The tools and downstream examples are independent crates. Output goes outside the checkout.

```sh
set -e
out=$(mktemp -d)
compile_library() { rustc -D warnings --edition 2024 --crate-type lib "$@"; }
compile_library --crate-name wot architecture/lib.rs -o "$out/libwot.rlib"
compile_library --crate-name adapters --extern wot="$out/libwot.rlib" architecture/bindings/mod.rs -o "$out/libadapters.rlib"
compile_library --crate-name application --extern wot="$out/libwot.rlib" --extern adapters="$out/libadapters.rlib" -L dependency="$out" architecture/application.rs -o "$out/libapplication.rlib"
compile_library --cfg provisioned_only --target thumbv6m-none-eabi --crate-name wot architecture/lib.rs -o "$out/libwot_board.rlib"
compile_library --target thumbv6m-none-eabi --extern wot="$out/libwot_board.rlib" architecture/firmware.rs -o "$out/libfirmware.rlib"
rustc --edition 2024 -D warnings --test architecture/lib.rs -o "$out/scenarios"
"$out/scenarios"
rustfmt --check --edition 2024 architecture/lib.rs architecture/application.rs architecture/firmware.rs architecture/bindings/mod.rs
```

The [scenarios](../architecture/host/scenarios.rs) supply projections directly and poll controlled futures. They exercise selection, multiple lifetimes, response association, partial reservation failure, interrupted cleanup and provisioned controls. The projection fixtures bypass document admission. They provide no evidence of protocol I/O, scheduling fairness, race freedom, conformance, hardware execution or fleet capacity. `todo!` marks unfinished processing, including parsing, projection, model expansion, model fidelity, serialization and validation beyond the executable subset. Treat this revision as a design for independent study.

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
