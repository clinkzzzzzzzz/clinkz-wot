# ClinkZ-WoT terminology and conceptual model

This is a reading companion to the [architectural sketch](../architecture/lib.rs). It uses WoT terms for what participants can observe and Rust terms for how this proposal represents them. **Public** means visible to an application or adapter in the sketch. **Internal** describes an implementation choice. Neither promises API stability.

## The model at a glance

A **Thing** is what the application interacts with. Its **Thing Description** tells a Consumer what interactions it offers and how to use them. A TD can describe a running system that has never used this library. A stored TD cannot execute anything on its own.

```text
Document ──admit───────────────────┐
Thing Model + inputs ──instantiate─┴─► Thing Description
                                        │
             ┌──────────────────────────┴─────────────────────────┐
      prepare for a role                               translate for a target
             │                                                    │
   shared Forms and mappings                       declarations + selected code
             │                                                    │
   attach target / mount behavior                     provision peer / server
             └──────────────────────────┬─────────────────────────┘
                               authorized interaction
                                        │
                        binding ↔ SDK or driver ↔ peer
                                        │
                     reply, continuing work or failure
```

The **Engine** supplies WoT semantics to a **Servient**. A Servient can consume Things, expose them or do both. Its application, bindings, execution environment and policies complete the stack. A battery-powered board and a cloud process can play the same role.

**ClinkZ product contract.** The supplied TD is the whole interaction contract. Admit it independently. For a Consumer, cover every effective operation at its declared scope through at least one compatible mapping. For a Producer, cover every operation on **every** advertised Form. Count defaults, Thing-level operations and controls. Alternative Consumer Forms may go unused. An unsupported combination fails attachment, exposure or provisioning. There is no second requirements language or implicit partial handle. Successful preparation alone proves neither coverage for an instance nor future availability, permission or success.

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
| **WoT Interface** | The network-facing interface described by a TD. | Concept only. The internal meaning of `Interface` below is narrower. |
| **WoT Runtime** | Execution environment providing applications with WoT facilities. See [§8.2][archRt] and [alternative implementations][archImpl]. | A stack can distribute these jobs across library, application and SDK. No required `Runtime` object. |

### Interaction vocabulary

The [Interaction Model][archModel] maps application intent to the kinds of interaction a Thing offers. An [Interaction Affordance][core] describes an opportunity. A call is one use of it. The public description view `InteractionAffordance` holds common terms, variable schemas and Forms. `AffordanceKind` holds their differences.

| Term | What it means | How to read the TD and source |
| --- | --- | --- |
| [**Property**][property] | State that can be read, written or observed as described. | Check access flags and effective operations. An observation delivers state. Reading once creates no subscription. |
| [**Action**][action] | A request to perform a function or process. | Input, output, safety, idempotence and synchronicity describe different facts. Missing `synchronous` gives no timing promise. Acceptance and completion may be separate. |
| [**Event**][event] | An occurrence a Thing can report. | Distinguish subscription input, occurrence data, possible data response and cancellation input. Event history cannot generally be represented by the latest value. |
| [**Form**][form] | Instructions for performing one or more operations, including target, representation and applicable security. | `Form` and `Endpoint` together hold the effective Form and its actual address and extension terms. The Form index is local to a TD. |
| [**Link**][link] | A typed relationship to another resource. | `Link` supports navigation. A linked URL alone supplies no executable operation. |
| **Operation** | The intended interaction, such as `readproperty` or `queryaction`. | `Operation` names it, `Key` adds scope and name, `FormOp` also identifies the Form. A Thing-level operation has no named affordance. |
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

## Descriptions and identity

[TD terminology][td], [validation][validation], [context extensions][context] and [Thing Models][tm] inform the [description sketch](../architecture/host/description.rs). The following public views can exist without a Servient.

| Term | Responsibility and lifetime |
| --- | --- |
| **Thing Description (TD)** | Structured metadata about a Thing. An admitted `ThingDescription` retains shared semantics, description metadata and an address table. Several TDs can describe the same Thing. |
| **TD Document** | A serialization of a TD. `Document` carries candidate bytes and retrieval context. The byte sequence can be released after interpretation. Semantic preservation does not imply byte-for-byte reproduction. |
| **TD Processor** | Software that reads or writes TD representations. `Processor` supplies admission and model processing. Serialization starts at `ThingDescription`. A TD consumer or producer in this sense may simply read or write documents. |
| **Thing Model (TM)** | Reusable description template, possibly incomplete. `ThingModel` retains model terms and origin. [Instantiation][tmtd] resolves references, applies substitutions and optional selections, supplies communication and other missing data from `InstanceSpec`, then admits the resulting TD. |
| **Vocabulary and extensions** | Vocabulary terms have meanings established by contexts and specifications. Preserve scope, spelling, nested terms and references. `Vocabulary` and `Endpoint` keep them available to interpreting bindings. Preservation alone cannot establish support for an extension. |
| [**Data Schema**][schema] | Description of permitted values and structure. `Schema` is shared metadata. Direction, operation and response branch determine which constraints apply. |
| [**Security Scheme**][security] | Public description of a security mechanism. `SecurityScheme` definitions are referenced by name. A Form's explicit [security configuration][security-use] replaces the Thing-level selection. Preserve conjunctions, alternatives and scopes. |
| [**URI variables**][variables] | Named operands for a URI template. Check their scoped schemas. Merge fixed Form operands with per-call values and reject conflicts before expansion. Resolve relative addresses with the applicable base and retrieval context. |
| **Discovery** | Finding and obtaining metadata. The optional `Discovery` adapter retrieves documents or directory pages under deployment trust policy. A directory registration and local execution permission are independent. |

### What may be shared

**Identity** needs a qualifier. The TD identifier, an inventory key, a security principal, a local attachment and an invocation token answer different questions. An application decides whether two descriptions represent the same device, including after replacement. See [TD privacy considerations][privacy]. The Engine never joins live work by matching a title, identifier or URL.

| Scope | What is retained | Who can reuse it |
| --- | --- | --- |
| **Definition** or shared semantic structure | `Interface` is a public immutable view of edition, vocabulary, affordances, links, schemas, security references, Forms and the effective operation index. | Admitted TDs with the same structure. Pointer equality is cheap. Structural equality is a conservative fallback. A common TM name alone is insufficient. |
| **Description metadata** | `Metadata` carries optional TD identifier, title, base and retrieval origin. `Endpoint` includes the actual `href` and Form extension operands, such as a topic. | A specialized TD reuses the definition after revalidation of its changed fields. Changed shared terms need a new admission. The former name `Identity` overstated what metadata establishes. |
| **Deployment-specific definition** | `PreparedConsumer` or `PreparedProducer` retains prepared Forms, codec choices, candidate bindings and access to deployment policy. | Reuse across compatible TDs in that deployment. Invariant compilation must leave addresses, credentials and variable operands open. |
| **Instance** | One particular described target in a deployment. `TargetConfig` adds optional principal, credential reference, routing and fixed variables. Passing a TD directly supplies empty overrides. | Create active methods or mounts only when needed. An application inventory can hold millions of device records without a task or attachment per record. The provisioned `Instance` borrows routes and a client and owns a peer. |
| **Registration** | Ambiguous shorthand. Installing a binding, mounting a route and registering a TD in a directory are separate actions. | No public `Registration` object. Internal `Access` holds one immutable target, the deployment reference and an activation flag. Opaque `Origin` compares local attachments without keeping one alive. |
| **Individual use** | Request, URI operands, deadline, authorization, original response path and possibly a continuation. | One exchange or continuing interaction. A replacement gets new authority even if it uses the same endpoint. |

## From description to execution

These are engineering decisions at different times. Several happen in one call. See [preparation](../architecture/host/preparation.rs), [bindings](../architecture/host/binding.rs) and [runtime integration](../architecture/host/runtime.rs).

| Term | Question answered | Decision and owner |
| --- | --- | --- |
| **Document admission** | Can this document be interpreted as a complete TD of the supported edition? | The processor parses the whole document, validates relationships and builds an independent description. Deployment resources and installed bindings do not decide validity. |
| **Validation** | Does this input satisfy the applicable constraints? | Check document structure, then semantic relationships. Later validate operands and payloads. Parsing alone cannot verify a live Thing's [behavioral assertions][behave]. |
| **Interpretation** | What do the supplied terms mean? | Resolve contexts, defaults, operation scope, schema and security references. Preserve material needed for later mapping. |
| **Preparation** | What work can this deployment share? | Role preparation enumerates Forms, prepares representations and obtains candidates. It can reject known gaps early. Some choices depend on actual targets. |
| **Compilation** | Which work can be performed once? | An optional `Compiler` produces a binding with reusable decisions for one operation and Form. A direct adapter simply shares itself. Provisioning can instead emit target code. |
| **Specialization** | Which values vary by target? | Description specialization substitutes metadata and endpoints. Binding specialization qualifies actual operands and may return the same adapter or a new method. Neither sends a request. |
| **Selection** | Which compatible mapping will service each operation? | The Engine checks security eligibility and control relationships. It tries alternatives before dispatch. This sketch selects one Consumer start with its controls, and a publisher for every Producer operation/Form pair. |
| **Attachment** | Who can now initiate interactions? | `PreparedConsumer::attach` creates independent local access after full coverage. `Consumer::consume` combines preparation and attachment. Producer exposure also needs behavior and successful route reservations. |
| **Mapping**, **method**, **route** | How will a selected operation execute? | A mapping describes the correspondence. A `ClientMethod` starts work and a `ServerMethod` mounts ingress. A route ties a Form operation to the chosen implementation or target code. An HTTP method is a wire verb, a separate meaning. |
| **Interaction** | What does the application intend to do? | One use of a WoT operation, possibly with a continuing relationship. A subscription can span many exchanges. |
| **Exchange** | Which concrete attempt or transfer is being performed? | Runtime `Exchange` keeps the selected path, original access and call options. The provisioned `Exchange` trait denotes borrowed in-progress work. Neither implies one network packet. |
| **Execution admission** | May this step proceed now? | Recheck local authority and deployment policy for the actual peer and purpose. A valid TD, prepared route or earlier grant cannot answer this question for a later call. |

### How a binding participates

A **binding** is the software adapter when discussing Rust. An **SDK** is the underlying protocol library. The adapter qualifies protocol terms, representation, authentication and continuation support. It authorizes the actual destination, translates messages and preserves results. The SDK may own connection pooling, packet processing, retransmission, backpressure and reconnection. The Engine relies on conforming adapters. It cannot deduce delivery from an SDK queue or make a protocol reliable by changing Forms.

**Correlation** identifies the earlier work to which a control or reply belongs. The Engine knows that a query relates to an Action. A binding or agreed profile knows how to address *this invocation*. A Consumer method commits to control compatibility during selection. A native continuation can keep its token privately. Cooperating Producer routes use a shared `Resolver` and must recover the original job or interest for the right origin and principal.

In the [private profile example](../architecture/application/jobs.rs), an HTTP response supplies a status URI. An RPC query sends that URI as an operand to its own service. Cancellation targets the status URI itself. Each operation uses its own Form and grant. An arbitrary HTTP Form and RPC Form establish no such relationship. Missing required evidence on the wire is an interaction failure. A mapping with no way to relate them is unsupported. A terminal invocation can finish without a job. The declared controls still need a usable origin.

### Data and security boundaries

- **Representation** includes media type and applicable coding. A **codec** translates between a representation and application data. `Value` supports structured data and owned binary bytes. A bodyless operation or native serializer may need no registered codec. Every accepted mapping still owes all declared response branches. See [Architecture §6.8][archMedia].
- **Structured results** are checked before successful delivery. [TD §8.2][data] constrains outgoing data and URIs and allows extra returned object members and tuple items. The [operation-to-schema table][op-data] is informative. A binding checks its profile envelope, including any status document. The final Action output has its own schema.
- **Streaming** is an open API choice. In the [read sketch](../architecture/host/data.rs), the SDK owns the body, the caller lends a buffer and the adapter checks chunks. Disclosure precedes writes into caller memory. Only verified end-of-stream establishes `Complete`. Bytes seen earlier remain provisional. Truncation, abandonment or an interrupted read cannot certify the payload. A streamed write needing advance validation would require staging, a proven encoder or refusal.
- **Security** separates public requirements, deployment trust, credential custody, protocol authentication and application authorization. TDs exclude secrets. `Security::supports` checks eligibility. `Security::authorize` decides a particular send, handler admission or disclosure. `Grant` contains references for a provider. The binding applies the grant, authenticates peers and respects the actual destination. Business authority remains with the application. See [security schemes][security], [behavior][behave] and [private security data][archPrivate].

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
| **Publication** | Here, offering an occurrence to matching mounted routes. `Receipt` reports each Form's local enqueue result. `Responses` can report multiple replies. Unknown or silent recipients may be impossible to enumerate. Publishing a TD in a directory is a separate concern. |
| **Response** | A recognized reply to a particular operation. `ResponseId` pairs a Form index with a primary or [additional branch][additional]. Interpret it against the original TD. Additional branches can be successful. `Reply` carries the value. Consumer `Response` also distinguishes finished, accepted and subscribed results. |
| **Outcome** | What the caller learned from this attempt. `Outcome<T>` returns a result or `Error` with a cause, dispatch evidence and optional response coordinate. A declared negative reply is still a reply. A query may yield an alternative reply without a status. |
| **Effect** | A change in the Thing or external world. No universal `Effect::Confirmed` survives. `Dispatch` records only whether handoff to the relevant service was excluded, possible or accepted. Acknowledgement, completed Action and physical effect require different evidence. |

A timeout after a write may leave the effect unknown. A recognized response followed by malformed bytes retains its branch. A membership established before disclosure fails still counts as accepted. At ingress, `DispatchError` distinguishes rejection, handler failure, invalid output, withheld disclosure and failed reply delivery. A handler may have moved equipment before it failed. The [gateway](../architecture/application.rs) records the upstream outcome separately, then translates under its own TD. An application decides whether to repeat or compensate. The Engine never treats a missing response as proof that a second attempt is safe.

## Lifetime, authority and occupancy

**Object lifetime** answers who can still use storage. **Execution authority** answers which new steps may be accepted. **Resource occupancy** answers what is still held, by whom. A revoked receiver can still own a queue. A dropped control can leave a remote Action running. A single connection can support many active targets.

| Term | Promise and limit in this proposal |
| --- | --- |
| **Activation** | Open local admission once. During exposure the Engine checks behavior and stages all mounts before activation. Failure drops provisional mounts. No distributed transaction is implied. |
| **Revocation** | `ConsumedThing::revoke` or a retained weak `Revoker` closes one attachment to new admissions. The final successful authority check after policy evaluation accepts that local step. Work already accepted can be submitted later. Pending waits need not wake immediately. Disclosure has its own check. |
| **Withdrawal** | `ExposedThing::withdraw` or its destructor revokes access and releases its own mounts. An old ingress, job key or reply path cannot be redirected to a replacement. Application job retention and directory updates have separate owners. |
| **Cancellation** | Cancelling a Rust future stops polling it. Requesting Action cancellation is a new authorized interaction. Its response may acknowledge only the request. |
| **Detachment** | Release one receiver's interest. Dropping a subscription delegates local release to the binding. A shared broker filter can remain live for others. |
| **Termination** | `stop(&mut self, …)` requests the declared operation. Invalid input preserves the receiver. Inspect `termination()` after failure or interruption. `Receiving` means still attached, `Detached` means local release only, `Pending` means cleanup is outstanding, `Confirmed` needs physical evidence and `Uncertain` means the binding cannot establish the result. A retained receiver may support resuming or retrying. No automatic replay. |
| **Draining** | An application sequence, such as ceasing new requests, stopping desired subscriptions and waiting for owned tasks. The Engine has no universal work counter or public `drain`. Issue desired controls before revoking authority. |
| **Shutdown** | `Servient::shutdown` closes deployment admission and awaits explicitly supervised services. Interrupted or failed joins remain observable on the owner. Success says nothing about external SDKs, retained handles, application tasks or remote operations. |
| **Cleanup** | Release what the owner acquired. A binding owns native cleanup and pending teardown. Optional managed startup records the current service before awaiting it. Failure requests reverse closure and awaits joins. After interruption the caller can await `Startup::rollback`. |
| **Drop** | Rust's synchronous destruction hook cannot await confirmation. Dropping a `ConsumedThing` releases its methods. Independent invocations, subscriptions and replies keep their original access. The last strong owner releases local target state. Dropping a Servient signals closure without observing joins. |

For the [MQTT example](../architecture/bindings/mqtt.rs), two receivers can share one filter. The first leaves locally. Only the final departure might send an unsubscribe. Losing the acknowledgement can leave the last receiver uncertain. The binding owns the token and must keep progress observable across interrupted waits. Local abandonment remains possible even when authorization for a new protocol operation has been revoked.

## Deployment language and provisioning

These are engineering choices unless attributed to WoT. Select them independently of the WoT role.

| Term | Recommended use |
| --- | --- |
| **Engine** | The Rust library providing description semantics, role preparation, operation selection, interaction identity and outcomes. It owns the storage it creates and the supervision it explicitly accepts. |
| **Deployment** | One configured combination of application, libraries, policies, execution and resources. Internal `Deployment` holds only shared security policy and closure state. |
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
| Store and select | Shared definitions, candidate vectors and active method maps. Select at attachment or exposure. | The target translator prepares schema checks and security slots and lowers the protocol mapping into its own `Code`. Select before emitting the image. |
| Execute | Trait objects and asynchronous calls into usable SDKs | [`Image`](../architecture/provisioned.rs) borrows the complete declarations and selected `Route<C>` slice. Each route couples a declaration to binding instructions. A concrete client or server checks actual support and dispatches directly. |
| Progress and storage | Application runtime and SDK. Continuing handles own their state. | Board loop, RTOS task or executor. Work can borrow buffers and peer state. Producer slots bound the actual stored handlers and reply paths. |

The [application tool](../architecture/application.rs) hands the image to a board-specific emitter. It must preserve both slices and their referenced data together. [Firmware](../architecture/firmware.rs) may borrow generated constants or provisioned storage. Coverage checks catch missing routes relative to those declarations. Trust in the projection itself belongs at provisioning. There is no assumed interchange format or universal instruction set.

A fixed board can use `no_std` without allocation. An RTOS target with `alloc` can own tables or replace images between uses. A runtime-configurable device can obtain a freshly translated image without parsing TDs locally. A general-purpose OS can also use fixed tables. Shared code covers operation relationships, Form coverage, delivery matching and outcome vocabulary. Scheduling, dispatch, storage and the lifetime of work can differ. A borrowed interaction ends within its supporting storage's lifetime. An independently retained interaction needs an owner that lasts long enough.

**Still open.** The public streaming surface, limits on ambiguous route selection, details of profile interoperability and storage for particular boards need evidence from real integrations. The names here identify responsibilities without settling those API choices.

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
