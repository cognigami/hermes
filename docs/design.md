# Hermes — first-release design

Architecture and behavioral contracts for implementation. This document specifies intended behavior, not implemented capabilities. Delivery sequence and temporary progress belong in the [implementation plan](implementation-plan.md); coordination rules belong in [COORDINATION.md](COORDINATION.md). Historical investigations and design provenance belong in [discovery](distributed-execution-discovery.md), not this contract.

Implementation, deployment and application execution follow the operator's actual release. This document alone does not authorize remote access, data movement, cloud submissions or Perry job control.

## 1. Design in one paragraph

Build a Go controller, Go worker agent and Go CLI. One controller owns a local transactional metadata database and immutable artifact directory. Independently supervised agents own application processes and persist issued work/results locally. Agents pull bounded assignments, run an application-owned executable, publish results per application-defined unit, and reconnect without restarting computation when the controller disappears. Scheduling uses compact metadata, not input payloads. A finite agent runs the same assignment/result contracts without live controller connectivity. The controller schedules Kaggle alongside LAN resources through a platform adapter that stages, submits, tracks and collects finite notebook sessions. Explicit export/import remains available for manual exchange and recovery, not as the normal Kaggle operating path. Start with one controller host, connected LAN agents and managed finite Kaggle execution—not a broker, general cloud management platform or shared numerical runtime.

## 2. Scope, guarantees and limits

### Required invariants

1. A unit's scientific/business meaning and immutable inputs do not change when its package, host, resource profile or attempt changes.
2. An accepted unit has one canonical acceptance record referring to durable result bytes and a successful application-validation decision. Process exit or file receipt is insufficient.
3. No normal reassignment while a previous owner might still start or execute the unit. Disconnection, timeout and a stale heartbeat do not establish quiescence.
4. Worker computation does not depend on a controller process, interactive CLI or chat agent remaining alive. Work continues only within the finite assignment already issued.
5. Drain prevents future starts at an acknowledged boundary. Completion additionally requires process quiescence and an explicit result/remainder inventory.
6. Status, scheduling and recovery use verified identities and indexed records. They do not deserialize, hash or revalidate all accepted payloads.
7. Operational failures remain operational failures; Hermes never infers a scientific negative from missing work, memory exhaustion or a deadline.

### First-release boundary

- One native macOS coordinator host, with no Linux VM/container requirement. Supervise/restart its process automatically. Durable state survives controller process failure; issued remote work continues through coordinator outages, but new scheduling waits while its host is unavailable. Host/disk disaster recovery is manual, not automatic failover.
- Agents are trusted executors, not a sandbox for hostile applications. Workloads have no non-idempotent external side effects in the supported execution contract.
- Atomic units and domain validators are application-defined. No arbitrary optimizer checkpoint/resume or mutation of an executing unit's resource profile.
- Native macOS LAN agents and managed finite Kaggle CPU sessions. Schedule, stage, submit, track and collect Kaggle work within approved capacity/budgets; manual file exchange is a fallback, not the normal operating path. Connected agents and finite sessions share work/result semantics, not live connectivity.
- Windows/WSL and GPU execution are outside the first release. Windows build/service examples describe a future contract, not a current deliverable. Declare supported OS/process-control/resource capabilities from exercised behavior, not compilation alone.
- No active-active controller, distributed database, automatic controller-host failover, work stealing, autoscaling or optimization-based placement.

## 3. Components and ownership

```text
application producer / operator
              | CLI or versioned metadata API
              v
 controller (one authority) ---- local SQLite metadata
       |       |                 immutable artifact directory
       |       +---- bounded application validator processes
       |
       +---- authenticated agent pull / reports / artifact transfer
                     |
              independent Go agent
              durable local assignment/result spool
                     |
              application executable (any language)

 controller -- Kaggle adapter: stage/submit/track --> finite Go agent
 controller <-- collect result inventory + blobs -- Kaggle adapter
 controller <---- explicit export/import ----> manual finite exchange
```

**Controller:** run/work catalogue, dependency readiness, unit ownership, scheduling, resource reservations, policy revisions, raw publication, validation queue, canonical acceptance and operator control.

**Agent:** durable assignment receipt, local admission, application process tree, unit-start gating, artifact staging, local result publication, finite deadlines, drain and reporting. Use one agent per host, with a host-local exclusive service lock, so aggregate admission and device ownership have one authority. A controller service manager must not own worker process trees. Agents run under their own service lifetime.

**Application:** immutable unit definitions, compatible runtime artifacts, preparation/reuse within a package, calculation, domain result schema and validator. An application supplies fixed execution graphs and deterministic continuation logic for authorized later phases. Continuation runs unattended through the chosen orchestration mechanism, not a live Pi/LLM or manual forwarding step. Hermes does not import Perry modules, reconstruct research state or choose scientific branches.

**CLI:** a replaceable API client for submit, status, policy, drain, reconciliation and batch exchange. Exiting the CLI has no execution effect.

### Unified job observability

The controller's ordinary protected log is the common observation stream for Hermes operational
messages and customer-job progress. Customers write human-readable diagnostics/progress to stderr
and flush promptly; no new customer logging API or progress schema is required. Hermes relays
application text, not synthesized SDK lifecycle events: a quiet healthy application remains quiet.
Application stdout remains exclusively the existing stdin/stdout protocol. Logs do not replace
SQLite/status APIs as execution or acceptance authority, and text saying a job succeeded never
establishes acceptance,
quiescence, cancellation or reusable capacity.

Connected agents relay bounded stderr batches asynchronously over authenticated transport. The
controller binds each batch to the certificate's worker and original assignment/session, derives
run/package attribution from its own metadata, and JSON-quotes customer text into its normal log.
Late exact-bound batches remain admissible after final reporting. Receipt acknowledges observation,
not a durable database mutation, fsync, request replay guarantee or scientific result. A finite
agent instead emits attributed stderr batches to its inherited stderr; in a managed notebook these
become provider logs, not controller-received observations until retrieval succeeds. Existing
pinned agent binaries do not gain this behavior merely by updating the controller.

Automatic Kaggle observation uses frozen configured transports, durably verified exact notebook
versions and existing joined transfer admission. It starts immediately and repeats after each pass
with a default one-hour interval (`--kaggle-log-interval`, zero disables). It runs independently of
managed execution/collection; sequential observations each retain the existing 60-second network
cutoff. The cadence is not a promise of receipt every hour. Current owners and a bounded tail of
64 most recently sealed closed owners are considered; one successful bounded closed observation
is enough to stop polling that owner. Execution-terminal owners still collecting/unresolved remain
observable. Hint-only/pre-submit owners never authorize a log request. Logging never stages input,
pins source, advances an owner, imports results or changes execution rights.

This is best-effort observability, not a lossless logging subsystem. Bounded nonblocking agent
buffers discard excess/unavailable output with explicit gap counts. No log delivery failure may
fail an application or block unit execution. Provider snapshots are byte/time/entry bounded;
unchanged-prefix suppression uses bounded in-memory metadata, with explicit replay/reset/limit
markers. Restart/cache eviction may replay output; provider truncation, long outages, or more than
64 closed owners between observations can leave gaps. No archival backfill or durable log cursor
is promised. Controller receipt/deployment-log retention, not an additional Hermes log store, owns
retained observations. Operators read that ordinary log through existing service/file tools;
Hermes exposes no retained-log read API. On-demand `managed-logs` is a fresh upstream observation,
not history retrieval, and is not needed for automatic collection. See the
[operator logging guide](operations.md#logs-and-progress) for emission, activation and upgrade steps.
Ordinary OS log-sink writes are not a hard wall-clock filesystem/device containment guarantee.
Both native and provider customer output can contain secrets: protect the combined log and do not
treat raw text as safe transport diagnostics. Retrieval failures expose
static reasons/numeric statuses, never credential-bearing provider error bodies or URLs.

## 4. Durable storage and authority

### Controller storage

Use SQLite on a supported local filesystem for small records and transactions; store large artifacts in a sibling immutable directory. Do not place the database on a network share. Select and document the Go driver and supported SQLite build when implementing controller storage.

- Acquire an OS-held exclusive controller lock for the state root before opening service authority. Hold it for the process lifetime. A second controller fails closed. All metadata writers, including CLI operations, go through that authority.
- Use durable transactions, foreign keys and unique constraints; acknowledge metadata only after commit. Database and artifact durability settings must be tested against the declared process-crash boundary.
- Normal controller metadata uses one pooled connection. Its file URI normalizes the root to an absolute path and escapes filename characters; spaces, `#`, `%`, `+` and Unicode remain literal filename content. This is **not blanket migration qualification for legacy raw-filename roots containing `?`**: the older DSN could truncate there and select a different database. No automatic legacy discovery or migration is provided; activation must retain the exact original database identity. The supported SQLite DSN initializes **every physical connection**, including replacements, with WAL, synchronous FULL, foreign keys ON and the existing 5000ms busy timeout before pool exposure. Startup checks all four values. Stopped-root and read-only interfaces retain their separate settings. The pinned driver's physical open/PRAGMA initialization uses its own non-cancellable context and can outlast a caller's deadline; neither that work nor driver/fsync completion is a hard latency guarantee.
- Artifact publication streams into a private temporary file **within the artifact filesystem**, verifies declared length/digest, syncs bytes, and publishes atomically without replacing existing immutable content. Sync directory metadata before acknowledging durable publication where required by the platform.
- Commit metadata references only after referenced blobs are durably published. A crash may leave an unreferenced blob, never an acknowledged reference to incomplete bytes. Garbage collection is deferred; retain artifacts in the first release. Incomplete ingress scratch
  is not a published artifact: an exclusive store owner may remove its reserved temporary files
  after establishing the previous publisher process is gone, before new publishers start. This does
  not establish application/validator child quiescence or authorize reassignment.
- Controller transfer admission waits for its connection under original caller cancellation, then owns its short local metadata transaction on the existing controller lifetime/WG. Caller cancellation cannot auto-rollback an already entered admission; authority Close still cancels/joins it. Original IO/release contexts remain cancellation-bound, and a canceled admitted request releases its temporary hold without starting provider IO or reading publication bytes. No SQL error classification, external rights or budgets are relaxed.
- Acceptance is one transaction inserting the unique `(run_id, unit_id)` record and advancing dependency/readiness metadata. Persist validator identity and its decision. Do not rerun validation after acceptance during ordinary recovery.

The state root is the authoritative failure domain. If it is lost, Hermes does not claim that a worker spool reconstructs the entire controller. Manual restore/move must first establish the old controller cannot act and reconcile agents; restoring an old database snapshot while workers run is not a supported automatic recovery path. Backup/restore procedures are a separate prerequisite for a deployment promising machine-loss recovery.

### Agent storage

An agent persists a stable worker ID, assignment/session identities, control revisions, started units and per-unit result manifests. Worker identity is provisioned locally, not freshly minted on every reconnect. An assignment's execution-session identity survives an agent-process restart; it is not the identity of the current agent process. A restarted authenticated agent reports retained assignment IDs, start records and results for reconciliation with controller state before new execution. Restart does not itself authorize replay of previously started work. Result blobs remain in its spool until controller raw-publication acknowledgment, not merely network-send completion. Retain unacknowledged bytes across agent restart if the disk survives. Persisted execution journals
must carry explicit non-null lifecycle facts; absent/null start, quiescence, uncertainty or final-ack
fields are incomplete evidence, not a default “never started.” Local inspection/recovery must reject
ambiguous mixed legacy/active layouts and unindexed execution metadata rather than letting one known
receipt conceal another unknown execution. Historical terminal payloads need not be scanned.

Disk-full or publication failure stops new unit starts and reports an operational error. Do not compute indefinitely without a result-retention path. Worker-local persistence survives process loss, not machine/disk loss. Controller-acknowledged raw results survive worker loss; acceptance may still be pending.

A host-local retained-byte/verified-cache index is resource bookkeeping, not another controller
acceptance catalogue or scheduler. It cannot grant execution rights. Files still on disk remain
charged after raw acknowledgment and archival; only explicit deletion under retention policy could
refund their bytes. Stable archive keys must not conceal simultaneous duplicate physical files.
Verified-cache status requires successful durable publication plus its durable index commit, not
mere path visibility. Ordinary accounting/status reads metadata rather than historical payload bytes.

## 5. Data contracts

Version metadata envelopes (`schema_version: 1`); encode control messages as bounded JSON. Reject unknown incompatible versions. JSON contains references and bounded manifests, never embedded large input/output payloads. Transport schemas should follow these contracts rather than inventing another domain model.

| Record | Essential fields / meaning |
|---|---|
| Run | `run_id` identifying a fixed scheduler submission, immutable graph reference, application logical-workflow reference, application contract/validator revision, execution state, current policy revision |
| Artifact | SHA256 digest, byte length, declared media/schema type; locations and access permissions are separate mutable metadata |
| Unit | application `unit_id`, immutable spec digest, input artifact references, operation/runtime compatibility, dependency IDs, required capabilities |
| Package | immutable ordered unit references plus reusable preparation references; a scheduling envelope, not an acceptance unit |
| Policy revision | eligibility, permitted profiles, concurrency/aggregate budgets, retry limits and operating windows; immutable revision once issued |
| Assignment | unique `assignment_id`, target worker/session or finite bundle ID, unit IDs, package reference, selected runtime/profile, policy revision, deadlines |
| Platform session | durable local session ID, member assignment IDs, submission intent/state, exact external reference/version, capacity reservation, original deadlines and collection state; one platform owner for all members |
| Host inventory / agent registration | target OS/architecture and execution environment, agent build/version, observed platform capabilities/resources and separately approved admission limits; see section 14 |
| Candidate result | `unit_id`, assignment/attempt identity, immutable result manifest and blob references, application outcome tag |
| Validation | candidate digest, validator contract/runtime revision, operational state and explicit application verdict |
| Acceptance | unique run/unit key, canonical candidate digest and validation reference |
| Control | target, monotonically increasing revision, action, deadline and persisted acknowledgment |

The application chooses stable unit IDs; Hermes binds each to an immutable spec digest on registration. Re-registering an identical unit is idempotent; the same ID with different meaning is an error. Unit specs reference previously published input digests instead of embedding bytes in an identity computation. Runtime compatibility and validation meaning are pinned by the application contract; resource profiles are not calculation identities. If changing numerical settings changes meaning, the application must issue a different unit/spec.

SHA256 verifies artifact bytes at ingress/staging boundaries. A published immutable artifact's digest is then ordinary metadata. Local verified-cache entries may be reused while their storage remains protected against mutation. Corruption recovery or explicit integrity audits can reverify bytes; routine status/lookup cannot.

## 6. Work and attempt state

Do not use one overloaded status to describe computation, delivery and acceptance.

- **Unit:** `blocked → ready → owned`; candidate delivery/validation may follow; `accepted` is terminal for ordinary execution. Unsuccessful attempts can return an unaccepted unit to `ready` only after ownership and publication reconciliation.
- **Assignment execution:** `issued → acknowledged → running → quiescent`, or `uncertain` when ownership cannot be established. `issued` already reserves its units, even if the response was lost.
- **Delivery:** local-spooled, transfer-pending, controller-published, or delivery-failed. Quiescent execution may still have pending delivery.
- **Candidate:** published, validation-pending, validating, valid, or rejected. Acceptance is recorded separately; differing outputs are a reported conflict, not a validation-blocking state. A validator crash is not a domain rejection.

Use relational constraints to enforce unique assignment/unit ownership bindings and one acceptance per unit. Multiple unresolved owners require the explicitly qualified, fully accounted demand-recovery path below. Readiness is an indexed/materialized metadata property updated on registration and acceptance, not discovered by rereading every historical result.

A valid application outcome may be “no solution” if its validator accepts that conclusion. It still counts as a completed unit; required scientific/numerical unavailability states are preserved too. Within a fixed graph, readiness follows declared accepted prerequisites, not process exit; a reported difference between candidates does not block an accepted prerequisite. Outcome-dependent selection of later work belongs to the application's continuation logic, not an implicit Hermes branch interpreter.

### Fixed graphs and unattended continuation

First release uses fixed scheduler submissions: assemble and seal the units, packages and dependencies before issuance; do not append new units to an executing graph. An application may submit a subsequent fixed graph based on earlier accepted results and a validated decision/freeze artifact. The logical assay/workflow identity can span several scheduler submissions. Refer to original acceptance records/artifacts and preserve calculation identities rather than recomputing or counting earlier work again. When all required decisions are canonical acceptances, submitting a new graph of new units does not require old execution to be quiescent; its unresolved owners and resource reservations remain honest. Terminal-driven continuation without accepted outputs requires explicit typed application/operational facts, not an empty ready queue, missing payload or parsed diagnostic reason.

Routine authorized continuation must run automatically without a live Pi/LLM, manual intermediate forwarding, review timer or approval state. The application deterministically evaluates accepted outputs and explicit terminal/availability states, then submits the next graph or records its prescribed stop. Use the chosen orchestrator and existing durable settings/results plus idempotent submission requests; do not build a second scheduler or autonomous research planner. Persist the intended successor and its request ID so recovery reconciles an already-created submission rather than creating a duplicate. Respect workflow-level explicit stop/resume and any actual cumulative budget across all submissions; automatic restart does not authorize a stopped workflow to continue.

The application owns stage/data-access/freeze rules, numerical refinement and phase continuation. Preserve cumulative elapsed/progress history across submissions. An external human review is not a programmed stop: impose a whole-workflow deadline only when actually configured. Finite assignment/session/orphan bounds still apply. A numerical kernel or bounded probe is not a complete application continuation interface.

#### Bounded accepted references and application-state carry

A workflow may opt into reference/carry continuation by registering one already-published
`application_state` artifact. It is application-owned catalogue metadata, not mutable
settings or a Hermes scientific verdict. Legacy workflows retain their designated accepted
decision plus immutable settings interface. Reference-mode registration and successors may
omit the decision-unit/path pair; when supplied, the pair retains its ordinary exact accepted
decision semantics. A metadata-only packing stage needs no fabricated scientific decision.

After **every unit in the current sealed stage has a canonical acceptance**, Hermes produces
one bounded reference-manifest artifact from current accepted candidate/definition/catalog
metadata. It contains workflow/stage/run identity and each original accepted candidate,
candidate digest and pinned validator. Only the outer entries are sorted by unit ID;
identity-bearing candidate fields and file-array order remain unchanged. All declared files
and exact artifact references remain present. A legitimately unavailable application result
counts only when its normal pinned validator accepted it; missing bytes, operational failure
or rejection cannot be inferred into an unavailable row. This acceptance barrier does not
require remote execution to be quiescent and never clears its outstanding accounting.

The adapter receives the reference manifest, one current application-state catalogue,
immutable settings and any explicitly designated accepted decision. Only those named bytes
are staged. Reference/catalogue metadata each fit the existing metadata cap and current
adapter approval; the complete manifest is bounded by encoded bytes, not only row count.
Oversize fails visibly: never truncate, silently select files or recursively fetch referenced
payloads. The application bounds its producer stages and explicitly lists every scientific
payload/chunk needed by a successor in ordinary `Unit.Inputs`/package preparation.

Each reference-mode successor explicitly chooses its application-state reference: retain
the exact incoming artifact or select an exact file from this stage's canonical accepted
candidates. Arbitrary published artifacts, adapter-created metadata and unaccepted candidates
cannot establish a new accepted state. The choice and successor definition commit together
in the existing workflow intent. Next-stage creation uses that committed choice in the
existing idempotent submit/stage transaction; restart never reconstructs it from process
memory or rescans earlier scientific payloads.

An adapter may also return exact small metadata bytes for explicitly referenced successor
inputs. Their artifact size/digest must match; the **whole** output, including base64 expansion,
graph and state, shares the existing adapter metadata limit (at most 1 MiB). These bytes are
not accepted scientific results or a way to replace catalogue state. Hermes first commits
the exact output in the existing intent, then publishes its frozen bytes through ordinary
verified, admitted artifact ingress outside SQL, and only then seals the successor. A crash
or capacity wait reuses the committed bytes/request and does not rerun the adapter or create
a different successor. No separate publication queue, catalogue authority or orchestrator is
introduced. Publication and successor creation are intentionally separate durable steps,
not a claim of one atomic filesystem/SQL transaction.

## 7. Connected protocol and scheduling

Use versioned HTTPS requests, agent-initiated long polling and bounded uploads/downloads. No message broker or worker-to-worker transport is required. Use provisioned mutual TLS identities for controller/agents and authenticated operator access. Credentials restrict worker identities and permitted artifact/run access; they do not make arbitrary submitted code safe. Bind controller identity/address through deployment configuration.

### Assignment exchange

1. Agent reports its session, capabilities, capacity, existing assignments and pending result inventory.
2. Controller transactionally selects ready units, reserves resources and writes an assignment **before** returning it.
3. Agent records a bounded exact receive intent before its first clean journal, then atomically activates the receipt and clears that intent before acknowledging or starting. Recovery may finish only that original no-start transition from the same pending poll/sealed Work; an arbitrary missing or started journal remains uncertain. Duplicate delivery of the same ID returns the existing receipt; it never starts another process.
4. A lost acknowledgment leaves the assignment owned. Reconciliation asks that agent about the same ID; it does not dispatch a substitute.
5. Agent starts a bounded package session and durably records each unit-start grant. It can continue the issued finite package while the controller is unavailable.
6. Results are published per unit; reports are retryable and idempotent. On reconnect, agent sends pending deltas/inventories, not every completed payload.

Reports carry assignment IDs, session IDs and monotonic report/control revisions. Reject mismatched identities and ignore stale revisions. Persist outbound control intent before sending it. The single controller lock prevents concurrent authorities in this deployment; monotonic revisions handle delayed messages, not distributed split-brain. Do not claim a lease or epoch permits safe automatic host failover.

### Simple scheduler

Maintain indexed ready queues and unresolved assignments. Select eligible units in stable ready order, preferring an existing permitted artifact cache only among otherwise eligible choices. Enforce hard data-location/capability restrictions before locality preferences. Application-defined package sizing bounds unit count, runtime envelope and staged bytes; it must not create an unbounded grant of future work.

Resource reservations include preparation, application processes, native children, transfer and validation overhead. Enforce aggregate host budgets as well as per-assignment profiles. GPU placement reserves device IDs and declared VRAM; a GPU label does not turn CPU work into GPU work. Unknown demand requires an explicit conservative/operator-approved profile, not a guessed estimate.
Use explicit execution environments rather than inheriting service credentials. Project the approved
CPU reservation into Go and common numerical-library thread hints (ceil of CPU milli/1000); these
cooperative settings do not establish an OS CPU quota or universal native-thread enforcement.
New resource-policy revisions require a positive validator CPU reservation, and new controller
child admission refuses a retained zero-CPU reservation before creating a claim. Historical
zero-CPU policy/claim metadata and positive exit evidence remain readable; reopening an exact
existing policy does not grant it new child-start authority. Use an ordinary corrected policy
revision rather than rewriting old records. Validators and continuation adapters share this
helper reservation and its existing positive-CPU start check.
Controller-owned validators and continuation adapters also consume approved host resources. A
controller crash or released metadata-root lock does not prove those child processes have exited;
persisted started claims remain reserved/uncertain until observed exit or a qualified terminal boundary
establishes otherwise. Dead controller-local timers are not orphan termination proof. Expose resulting
capacity waits honestly rather than silently starting replacements outside the aggregate budget.
After an actual owned `Wait` supplies process exit state, its metadata write is independent of
caller cancellation and has no helper deadline: ordinary contention on the controller's sole
metadata connection must not discard positive exit evidence. Cancellation still bounds the
invocation's existing wait for the child; its owner can finish persisting a later observed exit.
An actual metadata-write failure or controller loss still preserves uncertainty. This does not
recover evidence already discarded by an older owner, and restart alone cannot clear that claim.
Positive **never-started**, actual failed-`Cmd.Start` and returned-transfer cleanup likewise cannot
expire while waiting for the metadata connection. These paths use the existing joined controller
operation lifetime, independent of caller cancellation, rather than shared one/five-second cleanup
deadlines. Caller cancellation keeps the existing short owned-work join bound; a pending cleanup
remains owned in process until metadata completion or authority shutdown. `Close` cancels and joins
that metadata work before root release, so it does not synchronously wait forever on a connection
held by a canceled caller. Interrupted or genuinely failed metadata writes remain conservatively
charged; a bound expiring is never cleanup proof. Transfer release still requires returned IO and
successful temporary-scratch cleanup; active IO is still joined before authority release. These
paths do not alter post-`Wait` exit evidence, validator/scientific limits, attempts or refunds.

Issued allocation/profile and CPU/RAM approval rights remain unchanged when the host budget is updated. Spool admission checks two coherent bounds: the original issued spool ceiling with its original controller-spool overhead, and the current explicit same-host spool ceiling with the conservative maximum of original/current controller-spool overhead. It never pairs the old spool ceiling with newer controller bytes or takes the maximum of approved ceilings. Retained bytes, every active allocation, per-owner quota, physical total/free space and pending/future-write headroom remain charged. A current lower host-storage ceiling can withhold new storage; a larger host-storage approval does not enlarge an assignment or grant a new attempt. CPU/RAM continue using conservative overhead, original issued approval and actual native capacity.

Known input bytes are admission demand, not free preparation. The controller's metadata-only cold floor includes twice the deduplicated input/preparation artifacts plus known package/unit JSON; a prospective finite member union must fit an already approved profile. This is a lower bound, not an output/application-growth estimate or knowledge of warm host caches. The agent reserves exact missing cache, private-copy and metadata destinations before I/O. One cancellable host cache-acquisition guard prevents concurrent duplicate temporary copies; unverified canonical bytes are hashed only at that explicit acquisition boundary. Native free-space checks include outstanding unmaterialized reservations as well as unused allocation headroom, even when a repeated reservation adds zero logical bytes. Aggregate free-space pressure waits; an original per-assignment allocation shortage produces a no-start resource report/final and an actual sufficient future floor. This is software prewrite accounting, not a hard filesystem quota.

Policy updates affect unassigned work immediately. Already issued assignments retain their policy/profile, including not-yet-started units in that assignment; changing them requires acknowledged drain/handback and reissue. Smaller finite assignments improve policy responsiveness. This explicit boundary avoids mutating a running solver or silently revoking work it may start while disconnected.

New ordinary connected native assignments have **no implicit framework execution expiry**. All-zero controller library clock configuration stays omitted; it does not become synthetic5/6/7-minute defaults, `now+0`, another horizon or a replacement watchdog. The normal controller needs no clock mode or duration flags. An explicitly bounded library caller still supplies a complete positive ordered `Stop <= Terminate < Handoff` triplet; original bounded manifests, digests, grants and request replays retain their exact clocks. Registered native finite exports remain explicitly bounded by their requests, with an explicitly selected library bound acting as its existing cap. Fixed-Kaggle authority remains separate. Resource approval, actual stop/failure and normal operator drain govern clock-omitted connected execution; scientific per-product/primary guards are unchanged.

Structural omission is not permission to start. The existing authenticated reconciliation response attests `native_clock_omission=true` only from the original omitted-clock non-finite assignment and its matching approved native host/worker/session registration. The agent persists the exact original assignment digest, then independently requires its actual registered native admission, original issued budget/profile/allocation, worker/session/runtime/host and spool binding before omitted execution/grants. Missing/false old-controller replies or a stale cache fail closed. Fixed finite/Kaggle receive-crash prefixes cannot borrow this native authority. There is no new endpoint, store, scheduler, policy knob or customer mode flag. A same-root controller/agent upgrade changes only future issuance; old work is not reinterpreted or renewed. See [native operating guidance](operations.md#native-assignment-lifetimes).

Resource-stop recovery is ordinary scheduler behavior, not a per-failure operator decision. After confirming the old execution is quiescent and reconciling retained results, automatically reschedule the unfinished unit among eligible operator-approved placements: a larger allocation with exclusive Hermes computation access on the same worker, or a compatible worker with sufficient available approved memory. Exclusive placement must actually permit a sufficient allocation; removing neighbours while retaining the same inadequate limit is not a remedy. Exclusivity covers Hermes-managed computations, not OS or unrelated application usage. Preserve unit identity and completed results; repeat preparation only as required by the new session/placement. Select a suitable permitted placement with the existing simple eligibility/order/locality rules, not a new optimization engine.

Qualified same-attempt resource-stop evidence retains its explicit retry policy even when that attempt's output failed validation. An ordinary rejected candidate cannot borrow a different attempt's resource cause, with or without a remaining owner. Already admitted competing attempts retain their original execution and validation rights. A positively refunded never-executed reservation does not supersede the last charged attempt's established resource-retry evidence/backoff.

Do not repeat a resource-stop retry under the same inadequate allocation. Retry limits and backoff are recorded metadata; do not loop indefinitely. If no approved placement currently fits, leave that unit waiting for suitable capacity and continue independent eligible work. If its retry budget is exhausted or no approved profile can satisfy it, record a specific unresolved resource failure without pausing unrelated work. Operator action is needed to change approved resource limits or retry policy, not to select each ordinary retry placement.

### Standing ordinary interrupted retry

The optional server-local CPU planning `ordinary_interrupted_retry` approval enables unattended
ordinary retries during **fresh standing fixed-CPU reservation**, not a provider PUT/Start retry
or worker rerun. Absent/disabled configuration preserves the ordinary interruption blocker.
Approval is an owned once-per-instance startup snapshot, outside old request/template digests;
requests/application payloads cannot supply or enlarge it. Scope matches the exact original
failed standing service/configuration digest, optionally exact runs. A separately approved
future target may differ; later failures in that target need their own explicitly covered source
scope, not inherited widening.

Eligibility rechecks in the same reservation transaction: latest non-refunded original charged
member and genuine stored FINAL containing this unit in `Interrupted`; released **all** owners;
no acceptance and no retained candidate of **any** state (including rejected); unchanged original
unit/spec/runtime/validation/placement; and remaining approved allowance. Provider terminal,
quiescence-only reconciliation, stale older failures, absent charge/FINAL or raw reason text is
insufficient. Typed resource-stop, overlap, native/direct finite planning and explicit manual
repair retain their existing separate contracts. Selection never reads scientific payloads.

The scope's positive `max_total_attempts` is an absolute restrictive TOTAL cap, not added retries
or proof of historical binary defaults. It is bounded by current effective allowance and any
known stricter original-base pin plus existing explicit grants. First-ever finite issuance may
record an original base only with no prior member/charge/attempt history; zero after refund is
not first-issuance proof. Legacy missing pins can use an explicitly approved scope/current cap
without inventing history. C never increments extra grants, resets counters or refunds executed
work. For a two-total cap, a charged first attempt leaves at most one further execution attempt.

No eager clear/requeue gap exists: the private decision passes through normal approved profile,
capability, resource/backoff/spool and host admission; only successful atomic reservation clears
the blocker and writes owner/charge/receipt. No-fit leaves it blocked and independent work can
continue. Original FINAL, request/cache replay, source/bundle bytes, clocks, unit/result identity
and accepted/retained results remain unchanged. Restart or later configured approval naturally
re-evaluates original metadata; no ephemeral retry queue or one-shot callback is required.

Optional memory isolation is explicit policy over already approved **exclusive profile IDs**,
not typed per-member OOM, measured demand or a new allocation. Only the safe notebook-level
reported-memory code selects known-memory isolation. Unspecified ERROR, missing/unqualified
classification follows `unknown_classification`: default `hold`, or explicitly conservative
`isolate`; no implicit shared fallback. Known COMPLETE/cancellation follows ordinary placement.
Without memory-isolation configuration the approved ordinary path remains available. B memory
observations grant no retry/escalation authority.

An isolated retry seals one unit in one member of a new notebook without changing the frozen
`workers_per_session` upper bound. Existing immutable requirements and monotone operational
floors still apply. `max_isolated_seals_per_unit` counts committed isolated seals per run/unit,
including later genuine no-start/refusal/pre-submit refunds; it is **not** a global concurrency
limit. The normal shared fixed-CPU held-session ceiling remains global across old/future service
identities and all slot-held phases, including uncertain submissions. No-fit or isolation-cap
exhaustion cannot fall back to shared placement. A destination receipt is atomic with successful
reservation; normal request/owner/charge guarantees provide replay/concurrency idempotency.
Exact refunds/launch-no-start restore the relevant interruption blocker even when policy is now
disabled, so a refund neither re-arms isolation nor leaks permission into ordinary shared work.
Disabling policy prevents future C reservations, not old sealed execution/collection/replay;
compatible receipt/refund-aware code and history must be retained after issuance.

### Public control surface

Expose the same logical operations through CLI and versioned API: publish artifact; submit/seal a fixed run graph with its units and packages; inspect run/unit/assignment; revise policy; drain worker/run; resume run/worker eligibility; export assignment/import results; and explicitly resolve uncertain ownership or a result conflict. Mutating requests carry a client request ID persisted with their outcome, so retrying a lost response cannot create a second export or control action. Requests pin the run and relevant revision; reject stale conflicting changes rather than silently applying them. Agent registration, assignment polling, inventory reporting and artifact transfer are separate worker-authorized operations.

Normal `unit-status`, `unit-repair` and `validation-retry` operations expose bounded scheduling facts and stale-inspection tokens. Idempotent grants add zero or one retry per request without resetting historical counters. Resource/exclusive floors are monotone for future attempts within existing approvals and immutable placement. Accepted/domain-rejected results and retained candidates cannot be cleared into recomputation. Ordinary repair refuses live/uncertain owners; the explicit terminal-finite overlap branch below preserves them rather than clearing them. Validation retry is limited to an exhausted operational failure with positively cleared child/scratch claims; it reuses the original candidate and pinned validator.

A run moves `active → draining → paused` after confirmed handback, or remains `draining` with explicit pending/uncertain reasons. `resume` reopens issuance for eligible unowned work; it does not reverse a drain already issued to an assignment. Surviving assignments keep their recorded controls, and a drained agent becomes eligible again only through a newer acknowledged control revision. `completed` means all required units in the sealed graph are accepted and all issued execution is reconciled/quiescent. Report acceptance-complete separately if handback is still pending; an empty ready queue alone does not establish completion. An application continuation step polls indexed accepted/terminal metadata to submit later graphs automatically; no second notification bus is required. Completion of one scheduler submission is not automatically completion of its application workflow.

## 8. Application executable boundary

A package session is an application process, launched by the agent with an explicit executable/argv, runtime artifact reference, working directory, bounded environment and local manifest path. No shell-string interpolation or infrastructure imports of Python/C++ libraries. The application owns compatible builds for each advertised platform.

Controller startup exposes the existing application runtime, validator and resource-profile IDs
as local operator configuration, with the prior synthetic IDs retained as defaults. Ordered literal
validator arguments allow an existing interpreter plus application validator script without a shell
or per-application infrastructure branch. These flags do not grant request-selected argv, register
new policy/runtime authority or change already issued work.

For reuse without losing unit-boundary control, use a small newline-delimited JSON protocol over stdin/stdout. Stdout is protocol-only; stderr is a separately bounded log stream. Large values go into files, never protocol messages.

- Application emits `ready` after preparation. Preparation itself is cancellable operational work under the assignment budget.
- Agent sends `execute_unit(unit_id)` only after recording the start grant. At most one unit is outstanding per package process; parallelism uses multiple admitted sessions.
- Application must not begin another unit autonomously. It writes result files to its private output area and emits `unit_result(unit_id, manifest_path)` after closing them.
- Agent verifies envelope/declared artifacts and publishes the immutable local result. Application output is not automatically a domain-valid result.
- Agent acknowledges local publication before granting the next unit. On drain it sends `finish`, grants no next unit, collects the remainder and closes the session.
- Unexpected process exit, malformed protocol, undeclared unit or missing bytes is an operational/protocol failure. Preserve already published results. An exit-zero flag cannot invent a missing unit result.

Package preparation can stay resident across units. This small cooperative protocol is chosen over opaque multi-unit processes because resident preparation and independently drainable units must coexist; no in-process plugin system is needed. Applications that do not need reuse can use a trivial one-unit executable adapter. Controller-side validators use the same process-isolation principle, with a smaller input/result verdict interface, pinned runtime, explicit resource/time limits and no execution inside a database transaction.

Application compliance is part of admission: the agent cannot infer safe boundaries inside an arbitrary native optimizer. First release supports side-effect-free calculations; exactly-once external effects are not promised.

## 9. Publication, validation and conflicts

1. Agent locally publishes a complete per-unit manifest and referenced bytes before announcing a candidate.
2. Controller receives missing blobs through bounded transfer handlers; verifies/publishes each once. It durably records the candidate and acknowledges **raw publication**.
3. A bounded validation queue runs the pinned application validator. Controller scheduling/heartbeats never wait synchronously for it. Validators may inspect large results; this is explicitly measured work.
4. The first application-valid candidate to commit acceptance atomically establishes the canonical result and dependency changes. Concurrent successful verdicts cannot overwrite that acceptance. Rejecting a candidate preserves the verdict and bytes; further computation follows the recorded retry policy, not an unconditional recomputation.
5. Agent may discard its transferred copies after raw-publication acknowledgment under retention policy; it need not wait for domain acceptance. It must not delete unpublished results on controller disconnect.

Each normal validator invocation additionally receives trusted original `assignment.json` beside
its staged `unit.json`, outside result payloads. The controller loads the original assignment in
the candidate/definition/claim metadata transaction and verifies assignment/attempt/run/runtime
and matching unit/spec membership. Exact checked assignment bytes consume the same existing child
scratch reservation as candidate/unit metadata. Validator argv and candidate/unit bytes remain
unchanged; old validators may ignore the sibling file. A new validator derives its path from the
parent of `--unit`, verifies identities and uses original assignment context for application-owned
predicates—not result-provided mode fields. Missing/corrupt/mismatched context is an operational
failure, not domain rejection or permission to omit a guard. Application-only legacy fixtures
without this context may retain bounded-only behavior; absence never proves clock omission.

The validator loop checks cancellation before starting a step, then lets each short metadata
step finish without SQL's automatic context rollback. The external application validator still
receives the original cancellable context and runs outside either transaction. Callers cancel
and join the loop before closing controller authority. A completed verdict may be recorded during
shutdown; this does not issue new work or extend any deadline. Database, cleanup and joined
fatal errors remain errors rather than being relabeled as cancellation. Exactly one validation-attempt charge is refunded/requeued only for pure original caller cancellation, positively exited owned children and empty owned scratch after joined cleanup. An internal validator timeout or independent cleanup/SQL failure remains charged. A successful verdict completed during cancellation still follows normal acceptance.

Accept the first candidate that passes application validation and commits acceptance; do not pause acceptance or independent work merely because another candidate differs. Validation must establish suitability for downstream use under the pinned unit/spec, including its exact assigned keys, input/history identities and required numerical checks, not just file/envelope correctness. First-valid acceptance chooses a candidate for the same calculation; it must not become model selection based on which scored output wins a race. Arrival order, retry status and worker identity are not reliability scores; Hermes does not invent one.

Identical candidate redelivery is idempotent. Preserve differing candidates and report `conflict` without requiring operator resolution before progress. Validate candidates independently; a known difference does not prevent a valid candidate from becoming canonical. Never automatically overwrite canonical acceptance or invalidate downstream work because a later candidate differs. An application may supply a pinned equivalence check if useful, but it is not a default gate. Reuse retained candidates before starting another computation. If none passes validation, dependent work remains blocked for lack of a valid result; independent eligible work continues, and missing work follows authorized bounded retry policy.

Late results from a known prior attempt remain candidates for the same immutable unit, not new work. Validate them normally. If they establish acceptance while a retry is live, request that retry's drain/stop, preserve honest accounting until confirmed, and do not claim zero duplicate execution.

### Demand-blocked result recovery

**Implemented and locally synthetic-tested; real-account overlap/cancellation remains unqualified.** Output-access failure is not itself a reason to recompute. Preserve inaccessible A and notify the operator while independent work proceeds. If a currently authorized dependent B is otherwise ready except for A's missing result, and approved spare resources/retry allowance are available, start another attempt D of the same immutable unit/calculation. This is explicitly authorized possible duplicate execution, not proof A stopped, a timeout-based owner retirement or permission to repeat A's uncertain Save. Keep A's original source, membership, execution/resource accounting, bounds, retrieval and late-result path intact. D receives distinct attempt/assignment/session identities and fresh finite rights under existing approval; scientific inputs/settings/initialization do not change.

A separate **explicit operator** terminal-finite overlap approval uses the existing `unit-repair`
operation for one exact missing unit. This is direct current-unit demand for an independently
submitted active, ready, non-drained run; it does not invent a dependent graph or workflow. A
workflow-associated run must still be its active workflow's current stage. The request pins the
original unit/spec, inspection token and complete original assignment/digest set, explicitly
accepts possible duplicate computation and grants **zero** additional attempts/resources. Every
current owner must be an original fixed-Kaggle CPU member with an already-known exact execution,
input and prepared-source binding and no genuine member final. The operator may record this
conditional terminal-only permission while that exact execution is still running; approval is
not a claim that it terminated and can never admit a replacement before already-qualified exact
logical terminal evidence and released execution-slot accounting are persisted. This is limited
to the exact enrolled originals, not a global policy for future owners. An authentic uncertain
inventory or no lifecycle inventory are both permitted; neither becomes quiescence, never-started
proof or a refund. Any candidate (including rejection), canonical acceptance, unready/paused
unit, unknown/nonfinite owner or exhausted original attempt allowance refuses approval.

The separately typed one-shot approval retains the exact original managed owner/bundle/execution/
source bindings, original used/allowed attempts and every old owner/resource charge. The normal
seal transaction rechecks these bindings, the complete current owner set, qualified logical terminal state, current-unit demand,
candidate absence and ordinary resource/capability constraints, then consumes the approval for
one additional assignment and records its demand witness atomically. Original rights/seals remain
immutable; request replay does not issue twice, and a generic SDK no-start refund cannot
re-arm a consumed approval or restore automatic429 fallback. The sole exception is the existing
qualified **clean CPU capacity refusal**: its fenced atomic never-admitted retirement/refund
releases only the exact refused reservation's consumption, preserving the same approval nonce,
original pins and all refused/replacement witness history. This does not authorize another
computation: that provider-qualified reservation never executed. A fresh seal still waits for
the original refusal cooldown and rechecks every ordinary approval/admission condition. Replaying
an old refusal cannot release a newer reservation's consumption. No generic refund/final/expiry
path can perform this re-arm. A progressing replacement does not authorize a third copy. Normal
first-valid acceptance and the existing all-original-notebook-members-accepted logical settlement
below apply. This explicit-risk branch does not broaden the automatic HTTP429 classifier or
its dependent/workflow demand requirements.

Automatic eligibility must use a concrete inaccessible-output observation, not arbitrary LastError text, healthy execution merely taking time, an unknown submission, rejected science or retained candidate awaiting validation. The initial supported qualifier is a correctly bound CPU **collection HTTP429** whose complete error tree has only that clean remote origin after owned I/O closes. HTTP500, timeout, EOF, empty listings, status-read failure or an independent SQL/read/Close/cancellation branch does not grant overlap. This is not a universal unavailable-output classifier. Record scope explicitly: a listing failure covers that original owner, a particular result failure only its unit/assignment; successful unrelated retrieval cannot clear another scope's blocker. B must otherwise be eligible: its remaining missing prerequisite set must consist of inaccessible results or results already covered by an admitted replacement, with all other prerequisites accepted. Healthy unfinished prerequisites delay that demand witness; unrelated healthy work does not. Multiple inaccessible prerequisites may be recovered as resources permit rather than deadlock because each waits for the other to be accepted. A progressing replacement covers its original blocker without spawning another copy or disqualifying recovery of a different missing prerequisite. Eventual membership in a future graph alone is not present demand.

An active registered workflow's exact current-stage acceptance barrier is also present demand even if its successor units have not yet been materialized. Use only the current run's unaccepted ready frontier, including owned units—not downstream units still waiting for prerequisites, historical stages or a guessed adapter result. Remaining frontier units must be inaccessible or already covered by admitted replacements; retained local candidates are validated first. A persisted active current-stage registration authorizes completing that existing stage even if its continuation service is not currently configured; invoking the adapter/advancing the workflow still requires its ordinary current approval. Recheck workflow state/revision/stage/run and the demand witness in the seal transaction. Stopped/completed/noncurrent/drained work is not such demand. No status read, settings/artifact payload read, adapter invocation or new frontier queue creates this authority. Retained candidates go through ordinary validation first. While a replacement D is progressing, continued access failure on A does not spawn another replacement. Every admitted attempt consumes actual retry/resource/capacity allowance; neither A's attempts nor standing seals are refunded merely to fund recovery. Multiple live owners remain visible and fully charged. Resource evidence and legitimate never-started/refusal refunds bind the exact original assignment/unit reservation, never the mutable aggregate attempt count; a late A report cannot change D's identity, owner, charge or blocked reason. Aggregate used attempts govern the existing allowance, not attempt identity. If no approved resources fit, wait and explain the blocker without stopping independent work.

A and D compete only through normal first-valid acceptance. Arrival/raw publication alone never cancels the other attempt. Once a result validates, request cancellation of redundant work; retain its accounting until supported stop/terminal reconciliation. Do not cancel an entire shared assignment/notebook that still contains needed units. Preserve late candidates, conflicts and accepted results. Native cancellation reuses existing authenticated drain/control and joined quiescence/final machinery. The assignment supplying the last canonical member is not exempt when another original member's canonical result came from a different attempt: its remaining duplicate execution is also redundant once all members are accepted. An ordinary all-self winning source is not drained unnecessarily.

A redundant whole CPU notebook may lack a retrievable SDK final even after its result was accepted from another attempt. Only an already qualified exact logical execution terminal plus canonical acceptance of **every original notebook unit** permits the distinct controller closure `provider_logical_terminal_all_accepted`. One fenced atomic transaction records reconciled original-member terminal evidence and releases only those redundant ownership/resources. This is not a worker final, lost-output/NoExec assertion, physical descendant-exit proof, attempt refund or complete collection. `CollectionComplete` remains false when collection was incomplete; `ClosureReason` explains an honestly closed owner. A still-needed member, unknown/unqualified terminal observation or human cancel marker cannot authorize this closure. Known fully redundant unresolved owners may perform exact read-only status recovery; general unresolved work gains no staging/submission rights. If qualified terminal was already persisted, closure is metadata-only before any setup/source/provider I/O.

For a redundant exact Kaggle execution whose supported API cannot cancel without an unavailable internal cancellation-session ID, use the operator-action file with a distinct cancellation action: plain unsigned notebook-page URL, exact execution/version, original owner/bundle/source identity, reason and advisory resolution state. Do not substitute kernel ID/version for session ID, guess identifiers or invent a cancellation endpoint. Automatic cancellation requests are projected to `operator-actions.json` in the controller's protected state root, on that controller's host and account. Reuse the existing bounded private-file/lock/atomic-replace mechanism and the same schema-1 action aggregate as manual download requests; cancellation has a separate kind/identity and omits download-only destination/inventory fields. Do not repair an unsafe existing root or silently use another directory. One joined cadence retries from durable accepted/member/execution and current clean-429 access facts, not a new notification ledger. It also projects inaccessible-output download requests, without waiting for demand or another provider operation: exact unaccepted/unretained missing results use `reason_code=collection_http429` and a validated private `operator-downloads/OWNER_ID` leaf under the controller root. Current fact owners are keyset-paged with bounded metadata; file failure retains the page cursor for retry, and restart reconstructs requests idempotently from the same facts. Needed unresolved executions are not reopened, resubmitted or released to deliver a notice. Manual/automatic download reasons are advisory first-write-wins for the same legacy identity; source/destination bindings remain immutable. A local notification-file failure remains visibly pending and does not roll back accepted science or release resources; database/authority failures remain failures. Notification or an edited human marker does not prove termination or release capacity; ordinary qualified terminal observation/reconciliation remains separate. Automatic recovery therefore does not depend on automated Kaggle cancellation. Identifier discovery/direct cancellation is a separate follow-up, not an account-operation grant.

## 10. Crash, disconnect and reconciliation

| Event | Required behavior |
|---|---|
| Controller exits while unit runs | Agent keeps its process and finite assignment; spools results. Replacement controller takes the same root lock, reads unresolved metadata and reconnects. No worker restart. |
| Assignment reply/ack lost | Resend/query the same assignment ID. Reserved units are not assigned elsewhere. |
| Agent disconnects | Mark contact stale and ownership uncertain; do not equate this with termination. Disconnect alone does not authorize a duplicate. The explicit demand-recovery policy, where eligible, accounts for overlap without fencing or retiring the original. |
| Agent process crashes | Preserve spool. On restart reconcile its local process boundary before new starts. Adopt only where explicitly supported; otherwise stop and verify the owned tree. If quiescence cannot be established, remain uncertain. |
| Worker machine dies | Controller-published bytes remain usable. Lost in-flight work is retried only after machine/attempt termination is established; collect surviving spool first if accessible. |
| Crash after blob publication, before candidate/acceptance transaction | Agent retries idempotently. Unreferenced immutable blobs are harmless. No full output replay. |
| Validator or transfer fails | Keep pending state, retry with bounded backoff where operationally appropriate, and continue other scheduling. Invalid domain verdicts are not transport errors. |
| Database disk full/unavailable | Stop new issuance and acknowledgments; surface a controller failure. Agents retain existing finite work/results. Do not substitute in-memory authority. |

Recovery loads active assignments, unresolved delivery/validation/control records and indexed ready work, not all historical artifact bytes. Agents reconcile exact assignment IDs and manifest digests. Establish compatibility from recorded contracts/manifests once, then reuse compatible completed preparation, fits/checks and product subresults without replaying or revalidating the accepted prefix. Preparation is application-defined reusable work/artifacts, not an infrastructure-owned numerical cache. Accept retained candidates before deciding whether unaccepted units need another computation. Restarting incomplete numerical work preserves the application's prescribed initialization; resource recovery does not authorize changing scientific settings, numerical acceptance or valid unavailability outcomes.

For a connected assignment with a surviving spool, retry requires its durable final inventory and confirmation that the old process tree is quiescent or never started. If termination is established and the spool is confirmed irrecoverably lost, do not wait for an impossible final worker inventory. Reconcile controller-retained candidates first, record missing results as operational data loss, and retry only units without a retained usable result; pending validation is resolved before recomputation. This is not an override of uncertain ownership. “Not found” in a restarted agent journal is insufficient termination proof if its journal was lost. Operator-confirmed machine shutdown can resolve uncertainty. No heartbeat timeout automatically fences a process that cannot hear it. Final-inventory accounting
belongs to its exact assignment and is applied at most once; delayed inventory from an assignment
superseded by terminal/lost-spool resolution must not refund or change a later attempt's accounting
or blocked reason. Late candidate publication/acceptance remains a separate supported path.

A connected **native** owner with a retained spool has a distinct explicit termination-confirmation path; an omitted-clock owner must already carry its exact native attestation. An authorized local operator must first independently establish exact original execution termination or a genuine machine shutdown covering that execution. The agent cannot infer this from its lock, missing PID/process name, elapsed clocks, zero candidates/pending delivery, controller restart or the operator's desire to resume work. The confirmation binds the original worker/session/assignment/digest and raw journal digest, carries a positive assertion, evidence kind and explanation, and is durably retained in that same journal before network effects. It closes the old gate and establishes externally confirmed quiescence without claiming an owned `Wait` observation, renewing a clock, running the old assignment or asserting spool loss.

The same confirmation may optionally bind **one** `closed_manifest_path` relative to the selected original `work/output/` and its `closed_candidate_digest` (canonical `contracts.Candidate` metadata digest, not a raw-file hash). Both fields must be present together or absent together. This recovers only the next already-granted, unrecorded original unit, after independently proven termination and the existing exclusive host lock; it never discovers outputs, grants work or changes the original assignment/attempt/spec. Before blob writes, the agent checks the decoded metadata digest, exact grant prefix, confined non-symlink/unaliased regular paths and declared sizes. It durably consumes the exact selection with the original confirmation, then requires pending-delivery reconciliation and a fresh authenticated current own-host budget before ingesting through ordinary hash/size-checked collection and durable candidate publication. The original candidate/grant prefix is unchanged.

The worker-only read `GET /v1/worker-budget?session=...&assignment=...` derives the worker from mTLS, binds that original assignment/session and a persisted native registration, and requires its nonterminal, non-finite original allocation reservation with matching host/worker/vector/flags. It returns the existing `HostBudget` projection from current policy in a caller-context read-only transaction. There is no caller-selected host/revision, registration, poll, allocation admission or metadata mutation. Recovery verifies the same original host/worker and a non-regressed policy revision. Storage-only prewrite accounting checks all indexed active/closed/other-retained bytes, original allocations and per-owner quota, coherent original/current spool ceilings, actual total/free disk, pending writes and future allocation headroom. It does not readmit CPU/tree-memory execution or acquire a larger allocation. A lower current storage ceiling can block salvage; no offline storage exception is inferred.

An interrupted selected salvage must finish under the same confirmation before **any** ordinary assignment path can send FINAL/archive. A matching already-durable selected candidate resumes delivery without opening source files again; an incomplete selection re-fetches current approval and rechecks bytes before completion. Changed proof/path/digest, missing authority, failed quota or unavailable bytes remain closed and retain the original spool. An acknowledged archive replays without network or source ingestion. Legacy confirmations without the optional pair retain their existing delivery-only behavior.

The optional exact-bound confirmation on ordinary reconciliation permits that original native owner's sticky uncertainty to advance to `quiescent_pending_delivery`; proofless reports retain their existing fail-closed behavior. Prior confirmation is immutable; original grant/candidate progress and barriers cannot regress, and finite/exported executions cannot use this path. Omitted connected-native recovery requires the already attested original digest as well as the controller's native-membership fence. Confirmation alone releases no ownership or reservation and creates no terminal/loss evidence. The agent then reuses ordinary retained candidate delivery, independent validation, FINAL partition/ACK and whole-journal archive. Only the normal never-started reservations refund; started execution stays charged. All original manifests, candidate/ACK/grant prefixes, accepted results and work bytes remain preserved. Exact request replay resumes delivery/ACK/archive even after the raw journal changes; a conflicting request cannot replace consumed proof. No runtime, poll, registration, resource admission or resume is performed by this recovery command.

Recovery is per original owner. Inspection enumerates all bounded indexed owners, rather than stopping at the first uncertain journal; an unknown sibling still prevents normal host admission. The command requires the original existing locked host, supported initialized spool index and validated metadata, not a new root/session or deleted journal. It opens the existing immutable store without initialization or abandoned-ingress cleanup and opens payloads only through ordinary selected-owner candidate delivery or the explicitly selected closed-result ingestion above. Operators needing this new confirmation deploy compatible controller and agent commands; older proofless native/finite producers remain wire-compatible. See [retained-spool termination recovery](operations.md#retained-spool-native-termination-recovery) for records and ordering. If positive termination evidence is unavailable, a real intervention may be necessary; the interface is not a substitute for that evidence.

An ordinary assignment failure is isolated only after positive joined child exit/quiescence, reconciliation and resource reporting, all pending result delivery, controller FINAL acknowledgment and durable local `FinalSent`. A failed application/protocol/deadline path can then retire that assignment without canceling healthy siblings. This includes a nonzero application exit or the original assignment deadline after `finished`; the message alone is not successful exit or quiescence evidence. Original caller cancellation remains host-level, not assignment-local. Missing final acknowledgment, ownership/storage/enforcement/control failures or any independent cleanup cause remain host-fatal. A matching SIGKILL wait result is expected only for an exact typed infrastructure resource-stop primary after successful owned cleanup delivery and positive observed SIGKILL exit; another primary, signal failure or independent cleanup cause stays fatal. SIGKILL alone is never OOM evidence. Response-body Close provenance is retained through shared retry; later remote success cannot erase a cleanup failure. A definitive prelaunch input refusal emits an honest never-started launch-failure final; supported immutable reads alone may retry within the original bounds.

## 11. Drain, deadlines and interruption

Shutdown cancels and joins owned work before closing the host ledger and root lock. Errors from
late owned completions, control/delivery loops and handle closure remain structured causes beside
any primary error. Only an error tree whose every leaf is `context.Canceled` is ordinary explicit
cancellation; a matching cancellation branch cannot hide an independent failure. This changes
neither quiescence evidence nor retry/resource authority.

Controller continuation metadata follows the same short-step rule as validation: a step already
entered may finish its atomic record, while application copying/execution remains cancellable.
Check the original context before each new reservation or successor step. A completed adapter
intent retained during shutdown is reused on a later live continuation without rerunning the
adapter; cancellation does not authorize a fresh logical step or extend issued deadlines.

Explicitly bounded connected native work, registered-host finite exports and all legacy bounded
fixed-Kaggle assignments carry `stop_new_units_at`, `terminate_at` and `handoff_deadline`, ordered as
`stop_new_units_at ≤ terminate_at < handoff_deadline`. These are original execution/delivery bounds,
not a guarantee that a remote collector will be available. Agents enforce their original elapsed
and wall-clock checks conservatively; a restart never renews them. Every bounded unit-start grant
checks the persisted control revision and stop cutoff, including while disconnected.

### Qualified fixed-Kaggle execution clock omission

A newly approved fixed-Kaggle finite batch may instead omit **all three execution clock keys**.
Its new profile approval must omit `max_session_seconds`; a standing approval must omit all three
relative execution clocks. A plan/member/profile combination must be uniformly bounded or uniformly
omitted. Partial triplets, explicit null/zero/exact zero timestamps and mixed forms are invalid,
including direct JSON decoding and locally constructed records. All legacy nonzero JSON ordering,
canonical digests, source pins, request replay and timer semantics remain unchanged. This is a new
formerly invalid shape under the existing version, not permission to reinterpret old issued work.

Omission is authorized only by the original sealed `kaggle_cpu` bundle/profile, exact independent
local runtime/profile approval and persisted fixed-session owner/bundle/profile/journal bindings.
Structural `Assignment.Validate` acceptance alone grants nothing. Connected native work requires its
separate original native attestation and registered admission; it cannot accept a fixed-Kaggle/finite
prefix merely because that prefix has `Finite=nil`. The SDK rechecks the appropriate original
native or fixed finite context at actual execution/grant. The application manifest stays
`{schema_version,assignment,units}` with absent keys, not a new flag or synthetic disabling value.

For that qualified form there is no framework execution, input-fetch, start-grant, supervisor or
handoff expiry, nor a seal-relative/launch-relative replacement clock or inactivity watchdog.
`issued_at` remains issuance identity, not a new zero-duration horizon. SaveKernel omits its optional
`sessionTimeoutSeconds`. Explicit caller cancellation, resource/storage failure, owned process
signals/Wait and uncertainty rules still apply. A missing handoff is never passed as a year-1
observation deadline: natural completion/cleanup uses the caller lifetime without fabricated exit
proof. Explicit bounded native/legacy enforcement, independent bounded network/metadata operations
and the validator's five-second limit remain unchanged.

Omission means finish the sealed work subject to actual stop/failure and the external platform,
not unlimited entitlement or guaranteed output flushing. Platform termination may lose an atomic
unit without a final inventory; no checkpoint/resume or safe automatic replacement is inferred.
Unknown upload/create/submit effects stay unknown and charged. With no original start cutoff there
is no timed pre-submit-expiry retirement/refund. `dispatch_until`, when supplied, controls only new
standing seals, not execution of old members. Existing ownership/attempt/result policies still
apply. Application-owned budgets/guards must adapt explicitly to absent framework clocks without
changing their scientific rules; this contract alone does not qualify a customer runtime.

**Worker drain:** controller persists a control revision and stops issuing assignments to that worker. Agent serializes drain with its local start-grant gate, persists the revision and acknowledges the last granted unit. Any unit granted before this acknowledgment may finish. The request timestamp alone is not a barrier. A run drain first persists a run-level issuance barrier, then applies the same operation to every issued assignment, including acknowledged-but-not-started work.

After drain acknowledgment, no new unit grants occur. The agent begins cooperative interruption early enough to fit its configured shutdown grace before `terminate_at` (or an earlier operator drain deadline), then forces termination of the entire owned process tree at that cutoff. A deadline too near for the grace shortens it; it does not move the cutoff. Retain results published before termination; incomplete files are not results. Deadlines include preparation and collection, not only solver time. Record execution quiescence separately from successful handoff.

For the qualified owned-leaf agent path, execution finalization retains its single `Cmd.Wait`
after successful enforced stop until the earlier of an issued assignment `handoff_deadline`
and caller cancellation, not an already expired `terminate_at`. Qualified omission has no such
assignment deadline and retains the caller-lifetime/exit-proof rules above. Close the unit-start gate and
consume any ready Wait result at the observation boundary before declaring uncertainty. Only
that synchronized Wait plus a positive `ProcessState` proves leaf exit; nonzero exit or copy/log
errors may coexist with positive proof and retain their operational causes. Failed enforcement
keeps its short, prompt fail-closed observation path. No background result patches an already
published uncertain lifecycle. At the whole finite handoff expiry, output publication may also
be canceled: retain the uncertain local journal and previously published candidate prefix without
promising a newly exported inventory/final or releasing the execution reservation. None of this
qualifies descendant/tree containment or changes original execution, grant or delivery bounds.

Drain returns `complete` only when affected execution is confirmed quiescent and its result/remainder inventory is durably known to the controller. It may return `pending_delivery`, `pending_offline_expiry` or `uncertain` at the operator deadline. Do not turn an unreachable worker into a success to satisfy a timer. Offline cancellation is available only if a platform integration proves it; otherwise issued finite bounds remain enforceable where present. An omission-form Kaggle batch has no replacement offline timer or invented remote cancellation capability.

Process-tree containment and enforcement are OS-specific admission requirements. Proposed backends are Linux cgroups, Windows Job Objects if native Windows is selected, and a separately qualified macOS process-tree backend. Do not claim hard host-RAM/VRAM limits on a platform that only samples usage. A profile requiring hard enforcement is ineligible on a backend without it. Windows versus WSL and macOS enforcement limitations must be settled before promising those release capabilities.

A process group alone is not proof of generic descendant containment: applications may create new
sessions/groups or launch external services without being hostile. A group-based backend can qualify
only an execution contract that establishes all owned descendants remain in the controlled group,
plus a reliable whole-group exit check. Otherwise containment remains unsupported/unknown and
admission must fail closed. Sending a signal proves delivery, not quiescence. If the OS refuses enforcement, promptly persist
and report enforcement uncertainty, retain ownership and withhold a terminal final; neither ignore
the error nor wait indefinitely for exit after a failed kill. A persisted numeric
PID/PGID, command name, approximate start timestamp, leader disappearance or `ECHILD` alone is
not restart ownership proof; never signal a potentially reused identity or license replacement from
such evidence. Where restart cannot establish safe ownership/quiescence, preserve the start records
and results, report uncertainty and prohibit new starts. An additional ownership helper is not required
merely to avoid reporting uncertainty; any future helper needs its own failure and qualification argument.

## 12. Finite/offline batches

The controller transactionally reserves exact units in an assignment **before** emitting an immutable bundle. Bundle contents: schema/runtime references, finite assignment and deadlines, unit/package manifests, permitted input subset, application runtime artifacts, and an inventory of all blob digests. Output is a separate compact inventory and per-unit result artifacts; runtime caches/log debris must not pollute the retrievable result set.

The finite Go agent consumes this bundle without controller connectivity, applies the same local gating/publication rules, and publishes complete units incrementally. Its final inventory distinguishes completed, never-started and interrupted units. Copying the bundle is not permission to run it twice: export is a single-use assignment, bound to one execution session by the deployment procedure. This is a trusted operational constraint, not cryptographic prevention of offline copying.

### Registered-host exchange

The registered-host finite exchange path is restricted to actually registered native Darwin hosts; unknown required platform capabilities remain ineligible. Sealing requires the exact current worker/session/host observation, an explicit total retained-spool snapshot (including terminal but unretired data), and no unresolved assignment ownership. Fresh worker registration requires that full-ledger total; explicit zero is valid for an empty ledger, but omission/null is not observed zero. Historical registrations without it remain readable for original work but cannot authorize fresh connected allocation or finite export; an actual current registration restores eligibility. Exact cached registration/poll outcomes still replay before fresh admission checks, without changing their original body/digest or reapplying old observations. Cold-host reservation before actual inventory is not authorized by this path.

Finite sealing reuses ordinary indexed selection, resource reservations, attempt limits and drain/pause barriers. One transaction fixes every member, allocation, original deadline and sealed start authority before filesystem emission. Retries recover the same bundle and assignments; the export revision identifies immutable intent, not a renewed lease. Offline execution does not fabricate online receipts or control acknowledgments, refill members, or extend their bounds.

Runtime approval is local controller configuration over already verified catalog artifacts, scoped to the current controller instance. Requests cannot choose an executable or grant approval. A sealed bundle pins the unique compatible runtime/contract/target/ISA binding; the agent independently approves and freshly verifies its deployed executable and declared support files. Omitting configuration after restart disables new exports without revoking old sealed bundles or blocking their import.

Default managed output is confined to `hostRoot/exchange/<BundleID>`. The Kaggle CPU publication contract additionally permits one explicitly bound compact-publication directory, separate from private state so notebook-saved outputs do not contain caches, runtimes, journals or logs. This is a single provider-required placement, not arbitrary external output or a generic multi-root store: direct publication, session/root binding, shared aggregate accounting, destination-filesystem space checks and safe recovery must cover every output and intent. It does not rely on symlink following, cross-filesystem rename or uncharged mirroring. Every SDK-created retained cache, work, original artifact, output copy and pending copy intent is charged before writing; replacement cannot reduce an older retained charge before durable physical replacement. Exact declared sources already inside the managed root are tracked even if provisioned after index initialization. External read-only operator-provisioned bundle and deployed runtime/support sources remain operator/deployment storage responsibility, not SDK spool quota; deployed sources must remain protected from mutation during issued work. Native free-space observations do not establish a quota over those external sources. The operator CLI's export destination is likewise a dedicated, exclusively owned input-transfer cache, not managed agent output or controller-host storage. Transfer failure preserves the same sealed ownership for retry.

An explicit compact publication binding retains the canonical root and held guard identities; resume never recreates a missing bound guard. Missing/nonregular private ledgers, a reinitialized ledger without its bound publication domain, or lost root/guard identity fail closed without releasing ownership. Deliberate replacement or rollback of a populated SQLite ledger with an older coherent copy is outside the trusted exclusive-storage recovery contract; these checks do not establish forensic rollback detection.

Kaggle-only separate bundle metadata does not change the read-only blob root or sealed authority. The bootstrap always deploys the approved agent and runtime executables to exact digest-derived targets alongside its four bounded metadata files in the existing dedicated `MetadataDirectory`, outside SDK-owned roots, inputs and saved outputs. Mounted paths remain source bindings, not executable-permission guarantees. Read-only support/data paths and other argv elements remain unchanged; only the agent command and approved runtime argv[0] use the derived executable targets.

One explicit `DeploymentBudgetBytes` allocation covers all four final serialized metadata bodies plus every distinct physical executable destination. It must fit within the original sealed baseline spool allowance, not add capacity or imply the rest of the baseline is free. The complete checked sum is established before any write. Each executable is copied and hashed from its held regular source descriptor into an exclusive owner-only executable target, then synced before execution. Existing targets may be reused only with exact original bytes, size and mode; partial, foreign or changed targets fail without replacement, alternate names or extra pending/mirror copies. Failed or partial deployment retains its full allocation until positively removed. Ordinary SDK cache/work/output reservations remain independent; deployment does not reduce their charges. This is upfront provisioning, never a chmod/copy fallback after execution fails. All deployment files must verify before agent-version or finite execution. Old pinned source is neither rewritten nor upgraded to this behavior.

Input and saved roots must already be canonical real directories. The bootstrap may create only its explicitly configured private, metadata/deployment and publication leaf directories with owner-only permissions, under existing canonical real parents; it never creates missing ancestors, chooses fallback locations or changes existing permissions. Existing SDK roots remain subject to ordinary identity/journal checks; creating a directory grants no new execution, storage or refill authority. The renderer derives the compact saved-output relative prefix from the configured saved/publication roots and binds it into the prepared source. Transport strips only that exact prefix for collection and restores it for downloads; collector-relative finite paths remain unchanged.

Import binds the durable original assignments and accepts available raw candidates independently of final inventories. Raw-publication acknowledgments are neither scientific acceptance nor terminal proof. Final inventory and any qualified resource-stop evidence pass the ordinary reconciliation rules together. Returned aggregate acknowledgments retain all durably imported progress despite record replay or a later-file failure. The agent validates the entire acknowledgment against retained originals before changing any member journal; a genuine operational write failure may retain a valid prefix. Reopening the same bundle skips exact acknowledged terminal archives and continues retained members without replay. Unknown ownership closes new starts rather than manufacturing a final inventory.

See [finite exchange operations](operations.md#registered-host-finite-exchange) for configuration and commands, and [deployment](deployment.md) for tested-scope limitations.

### Managed finite sessions

**The selected Kaggle path retains the Go finite agent.** Its generated Python bootstrap
launches the agent and an approved application runtime. The controller stays on the Mac;
the issued batch needs no live controller connection while running. Retaining the agent is
the current implementation/operator choice, not a Kaggle requirement or a requirement that
application code be Go. The qualified Python application uses the image's existing interpreter.
A notebook-only backend is neither implemented nor selected. No blanket support for arbitrary
Kaggle-supported languages or ordinary study notebooks is established.

The current renderer requires executable sources inside the supplied input root and always
copies runtime `argv[0]` into the deployment directory. It cannot bind a preinstalled Python
interpreter directly as that executable without relocating it. An interpreted application's
approved executable can instead be a standard Python zipapp with a qualified absolute shebang:
the renderer then deploys the code archive, while the platform's interpreter and libraries stay
in place. One supplied NumPy study has executed and passed ordinary finite import/domain
validation this way on Kaggle using Python 3.13 and NumPy 2.1.3. This is an application packaging
option under the existing contract, not a new backend or a requirement to retain the Go agent.

The finite runtime reference verifies the declared executable and explicit support files;
it does not discover or reconstruct a complete Python environment. Interpreter paths, library
availability and compatibility still need qualification; copying an interpreter alone establishes
none of them. The native agent's stdin/stdout protocol requires an application adapter around
an ordinary study function or CLI. The qualified example leaves the ordinary calculation
unchanged and wraps it separately. No arbitrary Python dependency or Perry compatibility is implied.

Kaggle planning uses a known, upfront-qualified environment profile, not a permanently connected worker advertising free slots. The operator identifies the CPU environment as four cores; the initial Kaggle path targets that CPU profile, while GPU admission remains deferred to a follow-on GPU environment. Provider/account time allowances must be verified and supplied as deployment budgets rather than assumed to be a fixed entitlement. Memory, writable-storage allowance, process/session concurrency and lifetime budgets must be supplied and qualified upfront, not invented from the CPU count. Seal a fixed batch against that profile before notebook creation; no per-notebook inventory report or controller approval handshake is required. A lightweight local startup check verifies the expected environment/runtime/inputs and writable space without turning the notebook into a live capacity-reporting or refill service. Profile capacity is explicit provisioned authority, not a fabricated native observation. Unknown required enforcement capabilities still do not qualify. This planning contract does not authorize live cloud execution. Qualified synthetic execution and supplied-input managed-command evidence are recorded in discovery §§17–19; automatic-input normal-command qualification is recorded in §23. These establish the exercised example, not general Linux/Kaggle workload or mount guarantees.

Managed-session advancement and collection reuse one owner/claim/finish state machine for the native-Darwin fake path and an explicitly configured local CPU protocol entry. CPU owners retain the planned CPU provider kind for capacity accounting; a fixed owner-kind/protocol pairing does not retag them or relax native fake validation. The library entry alone does not activate controller-main cadence or credential discovery. Optional service activation freezes explicit controller-local fixed-owner or finite preapproved planning-request entries. Each resolves to one sealed owner; supplied mode uses upfront-qualified input, while explicit automatic mode uses the checkpointed staging contract below. Missing configuration constructs no CPU client or runner and reads no credentials. The service scopes both stale-owner recovery and due selection to that exact owner; it must not claim other owners merely to reject them in setup. It invokes bounded advancement with cancellable waits, retaining the existing lightweight controller lifetime through idle and active I/O and joining before root release. Only positively committed, entirely expected per-owner errors may continue; SQL, authority and invariant failures stay loud, including when joined with cancellation. Protected explicit authorization remains on the controller, separate from generated source. Supplied-input mode creates no datasets; automatic mode may stage its specified private dataset. Neither configuration qualifies mounts or termination, replenishes external capacity, or authorizes live provider operations. One controller-database owner references one sealed bundle; membership, attempts, resources and original deadlines remain the existing finite-assignment authority. Creation seals ownership and reserves a session slot transactionally before staging. `max_sessions`, declared `workers_per_session` and bundle member count are distinct; a stage-plan process setting is not itself evidence that a remote runtime enforces it. There is no provider credential/configuration endpoint. Optional cadence and finite planning requests come only from explicit local configuration, not live capacity discovery or refill.

The server-owned CPU planning approval optionally limits `max_units_per_assignment` to 1–64;
absence retains the existing 64-unit bound. This is a prospective assignment-size bound, separate
from notebook/member/process concurrency and scientific unit identity. Small assignments let
individual members finish naturally within a finite provider session; they are not a runtime
estimate, guaranteed fit or a new execution deadline. Unselected package tails stay unowned and
eligible for other assignments under normal admission. The cap is not request-selected, part of
SDK/profile bytes or part of the frozen standing-service digest. Tightening current local approval
therefore affects only fresh CPU seals, including the next ordinal of an unchanged standing
service; exact old request/ordinal replay and all issued clocks/membership remain unchanged.
Connected-native and registered-native finite assignment sizes are unaffected.

Bounded advancement persists stage/submission intent before external effects and resolves ambiguous submission rather than blindly resubmitting. References bind a private exact version. Collection uses ordinary bound artifact/candidate/final ingress and genuine acknowledgments, preserving usable siblings across errors/rate limits; page progress cannot skip failed entries. Provider entries retain canonical paths and an optional payload length: absence remains unknown, never zero or an inferred listing value. Metadata reads remain bounded by the existing metadata limit, and any supplied length must also match. Canonical candidate references retain their independent exact blob digest/size authority and ordinary pre-transfer reservations; an absent listing length neither grants credit nor relaxes stream verification. The CPU adapter uses the exact-version session-output path inventory, not the basename/size UI listing; downloads still obtain a fresh exact-version redirect and send no API credentials to the allowed download origin. Only exact reserved SDK housekeeping paths are ignored; an absent housekeeping length is not evidence of a zero-byte file. Provider terminal evidence can release external session-slot bookkeeping, never substitute for unit quiescence, missing finite finals or irrecoverable-spool-loss proof. Cancellation/join retains controller authority through outstanding I/O and metadata completion. Qualified fake-provider outcomes are not guarantees of Kaggle idempotency, readiness, cursor stability or environment termination; real transport needs its own evidence.

CPU collection retains one bounded pending page in a private column of the existing managed
owner row. Its local round-robin position addresses that exact saved inventory, not a fresh listing
or a fabricated offset within an opaque provider token. Successful entries are removed only after
ordinary ingress/ACK and applicable local block clearing; failed siblings remain pending. The
provider's page-end token is installed only after all pending entries succeed. A turn attempts at most
eight new output stream opens, including nested candidate/final dependencies, then cooperatively yields
before another open. Already-open streams and owned metadata completion are joined, never cut off
or range-restarted by this scheduling quantum. This is a work bound, not a wall-clock latency SLO.
Current original-member RAW/positive-final ACKs suppress remote metadata and payload rereads;
uncertainty-only reconciliation must still permit a later positive final. In-flight candidate
metadata may be reread, but verified linked blobs retain their existing scope/size authority.
The private continuation contains only bounded logical paths/sizes/tokens, not payloads or download
capability fields, and cannot bypass original setup/source/execution validation. Useful entries accompanying a
listing error may progress, but that real error is returned in its originating turn; a resumed page
never invents a new clean HTTP429 or fresh listing-success fact. Private continuation state remains
outside the legacy owner manifest/status JSON; a scheduling yield is not cancellation, collection
completion, terminal proof or permission to retry work.

Collection-progress checkpoints retain their independent one-second metadata context while
waiting for a pooled connection and for queries and updates. A new physical connection has the
driver-owned initialization limits described above; its open may outlast that context. After
acquisition the method checks cancellation, then synchronously owns the pinned SQLite driver's
deferred transaction; caller cancellation
does not asynchronously end it between operations. Deferred BEGIN acquires no read/write lock;
actual queries and updates still use the original context. Cancellation observed before commit
admission explicitly rolls back and releases the connection, preserving prior ACKs and committed
progress. Independent SQL, rollback and connection-close failures remain errors, including when
joined with cancellation. Once admitted, `sql.Tx.Commit` has no context parameter: cancellation
racing after admission can lose to a successful durable commit, which is not relabeled as rollback.
Commit/rollback/fsync remains subject to driver/OS completion, not a hard one-second bound.
A failed driver Commit or explicit Rollback can leave a physical SQLite transaction active even
though `sql.Tx` is already done. The checkpoint discards that exact owned connection through the
standard `Conn.Raw`/`driver.ErrBadConn` interface rather than pooling a suspect transaction; the
original error stays fatal/uncertain and replacement connections receive the normal settings above.
Only the intentional discard sentinel is consumed. Unexpected disposal errors remain independent
errors. Discard proves non-reuse, not physical-close success or the transaction's scientific outcome;
the standard pool API does not expose a separate underlying driver-close result. A commit error
does not prove rollback and grants no automatic SQL or provider-effect replay.

Collection retry scheduling preserves the longest listing or per-entry HTTP `Retry-After` hint
in durable `NextDue`, including joined failures, without losing independent operational or cleanup
causes. Durable private page progress wins over an older aggregate callback result. Future due
hints survive vanished-local-claim recovery; saved durations are not reapplied on each resumed
page turn. Partial-candidate retries skip a blob only when the verified artifact catalogue and the
original assignment's existing output link both match its exact digest/size and the local store
confirms its presence. An unlinked local artifact is reusable only when it exactly matches an
`Inputs` digest/size of the candidate's original sealed unit/spec. It then passes unchanged ordinary
finite artifact ingress, including admission, streaming digest verification, output linking and
accounting. Mere local presence or another unit's reference is insufficient; unrelated candidate
bytes still come from the exact remote execution. These optimizations change neither source/path,
member/assignment, first-valid-result, raw-publication nor final-inventory authority.

**Successive finite sessions and live refill are different capabilities.** Autonomous turnover
from finished/refused or positively proven unsubmitted-expired batch A to eligible finite notebook B within standing approved
limits is implemented through explicit standing approval. Live refill of a running notebook remains outside scope. New seals use the existing finite selector, reservation transaction and request cache; no running bundle is extended.

Execution-concurrency bookkeeping concerns the exact owned logical provider execution, not
physical destruction of Kaggle's VM. A qualified exact-version/source/input-correlated provider
terminal observation may release that session's execution-slot reservation independently of
pending collection, numerical acceptance and member final receipts. Terminal is not scientific
success, complete output retrieval or generic descendant-exit proof. Ordinary uncertain-member,
retained-candidate and retry authority are separate; external slot release cannot fabricate any
of them. Unknown identity, submission or terminal observation stays held. Log EOF/disconnect,
member acceptance, elapsed deadlines, deletion or an RPC cancellation acknowledgment alone do
not settle that identity/policy. A provider terminal **status** and a cancel-request acknowledgment
must not be conflated. Kernel/version numbers are not cancellation session IDs.

For the CPU HTTP protocol, only exact pinned SDK status strings `COMPLETE`, `ERROR` and `CANCEL_ACKNOWLEDGED` qualify after a fresh successful exact-version/private/source/input/CPU/internet correlation against the durable verified execution. Missing/numeric/default/other strings, `CANCEL_REQUESTED`, hints and failed correlations remain nonterminal. The fenced finish monotonically releases execution-slot accounting without releasing member ownership.

A subsequent provider capacity refusal is possible even after honest local accounting release.
Only a narrowly qualified decoded submission rejection, with no conflicting execution identity,
may retire a rejected attempt and permit a new batch after a durable cooldown. Generic HTTP429,
timeout, missing reply, absence or an empty listing are not non-dispatch evidence. Do not repush
an uncertain Save or reuse/renew its original rights. New genuine batches receive new fixed finite
identities/windows under explicit standing work/resource/concurrency and any actual cumulative
budget approval; there is no invented default lifetime notebook cap. Accelerator quota metadata
neither grants CPU allowance nor guarantees admission. Collection retains good data/ACK prefixes
and may continue while independent eligible work uses available approved execution slots.

The opt-in refusal predicate is the exact decoded application error `Maximum batch CPU session count of 5 reached`, zero/omitted kernel and version, empty ref/URL and no invalid-source identities, with no transport/read/decode/Close failure and an explicitly positive cooldown. The number five is not quota authority. This is an operational non-admission policy, not proof that input/notebook metadata was never created. A distinct reconciled no-execution record binds the original submission/source/bundle/members. One fenced atomic finish checks there is no contradictory receipt/start/grant/final/candidate evidence, refunds only that never-admitted reservation attempt once and releases only its owners/resources. It fabricates no worker final, loss, domain verdict or physical termination. Any SQL/callback failure rolls back the whole finish transaction. The maximum original absolute cooldown across refused owners gates fresh seals, not cached recovery; it is never rebased on restart or a slow finish.

If the original start cutoff expires while a CPU owner is still durably `sealed`, `stage_intent` or `staged`, **before submit intent**, a fenced metadata transaction may close it as `cpu_unsubmitted_start_expired`. Original sealed identity/membership/resources and absence of contradictory execution evidence must positively establish that no notebook submission was attempted. It records distinct terminal evidence, refunds only the exact never-admitted reservations once and releases only their ownership/resource/slot accounting. It retains source, input-upload/dataset checkpoints and history, including uncertain input effects; it does not fabricate SDK finals, loss, scientific verdicts, `ExecutionTerminal` or complete collection. Already expired qualified owners retire before setup/source/provider I/O. A fresh standing batch receives distinct identities/windows within actual approval; replay of the old seal retains its original owner identity and issued rights. Reload current managed status to observe durable closure rather than relying on the cached issuance snapshot. A `submitting` owner, ambiguous Save or legacy `unresolved` owner without positive provenance stays held even with nil execution references. Expiry is never permission to renew old rights or repeat unknown input/submission effects.

Stopped-root preparation administration uses the existing exclusive controller authority lock and local child-quiescence proof, without starting a controller, restoring services, creating a root, migrating SQLite or initializing the artifact store. It accepts only an existing supported schema. Bounded keyset inventory exposes original owner/bundle identity, phase, an inspection token and upload index/path/digest/size/progress/handle-presence/HTTPS-origin metadata, never private tokens or complete upload URLs. The one permitted CAS read is the original digest/size-pinned input-manifest metadata (at most1MiB); application/runtime/scientific payloads are not opened. Mutations also reject any retained active managed operation rather than clearing it on the assumption that stopping the controller completed it.

An explicitly approved upload cancellation consumes exactly one retained original started/incomplete resumable-upload handle internally. It requires the original validated checkpoint/manifest and the same positive pre-submit proof used for retirement, a matching inspection token and explicit origin/index selection. It sends one bounded unauthenticated DELETE to that original approved Google upload URL, without redirect, probe, PUT, replacement, retry or provider credentials. A durable intent in the existing request journal precedes the effect; per-original-owner/upload-slot accounting prevents another request ID from bypassing an unresolved intent. A same-body replay returns its recorded outcome without network I/O. Only observed HTTP499 with clean response consumption/Close acknowledges cancellation; other statuses, failures and lost replies stay uncertain. Neither acknowledgment nor uncertainty changes the checkpoint, proves non-submission, or releases ownership. This is upload cancellation, not notebook termination.

### Managed preparation handoff and scoped administration

The controller may start with managed admission closed (`--managed-preparation-closed`). This
single conservative gate pauses **all managed advancement, including collection**, and fresh CPU
seals; it does not stop native assignments/validation, revoke issued rights or close lower artifact
ingress. An already admitted managed action owns its complete setup/provider/nested IO/checkpoint/
finish/deferred-release lifetime and is counted until it returns. Closing admission never cancels
that action or prevents its remaining original nested IO. Fresh direct/standing seals hold the same
admission fence through commit; cached original-request replay remains a lookup. Idle service loops
and nested transfers do not create extra action admissions. Closed plus zero admitted actions is
**managed-action drain**, not whole-root/local-child/provider-execution quiescence. Independent
scheduled/on-demand log observations and explicit output-archive transfers use lower transfer
admission, not this managed-action gate; drain does not stop all provider reads. Existing root
Close still cancels/joins other owned IO before releasing authority.

Normal operator-mTLS admission status/control is current-process generation and monotone-revision
bound. `closed` must be explicitly present, including for resume; a missing/null field cannot mean
false. Future explicit closed/open intent is durable in the existing target-control metadata,
atomically committed with its existing request-journal receipt. Same-root startup honors a retained
close without an extra flag; after explicit resume, ordinary unattended recovery remains open.
An absent intent row preserves legacy/default open startup; historical process-local receipts are
not interpreted as intent. `--managed-preparation-closed` can still explicitly force closed startup.
Generation, control revision and whole-action counts remain process-local: startup closure is not
proof that the previous process drained or that its interrupted effects completed. This adds no
scheduler, queue or provider operation.

The supported planned-change seam is normal operator command `managed-preparation-handoff` with
an explicit closed control request. It always submits that request, then observes until the exact
acknowledged generation/revision is closed with zero admitted actions. After waiting it reconfirms
the exact original close through idempotent replay against the latest durable intent, not a new
control nonce or revision. It never substitutes a newer
generation/revision, cancels owned actions, invents an expiry, executes replacement commands or
reopens admission. A failed/unknown observation is not a handoff receipt. Latest exact control
replay checks the latest durable intent as well as the in-process fence, so an older close cannot
masquerade as a safe handoff after an unacknowledged newer resume. Low-level status/control remain
available; a close acknowledgment alone need not mean drained.

After the verified seam, separately authorized, operator-serialized stop/change/start uses the same
root and compatible configuration. The replacement inherits closed intent; verify its new generation
and closed/drained status before a fresh explicit resume. Bare signals and package lifecycle stop
are not this planned-handoff operation. Whole-study/native/helper quiescence and frozen configuration
compatibility retain their independent checks. The old binary cannot bootstrap this capability into
itself; first activation requires an independently established safe seam or separately approved
one-time local cancellation/stop retaining interrupted input effects as unknown. No process/VM/upload
termination is inferred.

An exact-owner live preparation projection reuses the bounded original metadata proof and exposes
only safe upload/create/progress flags, origin-only handle presence, inspection token and admission
status. It reads the verified small original input manifest, not scientific/runtime/source bytes;
no tokens, capability URLs, bodies or raw checkpoint are returned. Inspection can report blockers
while an operation is active. Live retirement requires closed/drained admission held through the
entire existing proof/mutation commit against resume, fresh seals and claims. It retains exact
original bundle/member/no-submit/receipt/grant/report/final/candidate/charge/reservation checks and
refuses current-instance active operations or target-bound uncertain children. A prior-instance Go
operation marker may use only the existing metadata-only local recovery, never a combined new claim
through the closed gate. An old validator is positively unrelated only when its retained candidate
resolves to a nonmember assignment; missing/unresolved bindings and unsupported continuation roles
conservatively block retirement. Positively unrelated unproven children remain charged and untouched.
Generic offline root-quiescence and SDK proof gates are unchanged. Upload history/unknown effects remain
retained; this is neither upload cancellation nor permission to replay Stage effects.

After a positively proven operator pre-submit retirement refunds an exact consumed replacement,
its explicit overlap permission remains consumed. Only a **new** exact `unit-repair` risk consent
may renew it: bind the predecessor request/consumed assignment/retired owner and the persisted exact
`cpu_operator_abandoned_pre_submit` plus refunded charge. Recheck current spec/token/original owner
pins/readiness/candidate absence, with unchanged original used/allowed numerical attempts and grant0.
Keep all predecessor approval snapshots and request/witness/retirement/charge history. Generic SDK
no-start refunds/expiry do not renew consent or restore automatic429 fallback; the qualified clean
capacity-refusal exception remains distinct. No new scientific identities, resource allowance or
retry budget is created. Normal fresh seals still obey the configured assignment cap and capacity.

Separately, explicit operator abandonment may close an original bounded **or clockless** preparation as `cpu_operator_abandoned_pre_submit`. It reuses the original sealed-bundle/member/no-submit/reservation/refund proof and additionally requires the original exact unrefunded unit-charge records. It rejects submitting/legacy-unresolved owners, execution hints and contradictory receipts/grants/reports/candidates/finals/ACKs. Cancellation evidence is neither required nor sufficient. One fenced idempotent metadata transaction records the honest distinct closure/evidence, refunds the exact never-admitted charges once and releases only that owner's member/resource/slot accounting. Accepted results, original manifests, private input checkpoints, source pins and history remain unchanged; no deadline, SDK final, data loss, provider terminal state or complete collection is fabricated. These commands neither plan replacement work nor reset standing seal counters or original rights. Operating records and the bounded discovery/cancellation/separate-retirement procedure are in [Kaggle operations](kaggle.md#stopped-pre-submit-preparation-recovery).

Standing approval freezes a service identity, template digest, per-batch duration/member bounds, optional dispatch cutoff and optional cumulative seal cap. The seal transaction chooses time once; empty/capacity waits consume no ordinal/window. Every committed seal, including a subsequently refused, unsubmitted-expired or explicitly abandoned one, consumes the explicit seal cap if supplied; this cap is separate from unit execution-retry accounting. Without a cap there is no default lifetime notebook limit. One issuer and a fixed approved transfer-width advancer pool use existing indexed due claims and joined lifetimes, not a goroutine per historical owner. A terminal A can retain collection/member ownership while B seals other eligible work. Completing standing approval stops only new seals, never recovery of old original rights. Missing-output reexecution is not inferred from terminal status; the approved demand-blocked recovery contract above explicitly accounts for overlapping attempts rather than abandoning A. That recovery path is locally implemented/tested, not qualified by a real-account overlap trial.

Each standing advancer alternates its preferred due-work class after admitted work: running-owner
observation, then other managed work (including collection), with work-conserving fallback if the
preferred class has no eligible owner. Due order remains within each class, and bounded lost-claim
re-selection/admission/fencing remain unchanged. Empty claims do not consume a class opportunity.
This gives both classes service opportunities under sustained backlog; it neither preempts active
IO, overrides `NextDue`/RetryAfter nor promises a per-owner wall-clock SLO. The approved width and
configured cadence are unchanged, not new polling/resource authority or another scheduler.

The earlier bounded SDK investigation in
[discovery §21](distributed-execution-discovery.md#21-external-termination-and-reusable-capacity-public-source-investigation)
did not establish physical environment teardown or cancel-session identity guarantees. Those
stronger guarantees are not prerequisites for honest logical execution-slot bookkeeping. No
cancellation primitive or general cloud manager is introduced just because a client method exists.

A Save response may identify the planned notebook by the original `owner/slug` reference or by
the observed exact `/code/owner/slug` reference paired with its exact canonical HTTPS Kaggle URL.
An explicit positive version and kernel ID are still required, and this supplies only an unverified
creation hint. Missing/foreign/conflicting references and URL variations remain unresolved; no
latest lookup or resubmission is inferred. Exact-version metadata correlation accepts only the
legacy empty or observed `None` CPU machine-shape sentinel, still requiring explicit private,
GPU/TPU/internet flags, original input and byte-identical source. Other shape strings and absent
false flags do not become CPU evidence.

The official status response defaults to queued, so a valid empty status object is allowed.
Hermes preserves an omitted status as raw unknown and nonterminal; it does not synthesize a
queue state, completion or capacity release. Invalid/non-object envelopes and remote HTTP
errors remain errors. This lets ordinary collection continue while a newly created session
has not yet emitted a status field.

After successful exact correlation, the first known terminal kind (`COMPLETE`, `ERROR` or
`CANCEL_ACKNOWLEDGED`) and local observation time are retained atomically with the terminal/slot
finish in private owner columns. These are operational evidence, not member outcomes or an OOM
retry/resource diagnosis; arbitrary provider failure text is not persisted or logged. Existing
terminal owners with no kind remain honestly unknown, not backfilled from their terminal bool.
Legacy `ManagedSession` JSON is unchanged for strict clients. The read-only opt-in
`/v1/managed-sessions/{id}/terminal-status` projection exposes original identity, terminal bool,
`status_known`, qualified kind and observation time without another provider request or advancing
any owner. It records the first qualified terminal observation, not a fresh status or execution
clock, and grants no replacement/overlap/resource authority.

The first qualified terminal `ERROR` also retains one private allowlisted notebook failure code.
Only the exact trimmed provider sentence `Your notebook tried to allocate more memory than is
available.` within an original 4096-byte input becomes `provider_reported_memory_exhaustion`;
every other ERROR reason becomes `provider_error_unspecified`. Arbitrary prose is discarded,
not copied into metadata, logs or errors. COMPLETE, cancellation and uncorrelated observations
carry no reason. Old owners without a captured code stay unavailable; no inference from text,
a terminal bool or application outcomes backfills them. The separate operator-only
`/v1/managed-sessions/{id}/failure-status` returns the original terminal projection, a
`reason_recorded` flag, optional code and static summary. Both legacy owner and terminal-status
JSON remain unchanged. This is notebook-level provider reporting: not a measured peak, member
OOM, required allocation, typed resource-stop or authority to retry/escalate.

### Optional fixed-worker memory observations

Trusted bootstrap `memory_diagnostics_version:1` explicitly enables one evolving operational
sidecar, `diagnostics/memory-v1.json` (at most 64KiB/64 original members). Zero/omitted mode
preserves the legacy source/stamp/marker/publication shape. Mode is pinned in both prepared
source and the fixed-session marker; unsupported modes or flipping an issued root fail closed.
Diagnostics mode is not an agent-version floor: current approved software can render mode0.
Fresh unpinned owners use the current notebook renderer and approved agent artifact; source reuse
is restricted to that exact original owner's verified pin. Retained pins may still need lawful
original staging/submission recovery as well as collection/archive access. Recovery-only standing
configuration prevents new issuance by an old service without altering those original rights.
It requires an explicitly approved matching agent artifact and reader, never rewriting an old
issued source or scientific bundle/candidate/final/ACK. The original source stamp, not today's
configuration, enables the exact diagnostic path.

Sampling is **boundary-only**: runtime initialization, owned process start, durable grant/result
boundaries and synchronized owned completion. There is no periodic observer or delivery SLO.
PID/start-tick checks bind numeric `/proc` samples to the owned leader only; no descendant scan,
retained-PID adoption, wait4 attribution or process-tree total is claimed. `VmHWM` is the leader
process-lifetime high-water actually observed at a boundary, not guaranteed final/max-ever or
per-unit peak. Grant indices mean the last durable grant when sampled, not causal attribution.
A long unit or whole-notebook death can leave only an earlier prefix.

The memory-only cgroup-v2 observation reuses bounded mapping and physical-root/ancestry proof.
Only established effective limits are known; hidden/delegated/v1/unsupported/missing controls
remain unknown/partial rather than the approved profile. Current memory and OOM/event deltas
are scoped shared-cgroup observations which may include siblings/unrelated processes, not
member-OOM proof. Baseline time/identity, unavailable reads, migration and sticky counter reset
are explicit; unavailable is never zero. No raw proc/cgroup paths, argv, environment or errors
are exported. Fixed-worker admission and `HardTreeMemory:"unknown"` remain unchanged.

Publication uses the existing guard, pending/atomic replacement/fsync and original spool ledger,
prospectively admitting both bounded copies. Missing existing headroom disables only this
optional writer; it grants no extra allocation, kills or retries. Real diagnostic infrastructure
failures retain their independent causes under static wording and are deferred until ordinary
scientific candidate/final publication completes. Restart preserves the validated sequence,
observed peaks and baseline prefix, marking previous observations interrupted without adopting
processes. A saved observation is neither a FINAL nor exit/ownership proof.

The managed collector counts diagnostic opens in its normal quantum, validates original owner,
bundle/export/member/grant identity and attaches the fenced original execution/source. One
private latest record accepts exact sequence/byte replay, rejects conflicts/older/regressing
peak documents and never creates a finite ACK. Bad/missing optional contents do not pin saved
scientific pages; independent transport/Close/cancellation/SQL causes and real provider backoff
remain visible, without inaccessible-member/overlap facts. The operator-only
`/v1/managed-sessions/{id}/memory-status` exposes cached metadata, not a provider refresh or
promise of a last snapshot before settlement. Legacy status views remain unchanged.
Explicit archive export negotiates the exact v1 namespace in an authenticated response header;
the strict extractor permits only that bounded file/directory. Its protected raw sidecar bytes
are not diagnostic acceptance; generic finite import still imports only scientific records.

### CPU protocol and immutable prepared source

The CPU HTTP protocol client and deterministic notebook renderer are implemented managed dependencies. The supplied-input library service has passed one real Python/NumPy session with automatic submission, exact-version correlation, collection and ordinary domain acceptance. Earlier interrupted attempts also recovered their original source/execution without resubmission or deadline renewal. The normal compiled controller/operator commands separately passed artifact upload/submission, planning restart, service-only restart, automatic acceptance, graceful shutdown and offline local-quiescence inspection. This is foreground command proof, not installed cloud-service or broader physical-host qualification. The automatic-input normal-command path also passes one real supplied-synthetic example (§23); arbitrary applications and successive-session cloud turnover remain unqualified. The logical turnover/refusal paths described above have local synthetic evidence, not a real-account next-admission guarantee. Before submission, the CPU owner pins the exact prepared source in the existing charged, verified artifact catalog. Restart loads that immutable source and binding rather than rerendering old work with changed configuration. A separately retained, unverified exact-version candidate may survive an ambiguous submission; it is not verified execution, observed privacy, readiness or terminal evidence. Only ordinary exact source/version correlation promotes it. Missing candidates remain unknown without latest-version discovery or resubmission. Source preparation remains inside the existing managed-operation lifetime but outside the provider transfer-slot hold, so it uses normal artifact admission without consuming two simultaneous slots. Typed cursor expiry durably resets only the cursor before returning the recoverable error, preserving acknowledged data and partial progress. Genuine SDK finals reconcile member resources, not the external notebook slot; only the separately qualified exact-owned logical provider-terminal/refusal or proven-pre-intent-expiry policies release execution-slot accounting. An unbound raw status or listing EOF alone leaves it held. Supplied-input readiness requires explicit upfront qualified private-input authority. The automatic mode below uses explicit positive predicates with local fault tests and real example-path evidence. This establishes neither universal attachment/layout behavior nor a general immutable mounted-version guarantee. Submission is single-shot: missing or ambiguous correlation stays unknown, and resolution requires a durably known exact version rather than a latest-version guess or blind resubmission. Raw provider status and listing EOF establish neither environment termination nor output completeness. Credentials remain outside generated source, and signed downloads do not inherit API authorization. Pure source tests, local HTTPS fixtures and cross-compilation do not qualify Python/Linux/Kaggle execution, writable/unsaved layout or permissions.

Automatic input staging is an explicit opt-in service mode, mutually exclusive with supplied input.
Its preparation uses a nonsecret immutable manifest derived from the sealed CPU plan and approved
catalog agent. Local HTTPS/restart/fault tests and one real normal-command Python/NumPy example
cover automatic uploads, private-v1 metadata/inventory checks, submission, bootstrap access to the
expected files, collection and independent acceptance. This is example-path evidence, not a general
server, mount or resume guarantee; historical observations live in discovery §23.
An existing managed owner may retain one private `input_stage` checkpoint in protected controller
SQLite storage; upload capabilities never enter public owner JSON, the artifact catalog, generated
source or ordinary progress/errors. Saves are fenced by the original CPU owner/staging phase,
instance and operation revision, preserve the public owner and issued rights, and allow only
monotonic intent/handle/completion progress. A missing handle after a recorded start remains
unknown; it does not permit another start. A dataset create acknowledgment is not version,
privacy or readiness evidence. Callers retain the existing managed-operation lifetime through
short metadata checkpoints and closure; no second scheduler or upload store is introduced.

Local wire codecs describe explicit private dataset creation and blob upload fields from the
pinned SDK, but perform no RPC. Decoded HTTPS targets still require independent exact-origin
approval before use; request reconstruction is not permission to repeat an ambiguous effect.
Direct relative-path inventory and use by the generated bootstrap have one real example-path
qualification; general layout/version guarantees and resume remain unqualified.
The HTTP plumbing makes one blob-initiation or private-dataset-create attempt
without following returned capabilities or retrying ambiguous effects. A separate whole-file PUT
helper requires an explicitly approved exact HTTPS origin, sends no API authorization/cookies,
and does not follow redirects or resume. Its owned body guard joins source reads before releasing
the catalog file; a response arriving before the authorized bytes were consumed remains an error.
PUT completion requires HTTP 200/201, all authorized source bytes consumed and no error, including
independent cleanup failures. It does not establish dataset readiness. A failed one-shot PUT emits
one static-format numeric/boolean diagnostic: response presence/status, local source bytes consumed,
expected bytes, typed timeout/cancellation/deadline flags and the original context state. Its
`do_error`, `eof_qualified`, `source_error`, `file_close_error` and `response_close_error` booleans
are recorded directly at the owning boundaries, after joined request-body and response/file cleanup.
EOF qualification can coexist with a later independent file-close failure; it does not make that
sibling operational. A transparent sanitized PUT error carries those five facts without changing
its original cause tree or classification.

The ordinary managed finish emits one additional `operation=input_upload_put_finish` event only
for that fresh failed PUT, after its transaction cleanup. It attributes the original claimed
`owner_id` (only `managed-` plus 64 lowercase hex digits, otherwise static `invalid`) and numeric
`operation_revision`, repeats the five owning facts, and reports `put_expected_cause`,
`finish_committed`, `expected_cause`, `service_pending`, `canceled` and `context_canceled` booleans.
`put_expected_cause` describes the original operation error; `expected_cause` describes the whole
returned error including finish failures. False can mean a known fatal local origin or an
unclassified origin, not a diagnosed remote cause. `service_pending` is the existing committed
operational-error disposition, not a new retry policy. `finish_committed:false` means commit was
not positively confirmed; it proves neither rollback nor absence of remote effects. Finish
cancellation facts are sampled at return. The finish event is independently attributable; the
stage-only line has no owner identity, and concurrent log order/cancellation does not prove which
worker initiated shutdown. Neither event is persisted as another authority or replayed from a
checkpoint.

Local consumption is not network delivery or server commitment. No error text, target, token,
filename, headers, response body or dynamic type payload is logged; diagnostic facts never change
classification or checkpoint policy. Unresolved checkpoint replay makes no new PUT and emits
neither a duplicate PUT diagnostic nor a PUT-finish diagnostic.
A PUT `Do` failure whose entire error tree consists only of EOF/UnexpectedEOF is an operational
incomplete reply only after the full authorized source was consumed without a local read failure.
The request-body guard records local failures independently of what `Do` returns, including an
error returned alongside the final bytes or replaced by a later transport error. Early source EOF,
local file/response-close, checkpoint failures and unknown joined siblings remain fatal; ordinary
original-context cancellation remains operational. Local failures retain a separate non-cancellation
error leaf, so standing/main cancellation filters cannot discard their origin even when the original
cause is `context.Canceled`; public error text stays sanitized and structured causes remain available.
A committed unresolved owner may therefore keep
the CPU service alive without treating the upload as complete, granting replay, probing an unknown
upload, releasing its ownership or asserting a network root cause. Unmarked EOF and arbitrary
`Do`/`net.Error` wrappers do not acquire that qualified EOF origin.

The normal command constructs its CPU client through `kaggle.NewCPUHTTPClient`, which privately
owns a fresh standard transport and internally parsed PEM roots. Its TLS1.3, HTTP1/empty-ALPN,
no-proxy/no-custom-dial profile and configured positive client timeout are unchanged. The mutable
transport/TLS configuration and alternate-protocol registration are not exposed. General explicit
`CPUHTTPConfig.Client` implementations keep the conservative policy; replacing or decorating the
actual RoundTripper loses construction qualification even if it returns a buried private origin.
Only this constructed standard transport can attach a private intermediate operation origin to
an actual PUT `RoundTrip` failure with no response, exact helper-owned body binding and a live,
untraced request context. That intermediate origin is not globally operational.

The PUT helper separately qualifies a non-EOF operation origin only for a nonempty artifact whose
entire authorized source was consumed cleanly, its exact fresh body/ContentLength binding with
no caller GetBody/Cancel/auth/jar/redirect callback, no returned response, live original context
and no inherited `httptrace.ClientTrace`. It joins body reads and closes the owned file before
promoting only the isolated original transport-error branch. Independent file/response-close,
source, checkpoint, metadata, rejected/stale proposal, SQL, Commit and unknown outer siblings
remain fatal. Zero-byte inputs acquire no new untyped-transport qualification; existing EOF and
cancellation policy is unchanged. Inherited tracing is preserved, not stripped, and arbitrary
caller cancellation causes are not relabeled. A timed standard client may add its own internal
Cancel/deadline context; its cleanup cancellation is not cancellation of the original bound context.

This is a deliberately qualified **operation-origin uncertainty** contract, not a leaf whitelist,
network-root-cause attribution, assertion of delivery/commit or claim that remote protocol errors
are transient. A positively accepted and committed managed finish is still required for the service
to continue. The original incomplete checkpoint, held ownership/resources, attempts, clocks and
source pins remain unchanged; a later claim makes no Start/PUT/Create/probe. No global service
error catch, new operating/degraded mode, watchdog or lifecycle policy is introduced.
Read-only dataset metadata/status and exact-version file-page helpers preserve optional identity,
privacy and version presence plus raw status without turning omissions/defaults into observations.
Input Start/Create and read-only inspection HTTP response decoding uses the existing remote-read
origin: an empty/incomplete response with direct EOF/UnexpectedEOF is operational, including on
HTTP200. Actual response-body read errors retain their structured causes; an unknown joined read
cause is not made operational by the marker. Semantic JSON, size/identity checks and independent
local, response-close, checkpoint and metadata failures retain their existing classification. Only
the remote decode is marked, not subsequent decoding of retained local JSON bytes. A lost Start
reply still permits no replay/probe; a lost Create reply still permits only the original qualified
readiness recovery, without fabricating its acknowledgment.
The inspection helpers fetch one bounded page/request, retain independent response-close failures and never infer
READY, follow cursors automatically or select a file version from current/latest metadata. The operator/service configuration selects exactly one supplied-input or automatic-input mode.
Automatic mode supplies only static dataset identity and approved upload origins; its agent comes
from the existing bootstrap identity. Dynamic upload state/callbacks are never request/config data. A service entry can instead name one
explicit preapproved planning request, using existing planning approval limits and absolute bounds.
A bounded set of repeated service files is frozen before any caller starts; each independently
resolves that same request through existing selection/request replay, reloads current owner state
and enters the ordinary fixed-owner service. Hard setup/identity errors cannot masquerade as
capacity waits. Actual unissued expiry idles only that entry; issued replay never renews cutoffs.
All callers join before transport/controller close. This adds no scheduler, planning ledger,
account discovery, generated request windows or external-slot reuse.

An explicit Go-library `InputStaging` configuration now composes these helpers with the existing
managed owner. The controller overwrites dynamic manifest/checkpoint/persistence/file callbacks
with original catalog authority, prevents source preparation during staging (even if an input
identity is already known), and pins source only on the later ready/staged claim before submission.
Supplied-input behavior remains separate; switching mode or changing original agent/dataset
bindings is rejected. Pending staging errors cannot mask independent persistence/cleanup failures.

An automatic-input provider snapshot is single-use: another `Stage` on that instance fails closed.
Each managed claim constructs a fresh provider from its protected current checkpoint; a stale
snapshot or an idempotent checkpoint write is not permission to repeat an external effect.
Automatic staging checkpoints intent before each new blob/create effect and handles before byte
transfer. Only a handle created in the current owned call is sent once; a previous started or known
incomplete upload remains unresolved without probes or qualified resume. An unacknowledged create
intent is never repeated. If its original validated checkpoint proves every upload completed before
that intent, a fresh staging step may instead perform existing read-only inspection of the original
namespace. Exact private-v1 metadata/history/status and complete versioned file-name/size inventory
must all pass before the normal fenced stage finish persists Ready/Input and advances the phase.
The create ACK remains false; this is observed input availability, not a claim about the unknown
Create effect. Unknown/incomplete uploads never acquire this observation path. A mere Input hint
without successful stage readiness cannot authorize source preparation. The protected post-stage
binder retains original owner/bundle/manifest/dataset/operation checks and accepts the persisted
readiness without inventing an ACK or converting automatic input to supplied mode.

Positive acknowledgments do not manufacture privacy, version or readiness. Original context and
execution cutoffs guard new effects; read-only inspection does not renew issued rights. Metadata
readiness does not prove remote bytes: the unchanged notebook bootstrap verifies all declared
mounted artifacts as regular files with exact size and SHA256 before any numerical executable runs.

Dataset-create acknowledgment accepts the exact legacy `owner/slug` reference with absent or exact
canonical URL, or the observed exact `/datasets/owner/slug` reference paired with the required exact
`https://www.kaggle.com/datasets/owner/slug` URL. Empty, foreign, URL-only and variant references do
not acknowledge creation. Nonempty error/invalid-tag fields still reject; an opaque `Ok` status
is not readiness. A valid acknowledgment survives an independent response-close failure, while
that failure remains an error.

Readiness separately requires explicit positive dataset ID, exact owner/reference, private=true,
current version 1, a unique version-1 history entry with exact string `Ready`, the separate status
RPC's exact raw `"READY"`, and the exact complete paged relative-path/known-size manifest inventory.
Case folding and absent/default values are not positive evidence. These predicates now have real
example-path evidence as well as local HTTPS tests. No ZIP fallback, unknown-session replacement,
latest-version selection or automatic upload resume is introduced. Required finite-session turnover is a separate managed-lifecycle contract, not an input retry mechanism.

Operators can read an existing safe `ManagedSession` through authenticated operator-only
`GET /v1/managed-sessions/{id}` or `hermes managed-status ID`. It is a bounded metadata read, not
a list/latest lookup, provider probe, state repair or payload access. Private upload checkpoints
and capabilities remain excluded. The CLI requires strict JSON and the exact requested identity
before writing output. Use application status to establish numerical acceptance; a held slot or
nonterminal external session is reported independently.

`request-download OWNER_ID DESTINATION_DIR ACTION_FILE` creates or preserves a bounded operator-local advisory action from original verified execution/bundle/source and final-ACK metadata only. It contains a plain unsigned notebook-page URL, exact version, private local destination and human resolution state; unknown output inventory stays unknown. Full final ACKs suppress the action. Stable locking, strict private-file validation and atomic replacement preserve concurrent/other actions. It grants no provider execution, result acceptance, member release or retry authority. Human `downloaded`/`resolved` markers do not bypass ordinary finite import, integrity checks or validation. The command itself introduces no automatic trigger or server task ledger. The S12 service projection below adds an explicit clean-429 notification rule.

#### Explicit original-version output archive retrieval

`download-output ACTION_FILE ACTION_ID LIMITS.json` is an explicit companion to the advisory
request, not an automatic collector/importer. It revalidates the original owner, sealed envelope,
prepared-source digest and private execution reference. Operator-mTLS `POST
/v1/managed-sessions/{id}/output-archive` proves the original pinned source/input/profile/submission
binding and takes its saved-root-relative publication prefix without re-rendering or setup. The
existing startup-frozen read-only CPU client supplies authentication and approved origins. A
separate CPU archive operation requires the exact retained `KnownExecution`, sends its numeric
version with **no filePath**, and reuses the authenticated API followed by one unauthenticated,
cookie-free, no-follow approved HTTPS download. The unsigned notebook-page URL is not retrieval
identity. No provider claim, observation/collection advancement or execution mutation occurs.

Explicit whole-archive entity-byte, expanded-byte, all-logical-entry and transfer-time budgets are
required; per-file artifact/output bounds do not imply aggregate allowance. Identity HTTP encoding
keeps archive entity bytes distinct from decompression. Existing frozen provider transport bounds
still apply. The proxy uses joined root transfer ownership and a completion trailer emitted only
after actual EOF and clean independent Close; an apparently parseable prefix is insufficient.

A fresh private operator stage retains the unmodified original archive. Content-detected single-disk
ZIP (Store/Deflate, base ZIP64), TAR and single-member gzip TAR use bounded standard decoders;
unsupported formats/features fail rather than trigger another route. ZIP central inventory is
bounded before standard-reader allocation, with local/data/descriptor-region checks and full-member
CRC/size consumption. TAR requires both terminal zero blocks and aligned zero tail; gzip requires
its checksum/footer and raw EOF. Total decoded TAR framing/extension bytes also consume the expanded
budget. All logical entries, including ignored working files, are checked for unsafe paths, links,
unsupported types, sparse/encrypted forms, duplicates, parent/type/case collisions and resource
bounds before selection. Only the exact original publication prefix is emitted, using exclusive
regular-file creation; no path cleanup, wrapper guessing, archive permissions or link restoration.

Selected names are limited to original `bundle.json`, canonical candidates/finals/blobs and genuine
`pending/<digest>` plus the empty publication lock. Blob contents must match their filenames; the
bundle envelope must equal the original. Pending bytes are never promoted, and the lock proves no
quiescence. **Archive `ack.json` is rejected**: only ordinary finite-import may obtain/write trusted
controller ACKs. Canonical metadata/payload bytes are preserved, not reconstructed. Only whole-archive
success publishes an import-ready directory; failure retains private partial staging and emits no
completed path. Completed destinations are never overwritten. The operator separately invokes
ordinary finite-import/validation/ACK handling; no advisory marker, acceptance, final, ownership,
attempt allowance or external accounting is changed by retrieval. This source/synthetic contract is
not private-provider availability, live snapshot/layout, throughput or installed/live qualification.

#### Advisory exact-owned Kaggle logs

An explicit operator request may observe logs for an already verified exact private CPU
execution through its existing frozen service transport. Log access uses the original sealed
owner/bundle/source/input metadata and exact notebook version, not candidate hints or latest
lookup. It does not reread payloads, discover credentials, enter effect-capable setup, or
introduce a provider registry. Ordinary joined transfer admission bounds the read; only its
temporary accounting changes. Managed phase/slot/cursor, results, execution rights and scientific
acceptance remain untouched.

Live SSE and persisted JSON logs share bounded parsing and explicit operator-facing log/end/error
records. An end marker or EOF is not notebook exit; limit termination is not complete history.
Keep raw/encoded record and total-byte limits, caller/controller cancellation, response-close
provenance and bounded observation/write deadlines. Ordinary CLI interrupt behavior remains
unchanged; arbitrary stdout pipes are not hard-bounded by the network timeout. The on-demand
command adds no reconnect, deduplication or durable log cursor/archive. Automatic observations
into the controller log follow [unified job observability](#unified-job-observability), including
its bounded in-memory prefix suppression and explicit gaps/replays; no numerical progress API
is required. Repeated on-demand observations can replay records. Provider errors are safe static
status/protocol facts, while the intentionally exposed notebook log text is private operator
content that may contain application secrets. See the [operator command and fixed limits](kaggle.md#bounded-exact-owned-kaggle-logs).

**Managed Kaggle execution is the normal first-release path.** The controller's platform adapter stages permitted inputs/runtime, submits private notebook sessions, tracks exact external versions and progress, collects available outputs and routes each member through ordinary publication/validation. Operators approve resource policy and budgets upfront; individual routine submissions and collections do not require manual intervention. A study/application supplies numerical runtimes and validators; the platform adapter does not import Perry scientific logic.

Separate concurrent session capacity from concurrent package processes within each session. A finite session may group several eligible independent assignments under one durable session owner; persist the owner and membership before staging/submission. Count one session slot per notebook, reserve its members, and collect shared output once before routing member results. Do not cross unresolved application dependency barriers or wait indefinitely to fill a session. Configured capacity is not a permanent account entitlement or a guarantee that a workload fits. Session/process limits are deployment policy, not historical probe counts.

Use unique session-scoped input staging and preserve exact runtime/input identities. Credentials remain on the submitting host; stage only authorized inputs and keep inputs, notebooks and outputs private. Preserve original deadlines across recovery. Reconcile ambiguous submission responses instead of blindly resubmitting; rate-limit-aware collection retains already downloaded valid files, including when the command subsequently reports HTTP429. Pending collection or one failed member must not stop unrelated eligible work. No live remote refill or immediate cancellation capability is assumed. Successive finite-session turnover is required but not yet qualified by the current implementation. It must stop new unit grants early enough to flush/save outputs before the hard platform limit, retain recoverable output and schedule only eligible remaining work under available approved execution capacity. Collection-pending or uncertain work is never automatically reissued merely because a provider slot became free. Reuse compatible persisted preparation through supported saved outputs and next-session inputs; container-local files alone are not durable recovery. Do not assume immediate replacement capacity. Session rollover and successor graphs retain the logical workflow's cumulative history and any actual configured allowance rather than minting fresh budgets.

Explicit CLI export/import remains available for manual finite exchange and recovery. A staged export or managed session with unknown submission remains reserved, not automatically released. Import accepts partial per-unit evidence through the ordinary publication/validation path without requiring an all-or-nothing session envelope. Reimport is idempotent.

Offline timeout alone does not prove session quiescence or that all retrievable outputs were collected. Reassignment waits for exact-session terminal evidence plus result reconciliation, or explicit operator resolution of missing evidence. Bundle deadlines bound compliant execution, but cannot prove a crashed agent's child tree stopped on an unqualified platform. A canceled-before-submission export can be released only with confirmation it was not dispatched.

Integration references: Perry's [Kaggle operating procedure](../../perry/root/docs/kaggle-operating-procedure.md) and [capacity-upgrade design](../../perry/root/docs/kaggle-capacity-upgrade-design.md). These optional sibling-project references inform the adapter; Hermes's runtime startup, application compatibility, termination and collection must be verified against its own implementation. The adapter does not manage account provisioning or silently raise resource policy.

## 13. Efficient control, reporting and security

- Separate bounded metadata handling from artifact transfer, preparation and validators. Database write transactions contain no blob hashing, solver call, network operation or application validation.
- Service worker reports/drain/collection between bounded scheduling batches. Queue scans are indexed and paginated; one large package cannot monopolize the controller. Use separate bounded concurrency for transfer and validation, with backpressure visible to operators.
- Fetch immutable manifests by digest and reuse verified identities. Never hash a package per result record/status check. Reconciliation inventories contain compact references/deltas, not historical payload replay.
- Report separate timings for queueing, staging, preparation, compute, local publication, transfer, validation and controller recovery. Show last worker report, current unit, last published result, accepted count, uncertainty and blocked reason. A live source or reserved slot is not useful-progress evidence.
- Status reads are metadata-only. Detailed logs are bounded operational output, not a second event-sourced authority or a requirement to build a monitoring platform.
- Application producers and continuation must preserve the same boundary: expose atomic immutable units and retain accepted identities, rather than wrap a whole legacy resume driver, reconstruct completed contexts, scan historical output trees or rehash accepted payloads to decide what to submit. Actual dependency bytes are read when computation needs them at the ordinary verified boundary, not during routine scheduling/restart/status.
- Unit/notebook failure is not a study-level stop. Automatically reschedule work with an approved recovery path, retaining accepted results and using sufficient/exclusive resources when qualified evidence requires it. Temporary capacity, backoff, collection and uncertain ownership are waits. Explain exhausted/rejected/missing-input blockers at their exact unit/dependency scope while independent eligible work continues. Study-level stop remains application policy or an explicit operator control; missing output never fabricates a scientific unavailable value.
- Scheduling inspection/repair uses normal authenticated bounded idempotent operations, not SQL edits, new roots or cleared ownership. Explicit operator retry grants preserve original unit/spec identity, history and existing accepted results; future operational resource floors may only select within actual approvals. No generic clear action can remove live/uncertain ownership, overwrite a domain rejection/acceptance, refund executed attempts or renew an old execution's bounds.
- Pin allowed executable/runtime references; reject path traversal, undeclared files and excessive manifests/uploads. Limit result/log/spool sizes. Enforce artifact access/location permissions before transfer; no implicit market-data replication.
- Use authenticated transport on the LAN. Do not build an arbitrary remote shell or expose artifact paths as authorization. Credential provisioning/rotation and service permissions require deployment documentation before networking is released.

## 14. Repository and implementation boundaries

One Go module separates the operator, controller and agent entrypoints from their owning packages. The [development guide](development.md#repository-map) maps the full source/test layout. Core ownership boundaries are:

```text
cmd/hermes/                 operator CLI
cmd/hermes-controller/      controller service
cmd/hermes-agent/           connected and finite agent modes
internal/contracts/        versioned metadata and executable protocol
internal/controller/       transactions, scheduling, reconciliation, operations
internal/controllerhttp/   inbound authentication, routing, decoding, response IO
internal/controllerclient/ shared outbound HTTPS/mTLS client
internal/agent/            journal, start gate, spool, execution loop
internal/artifacts/        immutable publication and streaming transfer
internal/platform/         qualified process-tree/resource backends
```

Keep SQL/storage code close to controller/agent operations; do not invent repository abstractions for hypothetical alternate databases. The implemented agent-backed finite path reuses agent execution and manifests, not an independent runner. The selected agent-backed path and its compatibility limits are described in §12. Application adapters/runtimes live outside Hermes. Perry integration should implement these contracts explicitly, not move its controller wholesale.

### Inbound HTTP transport

`internal/controllerhttp` depends on the concrete `*controller.Controller`; the controller never
imports its transport. HTTP cannot reach controller-private SQL, storage roots, replay callbacks
or owner/source-binding machinery. There is one authority, not a backend interface or another
service/store. Only inbound transport moved; outbound provider/cancellation IO stays with its owner.

Composition uses package functions `controllerhttp.Handler(c)`,
`HandlerWithWorkflows(c, approval)` and `HandlerWithApprovals(c, workflow, cpu, source...)`.
The plain mode does not install workflow routes. Workflow-enabled modes with nil adapter approval
still expose status/control but refuse registration. Nil CPU approval disables fresh planning, not
existing finite read/import. CPU planning limits are copied at construction; more than one optional
managed-log source is a programming error. The old controller handler methods are not forwarding
compatibility APIs. Approval loading, TLS/listener/server settings, service loops, shutdown order and
controller Close stay in the command composition root.

Transport retains route matching/order, verified certificate roles, worker admission and body
identity, bounded decoding, status/safe wording, headers, response encoding and streaming IO.
Operations retain domain validation, original replay principals/bytes, transactions and lifecycle
ownership. Authentication is not delegated to trusted in-process operations. No router replacement,
new protocol/policy, payload scan or performance claim is part of this package boundary.

### Shared controller client

`internal/controllerclient` owns the shared concrete HTTPS/mTLS client used by agents, commands
and integration fixtures. Metadata calls retain TLS 1.3, the ten-second client timeout, strict
bounded decoding, HTTP-200-only success and operation-specific explicit ACK validation for a nil
destination. With a nonnil destination, callers own semantic/identity validation. `ErrProtocol`
has one identity in this package. `ResponseCloseError` preserves independent response-Close origin
and its exact cause through wrapping/joins, with safe static wording; agent mutation retries
refuse that marker before considering any retryable sibling error.

Raw streaming callers retain the public `URL`/`HTTP` fields and their own read, cancellation and
Close policies; they do not route streams through metadata decoding. Agent execution helpers and
`agent.ID` remain with their existing owner, and commands still use controller-owned response
types. This boundary does not remove every agent/controller import or claim a size/latency gain.

### Controller operation boundaries

Controller operations own metadata validation, transaction/replay composition and commit. Inbound
HTTP retains authentication, role and certificate/body identity checks, bounded decoding and
response IO. Trusted in-process operations are not authentication APIs; callers must establish
that authority before invoking them. SQL and transaction-taking helpers remain controller-private.

`Controller.Submit` uses the fixed `operator` replay namespace. `Controller.Receive` derives
`worker:<worker_id>` from the receipt and binds fresh receipts to the original worker, session
and assignment. Both return the original stored JSON outcome bytes without decoding/re-encoding.
Exact replays precede fresh validation and commit no new mutation; changed bodies with an existing
request ID remain conflicts. Submission, receipt effects and their replay outcomes retain the
existing single-transaction commit boundary. Resource-policy reads/updates similarly use their
existing explicit operations; no generic service or transaction-executor interface is introduced.

| Other inbound operation | Replay/transaction ownership |
|---|---|
| `RegisterWorker`, `Poll` | Original request-derived worker namespace, unchanged historical registration replay and atomic assignment/member/owner/attempt/resource/spool issuance. Empty polls remain nonpersistent reads, so the same request can obtain work later. |
| `ReportCandidate`, `ReportFinal`, `ReportResourceStop` | Original worker namespace, raw ACK/final/resource evidence and accounting committed with the stored outcome. Receipt/raw publication is not validation/acceptance; original retry, refund and every-member redundant-drain policy remain unchanged. |
| `RequestControl`, `ResolveLostSpool` | Fixed operator namespace and existing control/reconciliation transaction. |
| `AcknowledgeControl`, `Reconcile` | Original worker namespace, unchanged revision, binding and durable accounting semantics. |
| `PollControl` | Original-assignment-bound read with rollback, no replay outcome or authority mutation. |
| `WorkerBudget` | Read-only transaction over the original native registration/reservation; lookup failures retain their exact cause inside `WorkerBudgetLookupError`. HTTP maps that stage to safe 403, independently of cause; transaction begin/commit failures remain safe 503. |

Artifact transport checks a worker's original assignment owner through `CheckArtifactAssignment`
before method dispatch or upload-size parsing. `OpenArtifactDownload` then owns GET-only assigned
preparation/input scope, transfer admission and content acquisition. A nonempty assignment passed
to it must already be authorized for the authenticated worker; empty assignment is trusted operator
access. PUT keeps its independent publication/admission/output-accounting checks: a new output digest
need not be an assigned input. Operator access is unchanged.

An admitted `ArtifactDownload` provides seekable/closable content, name, modification time and
transfer cancellation context, not a database or store root. HTTP owns response/range IO and its
interruption callback; after IO it closes content, stops that callback, then calls the separate
idempotent `Release`. The operation cleans partial acquisition before returning no handle. Content
Close does not release admission; Release does not close content or promise durable metadata cleanup.
Existing failed-cleanup logging and retained charges remain authoritative, without rewriting an
already streamed response or retrying release through the new handle.

`RecordJobLogs` binds validated native batches to the original assignment, rolls back its read
transaction, then emits observation-only logs. Late/repeated batches stay allowed; no logging store,
mutation replay, result acceptance or execution authority is added. HTTP retains validation and
certificate/body checks; binding failures and transaction-acquisition failures keep distinct safe
403/503 responses and original causes.

Server-local projections remain narrow operations, not new authority. `WorkerAllowed` observes the
controller's configured allowlist; `WorkflowStatusForServer` projects adapter availability without
persisting a waiting reason or altering stored registration/control outcomes. `ManagedMemoryStatus`
loads one owner, then projects that owner. `ManagedMemoryStatusError` preserves the exact cause and
whether owner loading or memory projection failed: HTTP maps missing owner to safe 404, other owner
failures to safe session-metadata 500, and every projection failure (including a missing dependency's
`sql.ErrNoRows`) to safe memory-metadata 500. Optional diagnostic absence is still successful
`not_collected`, not a missing-owner/dependency error.

`LifetimeCanceled` exposes only the existing controller lifetime's cancellation observation for
streaming grace decisions, not the earlier admission-closing flag or a new shutdown owner.
`ManagedLogOnlyDeadline` remains the single controller-owned error-origin classifier shared with
the background observer; independent Close/protocol failures and mixed cancellation never become
a normal observation timeout. Controller Close still cancels and joins admitted transfers before
releasing state-root authority.

`ReadManagedLogs` owns original managed-owner validation, an exact execution snapshot and detached
source-callback metadata before reading the concrete provider. Its owner/source/pre-source-cancel
failure stages remain distinct; provider read/callback errors are returned with their original
identity and error tree. `OpenManagedOutputArchive` similarly owns original action/source binding
and provider opening, returning only content plus the original publication prefix/diagnostic version.
Its binding/source/download failures preserve safe route mappings and exact causes. Neither operation
admits a new execution, mutates the owner, owns HTTP response IO or adds a transfer authority. HTTP
retains transfer admission, interruption, bounded framing, Close and completion-trailer/abort rules.

### Optional implementation reuse

Third-party reuse is optional, not an architectural dependency or delivery milestone. Evaluate a concrete mechanism against Hermes's contracts and licensing before incorporating source/tests; do not import another engine or add an abstraction solely to preserve a reuse option. The [historical Dagu assessment](distributed-execution-discovery.md#12-literal-source-extraction-from-dagu-v2270) records the evaluated mechanisms and GPL-3.0-or-later obligations.

### Agent host and build contract

An agent is a **native executable compiled for a specific OS and CPU architecture**, not portable VM bytecode. Its binary includes the Go runtime; the target host does not need Go, `just` or a compiler installed. A Linux executable is not a macOS/Windows executable, and `amd64` is not `arm64`. Application runtimes and native libraries have their own independent compatibility requirements.

#### Host inventory: what the operator retrieves and specifies

Collect this information **inside the environment that will actually run the agent**, not just from the physical machine's marketing specifications. Keep observed properties separate from operator-approved limits. A deployment must provide all required fields below; GPU-specific fields may explicitly be `none`, and an unverified capability must be `unknown`, not assumed available.

Resource observation is separate from execution qualification. A known Linux cgroup-v2 capacity observation does not admit a Linux controller or connected worker: controller startup is explicitly restricted to Darwin and connected registration keeps its approved observation-source boundary. Registered-host finite exchange retains its native target gates. The separate fixed-profile Kaggle CPU path requires an explicit sealed profile plus independent local profile/runtime approval; known provisioned capacity is not a fabricated registration or a claim of completed Linux/Kaggle runtime qualification. Unknown effective ancestor/container limits fail closed rather than falling back to physical host capacity. Supplied parsing fixtures and cross-compilation cannot establish target execution, process containment or hard enforcement.

| Data to retrieve | Required operator specification / contract use |
|---|---|
| OS family, release/build and kernel version; Linux distribution if applicable | `goos` (`linux`, `darwin` or `windows`), exact OS/version and environment (`native`, `wsl2`, `container`, `vm` or `notebook`). WSL2 is a Linux target, not a Windows target. A notebook/container uses its guest kernel/architecture; its quotas and lifetime may differ from the host. |
| Native execution architecture and any translation/emulation; CPU model | `goarch` (`amd64` or `arm64`) and ISA baseline. First design baseline: `GOAMD64=v1` or `GOARM64=v8.0`; no implicit Rosetta/x64 emulation or higher ISA optimization. Other architectures require an explicit contract extension. |
| Effective CPU availability and memory limits inside this environment | Observed logical CPUs and RAM/cgroup/container ceiling, plus approved CPU/thread and RAM budgets. Do not equate physical totals with assignable resources. |
| Writable storage, free space and persistence across process/session loss | Absolute spool/cache location, approved byte budget and retention/failure domain. Notebook scratch is not durable handback. |
| Available process-tree containment, resource enforcement and service-account privileges | Selected qualified backend and actual enforcement capabilities. Record which limits are hard versus sampled, and reject profiles requiring unavailable enforcement. Compilation is not backend admission. |
| GPU inventory, if used: device IDs, model, VRAM, driver/runtime versions and guest visibility | Permitted devices and VRAM budgets; application runtime compatibility remains application-owned. A CUDA installation is not an agent compilation target. |
| Network access, trust material, clock synchronization and platform lifetime constraints | Connected controller address/identity and credential locations, or explicit offline mode; allowed data/staging locations, finite execution bounds and clock assumptions. Do not put private keys or tokens in the inventory. |

Identify hosts with an operator-chosen stable `host_id`; bind it to the provisioned worker identity. Inventory is configuration/admission data, not permission to access a machine automatically. CPU model/OS descriptions explain the environment; `goos`, `goarch` and the baseline select the binary. On startup the agent reports its compiled target, version, protocol version and observed capabilities; the controller reconciles these with approved inventory before issuing work. Mismatch or unknown required capability blocks admission with a specific reason, not fallback execution. Refresh admission after an environment/resource change.

Minimum target-identification commands for the operator to run on the intended host/environment:

```sh
# Linux/macOS, inside the intended guest/container/WSL environment if applicable:
uname -s
uname -m
uname -r
```

```powershell
# Native Windows (not a WSL shell):
[System.Runtime.InteropServices.RuntimeInformation]::OSDescription
[System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture
```

Map Linux → `linux`, Darwin → `darwin`, Windows → `windows`; map `x86_64`/`AMD64`/`X64` → `amd64`, and `aarch64`/`arm64`/`Arm64` → `arm64`. Under translation, shell/process architecture can differ from native architecture: confirm native execution before selecting a build; do not silently treat a translated shell as host admission. These commands identify the target, **not** the remaining resource/enforcement inventory. On Linux retrieve distribution information from `/etc/os-release` and effective cgroup/container limits; on Windows/macOS retrieve OS/resource/device details from their system facilities. Go need not be installed to collect the inventory.

#### Service lifecycle and packaging

Persistent-host agents use the host's service manager. Installation/bootstrap is explicitly operator-invoked; the host supervises the agent, and the controller manages assignments and reconciliation. Loss of contact is not permission for the controller to install or restart a remote service. Configure automatic service restart for ordinary process failures; recovery still reconciles owned application processes before restarting unfinished computation. An intentional service stop stays stopped, and restarting a service never clears persisted run/worker drain or pause controls or resumes an explicitly stopped application workflow. **Optional nice-to-have:** prevent macOS idle sleep while the coordinator has an active run or an agent is executing issued work, and release that request when no longer needed. Automatic sleep prevention is not a first-release requirement and does not promise recovery from deliberate sleep, shutdown or host loss.

The macOS packaging target is the privileged `system` launchd domain, running each service as an
explicitly configured existing account via `UserName`; a GUI-login agent alone does not meet startup
independent of interactive login. Controller and agent have distinct service identities. Persistent
intentional stop must disable the exact service and remove its registration (`disable` then `bootout`),
not merely signal it or use `launchctl stop`, which may permit immediate restart. Starting it again
requires explicit enable/registration. This selects packaging semantics; scripts and target-host evidence
are still required before qualification. Launchd's default cleanup of the job's process group is not
proof that descendants in other groups have been contained.

Each supported `just build-agent <goos> <goarch>` output is a deployment directory containing the target executable and its deployment assets. Current package targets are Darwin/amd64 and Darwin/arm64; their macOS service assets use `launchd`. Linux finite/Kaggle execution currently uses the separately compiled agent and generated notebook bootstrap, not a persistent Linux service or a qualified Linux deployment package.

- Persistent `darwin` packages include `install.sh` and `uninstall.sh`. Any future persistent Linux target must likewise provide these scripts and qualify its service manager. A future native Windows service target must provide `install.ps1`/`uninstall.ps1` and a service-compatible agent for Service Control Manager. WSL is a Linux deployment, not a Windows service deployment.
- Scripts run on the target host, require no Go/compiler/`just`, and document required privileges, configuration and installed locations. Package the scripts/templates alongside the binary; do not require the source checkout on the target.
- Install and uninstall tolerate repetition safely. Installation must not start duplicate agents or silently discard existing identity, assignments or results.
- Uninstall stops the agent and confirms its owned application processes are stopped, unregisters startup/restart behavior, and removes installed binaries and credentials. Preserve unpublished results and recovery state unless the operator explicitly requests a purge. Report failure or incomplete cleanup honestly; do not claim success if processes remain or ownership is uncertain. Uninstallation does not itself authorize the controller to reassign unresolved work.
- Kaggle finite execution does not install a persistent host service: its notebook entrypoint stages and launches the finite agent. Host-service scripts are not used in that mode; no cross-session persistence is inferred.

Keep platform deployment assets under `deploy/agent/<goos>/`; the build copies those files into its target output directory. Persistent service assets include install/uninstall scripts and any templates; finite Linux assets include notebook startup support, not service registration. Packaging alone does not certify service behavior or process-tree containment. Persistent-host admission includes repeated install/uninstall, service startup independent of interactive login, preservation of recovery/results, and verification that uninstall leaves no running owned processes or registered service. Finite-target admission exercises startup, execution bounds and recoverable output without installing a service.

#### Explicit cross-compilation recipe

The implemented **`just build-agent <goos> <goarch>`** requires both arguments, including for a local package, so the build machine's architecture cannot accidentally choose the target. Only `darwin/amd64` and `darwin/arm64` are currently accepted; other package targets fail. Development compile-only Linux and Darwin/arm64 checks are documented in [development.md](development.md), and the actual recipes live in `Justfile`. Compilation is not platform admission.

Keep the agent dependency graph buildable with `CGO_ENABLED=0`; use Go/OS-specific backend code rather than introducing a C toolchain requirement into this recipe. This restriction is for the infrastructure agent, not application kernels or the controller's eventual SQLite driver. A dependency requiring cgo would require an explicit revision of this build contract, including target toolchain/ABI requirements.

The project pins Go 1.25.5 and cgo-disabled infrastructure builds. Current ISA settings are
`GOAMD64=v1` and `GOARM64=v8.0`. Recipes use the build machine's toolchain without running
foreign programs; they do not prove destination compatibility or require a compiler/`just` on
agent hosts. Persistent Windows and other unimplemented targets remain deferred, not implicit
package-builder promises. Preserve operationally needed packages and issued artifact identities;
unused local package/check/trial exports may be retired within an explicit operator-approved scope
without retaining duplicate binaries as historical evidence. Source changes and development
compilation do not update retained packages or qualify their replacements.

Deploy the selected executable using the existing artifact identity/transport mechanism; do not invent a second binary registry. The release identifies its source/version, target and ISA baseline, Go toolchain version and executable digest. Confirm the agent starts on the actual target and reports the expected platform/protocol before admitting it; then qualify process-tree/resource behavior separately. Matching OS/architecture is necessary, not sufficient. Application Python/C++/CUDA dependencies are neither supplied nor certified by compiling the agent.

## 15. Verification contracts

The operator-run bounded `darwin/amd64` installed-service trial passes on the current Mac:
controller crash/restart with retained agent work, bounded native leaf-validator cleanup,
persistent stop/start preserving pause, busy-root refusal and verified uninstall/reinstall without
accepted-prefix replay. This is not agent-crash/uncertain-journal, reboot/login, other-host/LAN,
arm64 execution, arbitrary descendant or hard-quota qualification. `deployment.md` owns the current
native lifecycle evidence boundary; discovery §22 records the trial observations.

Use application-neutral synthetic work. The [implementation plan](implementation-plan.md) owns sequencing, task acceptance and review assignments; the behaviors below define what the implementation must establish, not automatic deployment permission or per-job approval states.

| Behavior | Evidence required |
|---|---|
| Durable contracts | Crash injection at blob/transaction/ack boundaries; same-ID retry is idempotent; incompatible same-unit specs and conflicting outputs are visible. |
| Independent execution (R3/R4) | Kill controller during active units; workers retain process/unit identities, complete issued work and spool results; restart/reconcile without restarting those computations or scanning accepted payloads. |
| Ownership (R6) | Lose assignment reply/ack, delay controls, disconnect agent and restart it with a surviving child. No reassignment until ownership is resolved; uncertainty remains explicit. |
| Unit acceptance (R1) | Multi-unit package interrupted after publication; validate retained units and repackage only missing ones. Reject malformed/invalid candidates without false completion. |
| Unattended application continuation | A supplied-input staged fixture selects an authorized later graph or prescribed stop from accepted decision outputs without Pi/LLM/manual forwarding. Restart before/after successor submission: reconcile one idempotent successor, reuse earlier acceptances/preparation, preserve logical workflow history and any actual cumulative budget, and honor explicit stop without a review timer. |
| Drain/policy (R2/R5) | Drain one of two busy workers, then the run. Confirm start-grant barrier, deadline enforcement, retained outputs/remainder and unaffected other worker. Change future profiles without mutating issued ones. |
| Resource/platform (R7/R10) | Build each claimed agent target through `just build-agent <goos> <goarch>`; start it on the inventoried target, verify its platform/protocol report and reject mismatched/unknown required capabilities. Exercise each claimed process-tree backend, aggregate budgets, native thread limits, disk-full and required hard-enforcement rejection. GPU/native Windows/Kaggle each need their own evidence; cross-compilation alone is not admission. |
| Finite exchange (R8) | Run disconnected, interrupt before final envelope, import available units twice, recover missing remainder only after terminal reconciliation. No invented live drain capability. |
| Managed Kaggle execution | Exercise automatic staging/submission/tracking/collection, separate session/process caps, partial-session dispatch, one owner with multiple members, ambiguous submission recovery, controller restart, one collection with member routing, retained partial results and HTTP429 after files save. Preserve privacy, exact version identity and original deadlines. |
| Controller efficiency (R9) | Synthetic representative-size artifacts with many accepted units: count full-byte hashes during status/recovery/completion lookups (expected zero after boundary verification), measure control latency during transfers/validation and prove scheduling scans do not starve reports. |

## 16. Configuration and implementation decisions

The coordinator/implementers resolve routine engineering choices through the [implementation plan](implementation-plan.md), keeping the contracts above unchanged:

- Select/pin the Go toolchain, SQLite driver/build and local durability settings.
- Specify bounded wire/executable schemas, indexed queries and compatibility records alongside their first consumers.
- Implement native macOS containment accurately, and distinguish hard limits from sampled resource guards on every supported backend.
- Supply target inventory, approved budgets/profiles, finite assignment/session bounds and retry policy as deployment configuration. Do not infer current allocations from historical worker counts.
- Keep application units, prescribed initialization, validation, preparation compatibility and deterministic phase decisions application-owned. Reuse existing commands where they satisfy the contract.
- Define credential/service permissions and supported deployment procedures without turning ordinary scheduling/recovery into operator approval steps.

Escalate actual contract/scope changes, licensing consequences or unavailable required access; do not make optional reuse or routine implementation choices prerequisites for progress. No production run is a smoke-test fixture.

### Deferred follow-ups: dedicated execution and GPU

These are recorded follow-ups, not implemented capabilities or authorization to start work.
The operator's pre-deployment engineering review will determine which gaps must be closed
before deployment and which can remain explicitly deferred.

**Adaptive dedicated execution within a finite Kaggle session.** Known application-provided
memory requirements or thresholds should select dedicated execution upfront, avoiding a
predictable failure. Beyond that existing resource/exclusivity intent, the proposed local
runner behavior is to stop admitting competing package processes, wait for active processes
to finish, run a memory-heavy package alone and resume ordinary concurrency afterward.
Unrelated notebooks must remain free to run eligible work; dedicating one notebook does
not mean stopping the fleet. Dedicated execution cannot supply more RAM than that notebook
has. This proposal is independent of whether the local runner is the Go agent or notebook code.

Autonomously recognizing an unexpected resource shortfall and retrying the package alone
is an additional, currently unimplemented/unqualified Kaggle capability. It requires a
specified bounded retry policy and original controller authorization, positive exit of the
previous attempt, retained per-unit results and ownership, and unchanged unit meaning and
validation. Do not invent additional memory, attempts, deadlines or work while offline, or
use arbitrary OOM text as qualified resource evidence. The retry authority/evidence and
persistence details still need design; existing sealed batches do not implicitly grant them.
Qualification should include known-heavy work without an initial failure, normal/dedicated/
normal execution, partial results, failed-attempt reconciliation and insufficient whole-session
memory. This does not authorize access to the current Perry/WP05D study.

**GPU execution.** GPU remains outside the current first-release boundary and unimplemented/
unqualified as a Hermes execution path. Follow-up must address explicit device/VRAM budgets,
application/runtime compatibility and actual target execution/resource/recovery evidence;
compiling an agent or selecting a GPU notebook does not qualify the application. No account
quota, GPU availability or study compatibility is assumed. GPU work and adaptive dedicated
execution are distinct follow-ups, not dependencies automatically requiring a combined release.
