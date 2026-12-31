# Hermes architecture and behavioral contracts

Hermes separates execution, result delivery, and application acceptance. One controller owns scheduling metadata; independently supervised agents retain issued work; the application decides whether a result is valid.

This guide owns shared architecture and contracts. The [Kaggle adapter design](kaggle-adapter-design.md) owns provider lifecycle and recovery; [Reference](reference.md) owns supported inputs and outputs; [Application contracts](application-contracts.md) owns application records and executable protocols. The [project README](../README.md#capabilities-and-evidence) states tested coverage and limits. [Project history](archive/project-history.md) records earlier designs and significant trials.

Documentation and passing checks grant no deployment, provider, data-access, or application-execution authority.

## Contents

- [Architecture and scope](#1-design-in-one-paragraph)
- [Storage and authority](#4-durable-storage-and-authority)
- [Work, attempts, and continuation](#6-work-and-attempt-state)
- [Connected execution and scheduling](#7-connected-protocol-and-scheduling)
- [Publication and acceptance](#9-publication-validation-and-conflicts)
- [Recovery](#10-crash-disconnect-and-reconciliation)
- [Drain and clocks](#11-drain-deadlines-and-interruption)
- [Finite and managed execution](#12-finiteoffline-batches)
- [Internal boundaries and host contract](#14-repository-and-implementation-boundaries)
- [Verification and limits](#15-verification-contracts)

## 1. Design in one paragraph

Hermes uses a Go controller, Go worker agent, and Go CLI. One controller owns a local transactional metadata database and immutable artifact directory. Independently supervised agents own application processes and persist issued work/results locally. Agents pull bounded assignments, run an application-owned executable, publish results per application-defined unit, and reconnect without restarting computation when the controller disappears. Scheduling uses compact metadata, not input payloads. A finite agent runs the same assignment/result contracts without live controller connectivity. The controller schedules Kaggle alongside LAN resources through a platform adapter that stages, submits, tracks and collects finite notebook sessions. Explicit export/import remains available for manual exchange and recovery, not as the normal Kaggle operating path. The architecture has one controller host, connected LAN agents, and managed finite Kaggle execution—not a broker, general cloud management platform, or shared numerical runtime.

## 2. Scope, guarantees and limits

### Required invariants

1. A unit's scientific/business meaning and immutable inputs do not change when its package, host, resource profile or attempt changes.
2. An accepted unit has one canonical acceptance record referring to durable result bytes and a successful application-validation decision. Process exit or file receipt is insufficient.
3. No normal reassignment while a previous owner might still start or execute the unit. Disconnection, timeout and a stale heartbeat do not establish quiescence.
4. Worker computation does not depend on a controller process, interactive CLI or chat agent remaining alive. Work continues only within the finite assignment already issued.
5. Drain prevents future starts at an acknowledged boundary. Completion additionally requires process quiescence and an explicit result/remainder inventory.
6. Status, scheduling and recovery use verified identities and indexed records. They do not deserialize, hash or revalidate all accepted payloads.
7. Operational failures remain operational failures; Hermes never infers a scientific negative from missing work, memory exhaustion or a deadline.

### Supported boundary

- One native macOS coordinator host, with no Linux VM/container requirement. Supervise/restart its process automatically. Durable state survives controller process failure; issued remote work continues through coordinator outages, but new scheduling waits while its host is unavailable. Host/disk disaster recovery is manual, not automatic failover.
- Agents are trusted executors, not a sandbox for hostile applications. Workloads have no non-idempotent external side effects in the supported execution contract.
- Atomic units and domain validators are application-defined. No arbitrary optimizer checkpoint/resume or mutation of an executing unit's resource profile.
- Native macOS LAN agents and managed finite Kaggle CPU sessions. Schedule, stage, submit, track and collect Kaggle work within approved capacity/budgets; manual file exchange is a fallback, not the normal operating path. Connected agents and finite sessions share work/result semantics, not live connectivity.
- Windows/WSL and GPU execution are unsupported. Windows service requirements describe a future contract, not a current deliverable. Declare supported OS/process-control/resource capabilities from exercised behavior, not compilation alone.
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

**Application:** immutable unit definitions, compatible runtime artifacts, preparation/reuse within a package, calculation, domain result schema and validator. An application supplies fixed execution graphs and deterministic continuation logic for authorized later phases. Continuation runs unattended through the chosen orchestration mechanism, not a live Pi/LLM or manual forwarding step. Hermes does not import application modules, reconstruct research state, or choose scientific branches.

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

Connected agents use bounded nonblocking buffers and report gap counts when output is dropped. A log-delivery failure must not fail the application or block unit execution. Controller log retention owns observations; Hermes has no separate retained-log store or read API. Ordinary log-sink writes do not establish hard wall-clock filesystem/device containment.

Finite agents emit attributed stderr to their inherited stream. Kaggle retrieval, replay/gap bounds, and exact-version authorization belong in [adapter observability](kaggle-adapter-design.md#logs-and-output-archives). Logs from either path may contain application secrets; protect the combined log. See [Operations](operations.md#logs-and-progress) for emission and reading procedures.

## 4. Durable storage and authority

### Controller storage

Use SQLite on a supported local filesystem for small records and transactions; store large artifacts in a sibling immutable directory. Do not place the database on a network share. The module pins the pure-Go `modernc.org/sqlite` driver; `go.mod` records its version.

- Acquire an OS-held exclusive controller lock for the state root before opening service authority. Hold it for the process lifetime. A second controller fails closed. All metadata writers, including CLI operations, go through that authority.
- Use durable transactions, foreign keys and unique constraints; acknowledge metadata only after commit. Database and artifact durability settings must be tested against the declared process-crash boundary.
- Normal controller metadata uses one pooled connection. Its file URI normalizes the root to an absolute path and escapes filename characters; spaces, `#`, `%`, `+` and Unicode remain literal filename content. This is **not blanket migration qualification for legacy raw-filename roots containing `?`**: the older DSN could truncate there and select a different database. No automatic legacy discovery or migration is provided; activation must retain the exact original database identity. The supported SQLite DSN initializes **every physical connection**, including replacements, with WAL, synchronous FULL, foreign keys ON and the existing 5000ms busy timeout before pool exposure. Startup checks all four values. Stopped-root and read-only interfaces retain their separate settings. The pinned driver's physical open/PRAGMA initialization uses its own non-cancellable context and can outlast a caller's deadline; neither that work nor driver/fsync completion is a hard latency guarantee.
- Artifact publication streams into a private temporary file **within the artifact filesystem**, verifies declared length/digest, syncs bytes, and publishes atomically without replacing existing immutable content. Sync directory metadata before acknowledging durable publication where required by the platform.
- Commit metadata references only after referenced blobs are durably published. A crash may leave an unreferenced blob, never an acknowledged reference to incomplete bytes. Automatic published-artifact garbage collection is deferred; retain published artifacts. Incomplete ingress scratch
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

Hermes uses fixed scheduler submissions: assemble and seal the units, packages and dependencies before issuance; do not append new units to an executing graph. An application may submit a subsequent fixed graph based on earlier accepted results and a validated decision/freeze artifact. The logical assay/workflow identity can span several scheduler submissions. Refer to original acceptance records/artifacts and preserve calculation identities rather than recomputing or counting earlier work again. The ordinary continuation service invokes either adapter mode only after **every unit in the current sealed stage has a canonical acceptance**, not merely the designated decision unit. Submitting a new graph does not require old execution to be quiescent; unresolved owners and resource reservations remain charged. Terminal-driven continuation without accepted outputs requires explicit typed application/operational facts, not an empty ready queue, missing payload or parsed diagnostic reason.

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

Resource reservations include preparation, application processes, native children, transfer and validation overhead. Enforce aggregate host budgets as well as per-assignment profiles. GPU execution is unsupported; profile labels do not supply it. Unknown demand requires an explicit conservative/operator-approved profile, not a guessed estimate.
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

New ordinary connected native assignments have **no implicit framework execution expiry**. All-zero controller library clock configuration stays omitted; it does not become synthetic 5/6/7-minute defaults, `now+0`, another horizon or a replacement watchdog. The normal controller needs no clock mode or duration flags. An explicitly bounded library caller still supplies a complete positive ordered `Stop <= Terminate < Handoff` triplet; original bounded manifests, digests, grants and request replays retain their exact clocks. Registered native finite exports remain explicitly bounded by their requests, with an explicitly selected library bound acting as its existing cap. Fixed-Kaggle authority remains separate. Resource approval, actual stop/failure and normal operator drain govern clock-omitted connected execution; scientific per-product/primary guards are unchanged.

Structural omission is not permission to start. The existing authenticated reconciliation response attests `native_clock_omission=true` only from the original omitted-clock non-finite assignment and its matching approved native host/worker/session registration. The agent persists the exact original assignment digest, then independently requires its actual registered native admission, original issued budget/profile/allocation, worker/session/runtime/host and spool binding before omitted execution/grants. Missing/false old-controller replies or a stale cache fail closed. Fixed finite/Kaggle receive-crash prefixes cannot borrow this native authority. There is no new endpoint, store, scheduler, policy knob or customer mode flag. A same-root controller/agent upgrade changes only future issuance; old work is not reinterpreted or renewed. See [native operating guidance](operations.md#native-assignment-lifetimes).

Resource-stop recovery is ordinary scheduler behavior, not a per-failure operator decision. After confirming the old execution is quiescent and reconciling retained results, automatically reschedule the unfinished unit among eligible operator-approved placements: a larger allocation with exclusive Hermes computation access on the same worker, or a compatible worker with sufficient available approved memory. Exclusive placement must actually permit a sufficient allocation; removing neighbours while retaining the same inadequate limit is not a remedy. Exclusivity covers Hermes-managed computations, not OS or unrelated application usage. Preserve unit identity and completed results; repeat preparation only as required by the new session/placement. Select a suitable permitted placement with the existing simple eligibility/order/locality rules, not a new optimization engine.

Qualified same-attempt resource-stop evidence retains its explicit retry policy even when that attempt's output failed validation. An ordinary rejected candidate cannot borrow a different attempt's resource cause, with or without a remaining owner. Already admitted competing attempts retain their original execution and validation rights. A positively refunded never-executed reservation does not supersede the last charged attempt's established resource-retry evidence/backoff.

Do not repeat a resource-stop retry under the same inadequate allocation. Retry limits and backoff are recorded metadata; do not loop indefinitely. If no approved placement currently fits, leave that unit waiting for suitable capacity and continue independent eligible work. If its retry budget is exhausted or no approved profile can satisfy it, record a specific unresolved resource failure without pausing unrelated work. Operator action is needed to change approved resource limits or retry policy, not to select each ordinary retry placement.

### Standing ordinary interrupted retry

The opt-in fixed-CPU standing retry and memory-isolation policy belongs in the [adapter design](kaggle-adapter-design.md#standing-ordinary-interrupted-retry). It does not change ordinary resource-stop retry, unit identity, original attempt charges, or first-valid acceptance.

### Public control surface

Expose the same logical operations through CLI and versioned API: publish artifact; submit/seal a fixed run graph with its units and packages; inspect run/unit/assignment; revise policy; drain worker/run; resume run/worker eligibility; export assignment/import results; and explicitly resolve uncertain ownership or a result conflict. Mutating requests carry a client request ID persisted with their outcome, so retrying a lost response cannot create a second export or control action. Requests pin the run and relevant revision; reject stale conflicting changes rather than silently applying them. Agent registration, assignment polling, inventory reporting and artifact transfer are separate worker-authorized operations.

Normal `unit-status`, `unit-repair` and `validation-retry` operations expose bounded scheduling facts and stale-inspection tokens. Idempotent grants add zero or one retry per request without resetting historical counters. Resource/exclusive floors are monotone for future attempts within existing approvals and immutable placement. Accepted/domain-rejected results and retained candidates cannot be cleared into recomputation. Ordinary repair refuses live/uncertain owners; the [explicit terminal-finite overlap branch](kaggle-adapter-design.md#explicit-terminal-finite-overlap-consent) preserves them rather than clearing them. Validation retry is limited to an exhausted operational failure with positively cleared child/scratch claims; it reuses the original candidate and pinned validator.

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

Output-access failure is not itself a reason to recompute. Preserve the inaccessible original A and its retrieval path while independent work proceeds. When a currently authorized dependent B is otherwise ready except for inaccessible results, a qualified recovery policy may admit D: another attempt of the same immutable calculation, within existing approved resources and attempt allowance. This is accounted possible duplicate execution, not proof A stopped or permission to repeat an uncertain provider effect. Keep A's original source, membership, ownership, resource charges, bounds, and late-result path. D has distinct attempt/assignment/session identities; scientific inputs, settings, and initialization do not change.

A dependent's remaining missing prerequisites must be inaccessible results or results already covered by admitted replacements; all other prerequisites must be accepted. Healthy unfinished prerequisites delay demand; unrelated healthy work does not. Multiple inaccessible prerequisites may be recovered as capacity permits. A progressing replacement covers its original blocker without authorizing another copy.

An active registered workflow's exact current-stage acceptance barrier is also present demand even if its successor units have not yet been materialized. Use only the current run's unaccepted ready frontier, including owned units—not downstream units still waiting for prerequisites, historical stages or a guessed adapter result. Remaining frontier units must be inaccessible or already covered by admitted replacements; retained local candidates are validated first. A persisted active current-stage registration authorizes completing that existing stage even if its continuation service is not currently configured; invoking the adapter/advancing the workflow still requires its ordinary current approval. Recheck workflow state/revision/stage/run and the demand witness in the seal transaction. Stopped/completed/noncurrent/drained work is not such demand. No status read, settings/artifact payload read, adapter invocation or new frontier queue creates this authority. Retained candidates go through ordinary validation first. While a replacement D is progressing, continued access failure on A does not spawn another replacement. Every admitted attempt consumes actual retry/resource/capacity allowance; neither A's attempts nor standing seals are refunded merely to fund recovery. Multiple live owners remain visible and fully charged. Resource evidence and legitimate never-started/refusal refunds bind the exact original assignment/unit reservation, never the mutable aggregate attempt count; a late A report cannot change D's identity, owner, charge or blocked reason. Aggregate used attempts govern the existing allowance, not attempt identity. If no approved resources fit, wait and explain the blocker without stopping independent work.

A and D compete only through normal first-valid acceptance. Arrival/raw publication alone never cancels the other attempt. Once a result validates, request cancellation of redundant work; retain its accounting until supported stop/terminal reconciliation. Do not cancel an entire shared assignment/notebook that still contains needed units. Preserve late candidates, conflicts and accepted results. Native cancellation reuses existing authenticated drain/control and joined quiescence/final machinery. The assignment supplying the last canonical member is not exempt when another original member's canonical result came from a different attempt: its remaining duplicate execution is also redundant once all members are accepted. An ordinary all-self winning source is not drained unnecessarily.

The [Kaggle recovery policy](kaggle-adapter-design.md#retry-and-overlap) defines the currently supported clean collection-HTTP429 qualifier, its exact scope and exclusions, the separate explicit terminal-finite consent branch, and whole-notebook redundant closure. These paths do not grant ordinary reassignment of an uncertain owner.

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

Fixed-Kaggle clock omission has separate sealed-bundle/profile authority. Its exact all-or-none shape, runtime checks, and no-replacement-timer rules belong in the [adapter design](kaggle-adapter-design.md#qualified-fixed-kaggle-execution-clock-omission). It cannot borrow connected-native attestation, and structural omission alone grants no execution rights.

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

Process-tree containment and enforcement are OS-specific admission requirements. The current build report declares `LeafExit:"owned_handle_only"`, `RestartAdoption:"unsupported"`, `DescendantContainment:"unknown"`, `HardTreeMemory:"unknown"`, and `GPU:"unsupported"`. An owned-leaf exit is not generic descendant containment. Resource observations and sampled guards do not establish hard host-RAM/VRAM limits; a profile requiring unavailable hard enforcement is ineligible. Linux cgroup observation does not itself qualify a Linux controller or connected worker.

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

Default managed output is confined to `hostRoot/exchange/<BundleID>`. Every SDK-created retained cache, work file, original artifact, output copy, and pending copy intent is charged before writing. Replacement cannot reduce an older retained charge before durable physical replacement. Exact declared sources already inside the managed root are tracked even when provisioned after index initialization. External read-only operator-provisioned bundle and deployed runtime/support sources remain deployment storage responsibility, not SDK spool quota; protect them from mutation during issued work. Native free-space observations establish no quota over external sources. The operator export destination is a dedicated, exclusively owned input-transfer cache, not managed output or controller-host storage. A failed transfer retains the same sealed ownership.

Import binds the durable original assignments and accepts available raw candidates independently of final inventories. Raw-publication acknowledgments are neither scientific acceptance nor terminal proof. Final inventory and any qualified resource-stop evidence pass the ordinary reconciliation rules together. Returned aggregate acknowledgments retain all durably imported progress despite record replay or a later-file failure. The agent validates the entire acknowledgment against retained originals before changing any member journal; a genuine operational write failure may retain a valid prefix. Reopening the same bundle skips exact acknowledged terminal archives and continues retained members without replay. Unknown ownership closes new starts rather than manufacturing a final inventory.

See [finite exchange operations](operations.md#registered-host-finite-exchange) for procedures and [Application contracts](application-contracts.md) for records. The [adapter deployment contract](kaggle-adapter-design.md#bootstrap-and-compact-publication) defines the one Kaggle-specific compact-publication domain.

### Managed finite sessions

A managed owner binds one sealed bundle and its member assignments to one provider execution. Ownership, attempts, resource reservations, and the execution-slot hold commit before staging. The adapter stages authorized input/runtime, prepares immutable source, submits once, correlates an exact private execution, observes it, and collects member evidence through ordinary finite ingress. Manual export/import remains a fallback and recovery interface.

Shared advancement uses an owner/claim/finish lifecycle. Persist intent before external effects, fence completion to the original owner and operation revision, and reconcile ambiguous effects rather than blindly repeat them. Provider calls and source preparation stay outside metadata transactions. Cancellation joins admitted setup, nested transfer, checkpoint, finish, and release work before root authority closes. Only positively committed expected per-owner operational errors may leave service work pending; SQL, authority, invariant, and independent cleanup failures remain errors, including when joined with cancellation.

Provider-terminal slot release, member-final reconciliation, result delivery, and acceptance are independent. None may manufacture the evidence required by another. A session with unknown submission remains reserved. Reimport preserves available evidence and is idempotent; no all-or-nothing notebook result envelope is required.

Kaggle's fixed environment, exact source/input/version checks, original bounded or omitted clocks, collection scheduling, standing turnover, retirement/refund policies, and diagnostics belong in the [Kaggle adapter design](kaggle-adapter-design.md). A running notebook cannot be refilled. Configuration is controller-local and explicit; absence constructs no CPU client/runner and reads no provider credentials.

### Managed collection metadata durability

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

Exact-owner Kaggle preparation inspection, upload cancellation, and live/stopped-root retirement use the gate without broadening it; their proof rules belong in [adapter administration](kaggle-adapter-design.md#preparation-administration-and-handoff). The [Kaggle operating guide](kaggle.md) owns the procedure.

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

Keep SQL/storage code close to controller/agent operations; do not invent repository abstractions for hypothetical alternate databases. The implemented agent-backed finite path reuses agent execution and manifests, not an independent runner. The shared finite path is described in §12; provider packaging limits belong in the adapter design. Application adapters and runtimes live outside Hermes. An integration implements these contracts rather than embedding its controller.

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

Third-party reuse is optional, not an architectural dependency or delivery milestone. Evaluate a concrete mechanism against Hermes's contracts and licensing before incorporating source/tests; do not import another engine or add an abstraction solely to preserve a reuse option. The [historical Dagu assessment](archive/project-history.md) records the evaluated mechanisms and GPL-3.0-or-later obligations. No reuse is needed merely to satisfy this architecture.

### Agent host and build contract

An agent is a **native executable compiled for a specific OS and CPU architecture**, not portable VM bytecode. Its binary includes the Go runtime; the target host does not need Go, `just` or a compiler installed. A Linux executable is not a macOS/Windows executable, and `amd64` is not `arm64`. Application runtimes and native libraries have their own independent compatibility requirements.

#### Host inventory: what the operator retrieves and specifies

Collect this information **inside the environment that will actually run the agent**, not just from the physical machine's marketing specifications. Keep observed properties separate from operator-approved limits. A deployment must provide all required fields below; GPU-specific fields may explicitly be `none`, and an unverified capability must be `unknown`, not assumed available.

Resource observation is separate from execution qualification. A known Linux cgroup-v2 capacity observation does not admit a Linux controller or connected worker: controller startup is explicitly restricted to Darwin and connected registration keeps its approved observation-source boundary. Registered-host finite exchange retains its native target gates. The separate fixed-profile Kaggle CPU path requires an explicit sealed profile plus independent local profile/runtime approval; known provisioned capacity is not a fabricated registration or a claim of completed Linux/Kaggle runtime qualification. Unknown effective ancestor/container limits fail closed rather than falling back to physical host capacity. Supplied parsing fixtures and cross-compilation cannot establish target execution, process containment or hard enforcement.

| Data to retrieve | Required operator specification / contract use |
|---|---|
| OS family, release/build and kernel version; Linux distribution if applicable | `goos` (`linux`, `darwin` or `windows`), exact OS/version and environment (`native`, `wsl2`, `container`, `vm` or `notebook`). WSL2 is a Linux target, not a Windows target. A notebook/container uses its guest kernel/architecture; its quotas and lifetime may differ from the host. |
| Native execution architecture and any translation/emulation; CPU model | `goarch` (`amd64` or `arm64`) and ISA baseline. Build baseline: `GOAMD64=v1` or `GOARM64=v8.0`; no implicit Rosetta/x64 emulation or higher ISA optimization. Other architectures require an explicit contract extension. |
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

Persistent-host agents use the host's service manager. Installation/bootstrap is explicitly operator-invoked; the host supervises the agent, and the controller manages assignments and reconciliation. Loss of contact is not permission for the controller to install or restart a remote service. Configure automatic service restart for ordinary process failures; recovery still reconciles owned application processes before restarting unfinished computation. An intentional service stop stays stopped, and restarting a service never clears persisted run/worker drain or pause controls or resumes an explicitly stopped application workflow. Deliberate sleep, shutdown, and host loss are not automatic failover events.

The macOS packaging target is the privileged `system` launchd domain, running each service as an
explicitly configured existing account via `UserName`; a GUI-login agent alone does not meet startup
independent of interactive login. Controller and agent have distinct service identities. Persistent
intentional stop must disable the exact service and remove its registration (`disable` then `bootout`),
not merely signal it or use `launchctl stop`, which may permit immediate restart. Starting it again
requires explicit enable/registration. Package behavior still requires target-host evidence; packaging alone does not qualify it. Launchd's default cleanup of the job's process group is not
proof that descendants in other groups have been contained.

Each supported `just build-agent <goos> <goarch>` output is a deployment directory containing the target executable and its deployment assets. Current package targets are Darwin/amd64 and Darwin/arm64; their macOS service assets use `launchd`. Linux finite/Kaggle execution currently uses the separately compiled agent and generated notebook bootstrap, not a persistent Linux service or a qualified Linux deployment package.

- Persistent `darwin` packages include `install.sh` and `uninstall.sh`. Any future persistent Linux target must likewise provide these scripts and qualify its service manager. A future native Windows service target must provide `install.ps1`/`uninstall.ps1` and a service-compatible agent for Service Control Manager. WSL is a Linux deployment, not a Windows service deployment.
- Scripts run on the target host, require no Go/compiler/`just`, and document required privileges, configuration and installed locations. Package the scripts/templates alongside the binary; do not require the source checkout on the target.
- Install and uninstall tolerate repetition safely. Installation must not start duplicate agents or silently discard existing identity, assignments or results.
- Uninstall stops the agent and confirms its owned application processes are stopped, unregisters startup/restart behavior, and removes installed binaries and credentials. Uninstall always preserves results and recovery state; it has no purge mode. Separate cleanup requires explicit scoped retirement authority. Report failure or incomplete cleanup honestly; do not claim success if processes remain or ownership is uncertain. Uninstallation does not itself authorize the controller to reassign unresolved work.
- Kaggle finite execution does not install a persistent host service: its notebook entrypoint stages and launches the finite agent. Host-service scripts are not used in that mode; no cross-session persistence is inferred.

Keep platform deployment assets under `deploy/agent/<goos>/`; the build copies those files into its target output directory. Persistent service assets include install/uninstall scripts and any templates; finite Linux assets include notebook startup support, not service registration. Packaging alone does not certify service behavior or process-tree containment. Persistent-host admission includes repeated install/uninstall, service startup independent of interactive login, preservation of recovery/results, and verification that uninstall leaves no running owned processes or registered service. Finite-target admission exercises startup, execution bounds and recoverable output without installing a service.

#### Explicit cross-compilation recipe

The implemented **`just build-agent <goos> <goarch>`** requires both arguments, including for a local package, so the build machine's architecture cannot accidentally choose the target. Only `darwin/amd64` and `darwin/arm64` are currently accepted; other package targets fail. Development compile-only Linux and Darwin/arm64 checks are documented in [development.md](development.md), and the actual recipes live in `Justfile`. Compilation is not platform admission.

Keep the agent dependency graph buildable with `CGO_ENABLED=0`; use Go/OS-specific backend code rather than introducing a C toolchain requirement into this recipe. This restriction is for the infrastructure agent, not application kernels or the controller's SQLite driver. A dependency requiring cgo would require an explicit revision of this build contract, including target toolchain/ABI requirements.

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

Use application-neutral synthetic work to verify the contracts below. This table states required evidence, not completed qualification or execution permission. Actual coverage and its limits belong in the [project README](../README.md#capabilities-and-evidence); contributor workflows and fixture placement belong in [Development](development.md).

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

The project pins Go 1.25.5, cgo-disabled infrastructure builds, and the SQLite driver in `go.mod`. [Reference](reference.md) owns supported configuration; [Application contracts](application-contracts.md) owns wire records; [Installation](installation.md) owns service and credential setup. These are not per-job engineering selections.

### Known limits

Generic descendant containment, restart process adoption, and hard tree-memory enforcement are not established by the current owned-leaf path. Keep those capability gaps explicit and refuse profiles that require them. Machine/disk-loss recovery and automatic controller-host failover are not supplied by process-crash recovery. Trusted agents and exclusive storage do not provide a hostile-code sandbox or forensic rollback detection.

### Deferred follow-ups: dedicated execution and GPU

GPU execution is unsupported. It requires explicit device/VRAM budgets, compatible application runtimes, and target execution/resource/recovery evidence; a compiled agent or GPU notebook selection supplies none of them.

Adaptive dedicated execution **inside** a finite notebook is not implemented. Existing controller-side approved exclusive placement and opt-in standing memory isolation are different mechanisms. An offline runner cannot invent memory, attempts, deadlines, or work. Any future local isolation/retry behavior needs positive prior-exit evidence, retained results, unchanged calculation/validation, and explicit original retry authority. See the [adapter limits](kaggle-adapter-design.md#known-limits).
