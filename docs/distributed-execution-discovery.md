# Hermes — distributed execution discovery baseline and Dask assessment

**November 21, 2026. Discovery / rough comparison, not an approved formal design or implementation authorization.** Hermes is a distinct standalone project in this repository (`/Users/ricardo/Documents/hermes`), not a Perry feature. The repository location and name are resolved. This document and the [WP05-D retrospective](wp05d-distributed-compute-lessons.md) were relocated from Perry; the [documentation index](README.md) points to the current design and implementation plan. Decisions and proposals below retain their historical scope. The dated Dask investigation below remains documentary evidence, not runtime proof or an instruction to implement Dask. No dependencies, prototype, data replication or remote execution are authorized/performed by this document.

**Subsequent design:** [the concrete first-release proposal](design.md) now owns proposed architecture and contracts. This document remains the dated discovery baseline; its earlier open sketches are not a competing design. The proposal is for review, not an implementation authorization.

Links into `../../perry/root/docs/` are optional historical evidence requiring a sibling Perry checkout. Inline `perry/...` and `scratch/...` paths refer to paths inside Perry, not Hermes. This discovery and its handoff are understandable without that checkout.

## 1. Objective and agreed direction

Run application-defined computations across changing LAN machines and finite cloud sessions, retain useful work through interruption, and change execution policy without restarting the application run. Compare Dask Distributed with a minimal purpose-built implementation against the same behavior, rather than selecting a technology first.

Agreed discovery points:

- Separate stable **work**, mutable **execution policy**, and individual **attempts**.
- Add/remove workers and change future allocations while a run continues. Changing an already-running solver's memory/thread behavior is not required.
- Applications define atomic computation units; packaging groups units to amortize preparation/startup and exploit reuse.
- Drain workers or the run, retaining completed units and repackaging unfinished units.
- Recover a crashed controller and reconnect/reconcile still-running workers, without interrupting them or scanning/revalidating all historical results.
- Support both connected LAN workers and finite batch sessions such as the existing offline Kaggle approach. They need common work/result semantics, not identical connectivity.
- Optimize accepted useful work, not worker count or occupied slots.

Interpretation recorded during discovery: “pick up after a crash and connect to still-running workers” refers to the controller. Worker crashes are also covered, but an atomic computation killed midway is not presumed resumable internally. Subsequent discussion confirmed controller crash/reconnect as a core requirement; exact ownership/reconciliation mechanisms remain open for formal design.

### New controller-cost evidence

The [WP05-D retrospective, lesson 2 addendum](wp05d-distributed-compute-lessons.md#november-21-addendum-repeated-whole-input-hashing-and-delayed-polling) records the November 21 isolated baseline confirming repeated whole-input hashing during completion lookups, plus reported queue scans delaying worker collection. This is concrete evidence for reusing verified immutable identities at read-only lookups and polling workers between package checks—not for treating source liveness as useful progress or restart overhead as unavoidable. Detailed measurements and Perry repair status live there: the matched after measurement and repaired-code relaunch are now recorded, with about 34.5× improvement limited to the measured completeness operation. Whole-restart/pickup and optimizer-throughput gains are not established. This evidence adds no Hermes implementation authorization.

## 2. Boundary: what the application owns

The application defines calculations, input eligibility, scientific or business acceptance, dependencies and allowed numerical/runtime equivalence. It supplies:

- An immutable unit specification and stable identity, including required inputs, calculation/runtime compatibility, and dependencies.
- Its executable operation and the inputs/artifacts it needs, without requiring arbitrary client memory to remain alive.
- A result-validation operation and any complete domain failure result. The executor must not invent domain conclusions from a timeout or missing file.
- Resource/capability needs and locality constraints/preferences. Unknown demand remains unknown, not a fabricated precise estimate.

The execution system owns assignment, worker registration, resource admission, attempt state, delivery, canonical completion publication, drain/recovery and operational reporting. Validation may be expensive: execute it as explicit bounded work rather than blocking the scheduling/control path. Accepted completion follows durable result publication and required validation; a raw receipt is not acceptance.

This is not a general data-ingestion, research, modelling, cloud-account or agent-management platform. Start with one authoritative controller at a time, not active-active scheduling. No exactly-once execution promise, arbitrary in-solver checkpointing, live mutation of running numerical profiles, or automatic GPU conversion.

## 3. Sketch of state and execution

The mechanisms in this sketch are proposals, not settled contracts or implementation instructions; see the handoff for agreed requirements versus proposed first-release shape.

### Stable work

A run has immutable calculation/input definitions and application dependency barriers. Units can be generated in stages as dependencies become known; there is no requirement to know every future unit at startup.

Each atomic unit has an independent identity and accepted completion record. A package is a **temporary assignment envelope** containing unit references, reusable preparation references and runtime/resource bounds. Repackaging changes neither the unit identities nor their already accepted results.

Atomic means the minimum application-defined durable completion boundary, not a guarantee of short duration. Killing an optimizer can lose that optimizer's in-flight work. Partial internal state is usable only when the application explicitly defines its checkpoint/resume semantics.

### Mutable policy

Policy controls eligible hosts, admission/concurrency, resource ceilings, placement preferences, retry allowances and operating windows. Changes apply to future assignments, including queued-but-not-started work where safe. Already-running assignments retain their issued limits unless explicitly drained/stopped. Record the applied policy/profile on each attempt.

Memory/thread profile changes can require replacement worker processes, without replacing the run or draining unrelated workers. Scheduling reservations are distinct from actual RAM/VRAM enforcement. Host aggregate budgets must include worker processes, native children, preparation and collection.

### Attempts and durable results

An attempt identifies the assigned units, worker/session, runtime profile and deadline. Persist the assignment before dispatch can become ambiguous. A worker publishes each completed unit independently, then acknowledges it; large payloads need not pass through controller memory.

Raw result publication, validation and accepted completion are distinct boundaries. Compatible duplicate delivery must be idempotent; conflicting results require explicit handling, not silent overwrite. External side effects must be idempotent or explicitly outside the execution contract. At-least-once execution may occur after failures; canonical accepted completion is once per unit identity.

### Minimal operating sequence

1. Application exposes ready units and their artifact requirements.
2. Eligible capacity receives a bounded assignment, considering resource needs and data locality.
3. Worker loads/stages inputs and executes units, reusing compatible local preparation.
4. Worker durably publishes completed units and a compact inventory, including any unfinished assignment remainder.
5. Required validation publishes accepted completions; dependencies become ready.
6. Controller continues assigning work under current policy, independently of an interactive client or LLM.

No particular database, queue, storage service or wire protocol is chosen here. The implementation language is now agreed as Go; the application executable/process boundary remains proposed. “Durable” must be defined by deployment: worker-local disk may survive a process crash but not machine loss; notebook-local storage is not a durable handback channel. Store placement and accessibility are part of the design, not implementation details to discover after failure.

## 4. Drain and crash behavior

### Connected workers

**Worker drain:** stop new assignments; signal the current package to stop taking new units after its current atomic unit, publish completed units/remainder, and retire. Other workers keep running. A drain acknowledgment establishes when that worker stopped taking new units; a controller's request timestamp is not an instantaneous global barrier.

**Run drain:** stop issuing new assignments, then apply that boundary behavior to all current work. Completion means handback/quiescence, not application/scientific completion. Allow a “finish whole package” option where useful, but do not require it for useful handback.

**Drain deadline:** before a finite deadline, allow current units to finish. At the deadline, interrupt according to the supported platform contract; retain accepted units, raw published results and honest unfinished/unknown states. A unit longer than the remaining window may have to restart later. Drain is not a zero-loss guarantee for arbitrary running units.

### Controller crash

Workers continue their issued bounded assignments and persist results while disconnected. They must not take unlimited new work without the authority to do so. A replacement controller obtains exclusive authority, restores compact durable state, queries worker/session identities and inventories, accepts pending results, and reattaches live attempts before considering redispatch. Full historical revalidation is unnecessary where immutable accepted completion already establishes compatibility.

A lost heartbeat or expired lease is not proof that a numerical process stopped. Handle stale-controller commands/duplicate assignment through a concrete ownership/reconciliation mechanism; do not automatically redispatch uncertain offline work. The exact mechanism is open, but this correctness requirement is not.

### Worker crash and finite batch sessions

After a worker crash, recover published complete units; rerun only missing units after resolving old attempt ownership. Unfinished optimizations restart under their prescribed initialization unless application checkpoints explicitly support more.

An offline notebook cannot receive a live drain command or reconnect to a controller mid-session. Its package must carry finite bounds and a predeclared stop-taking-new-units/flush policy. Drain means no new sessions plus reconciliation/collection of existing sessions within their issued lifetime. Immediate cloud cancellation is platform-specific and must not be promised by a common API if unavailable.

## 5. Work type and data locality

**Work type matters a great deal.** Placement must distinguish:

- CPU work, internally threaded native work, GPU work, memory-heavy work and I/O-heavy preparation.
- Required runtime/OS/device capabilities and transfer/output size.
- Hard restrictions (data rights, authorized locations, unavailable runtime) versus soft preferences (data already cached here).
- Persistent reusable inputs/preparation versus per-attempt scratch.

A GPU label is an eligibility constraint; the application still needs a GPU implementation. An efficient preparation worker may need no GPU. Host RAM, device VRAM, device assignment and numerical threads are separate dimensions.

### Was local-only WP05-D preparation necessary?

Not established. The inspected monthly builder reads already-ingested immutable row files, constructs a package and writes it. The local preparation slice was explicitly scoped to the iMac; that is not evidence that remote execution was impossible or slower. Chronological ingestion, monthly construction and dependent forecast preparation are different operations and need not have the same placement.

Remote monthly preparation could plausibly stage an authorized row subset once, reuse it across several monthly builds, and execute builds elsewhere. It might then keep large packages near their numerical consumers. Alternatively, replication, duplicated decoding, disk contention and returning large packages could outweigh saved compute. The useful ten-input check produced about 1.3 GB of package bytes; output transfer is not negligible merely because the input rows are reusable.

For a placement decision compare, over the relevant batch/reuse horizon:

`remote staging + remote queue/build + required result transfer/validation`

against

`local queue/build + required downstream transfer/validation`.

Account for overlapping histories and shared link/disk contention; do not assume advertised bandwidth, linear core scaling or free replication. Prefer staging one bounded reusable input set over independently copying full histories into every task. Do not replicate entire source publications by convenience or silently expand data access. No such replication or timing investigation is performed here.

Dask locality only helps with data it knows about. Passing a local filename does not make that file present remotely or tell Dask its dependency size. Arbitrary on-disk caches need explicit staging/availability information; in-memory futures are not a durable artifact catalogue.

## 6. Required behavior: comparison baseline

| ID | Requirement / discriminating scenario |
|---|---|
| R1 | Stable units and independently accepted outputs; repackage the remainder without rerunning completed units. |
| R2 | Add capacity, drain one worker and change future allocations without restarting the run. |
| R3 | Restart the application controller while issued worker computations continue; recover compact state and reconnect. |
| R4 | Recover execution-scheduler/controller infrastructure failure without killing/restarting surviving issued computations. Distinguish this from merely losing an interactive client. |
| R5 | Drain at application atomic-unit boundaries, publish completed parts and expose the remainder; deadline behavior explicit. |
| R6 | Worker loss, duplicate/late results and uncertain submission do not cause false completion or silent duplicate acceptance. |
| R7 | Resource-aware, locality-aware admission with explicit actual enforcement scope; no automatic retry loop under the same inadequate allocation. |
| R8 | Connected LAN workers and offline finite batches use compatible work/result identities, with honest differing control semantics. |
| R9 | Recovery and validation cost scales with changed/incomplete work rather than repeatedly processing all accepted payloads. |
| R10 | Runtime/native/GPU compatibility, data permissions and authenticated transport are explicit. Useful progress distinguishes computing, saving, validating and waiting. |

R3 and R4 are deliberately separate. The strongest reading of the operator's crash requirement includes R4. If acceptable failure semantics are narrower, decide that explicitly rather than quietly dropping it to accommodate a candidate.

## 7. Dask assessment — documentary, not prototype evidence

Reviewed public stable Dask/Distributed documentation (reported version 2026.8.0) and rendered scheduler/worker source on November 21. No local package installation, version-specific runtime check, cluster or benchmark. Source links below are mutable; recheck a selected version before implementation.

| Area | What Dask contributes | Gap against this baseline |
|---|---|---|
| Dependencies/concurrent tasks | Futures/graphs and resource-constrained task scheduling. | Application still defines the correct graph, units and acceptance; singleton submission can still serialize it. |
| R1 durable units | Individual tasks can correspond to atomic units. | Futures/in-memory results are not our durable accepted-unit ledger. A multi-unit task still needs application publication/yield semantics. |
| R2 changing capacity | Workers can join later; unsatisfied resource requests can wait for them. Worker retirement APIs exist. | We can drain/replace processes for new profiles, but full atomic drain and queued-policy-change semantics need integration. In-place resource mutation is not assumed. |
| R3 application controller loss | A separately running Dask scheduler can outlive its submitting client. `fire_and_forget` requests execution even after futures are released. | This is at-least-once execution, not durable result retention or reattachment to our run. Client reference lifetime matters; externally durable outputs and explicit ownership are still required. |
| **R4 scheduler loss** | Resilience docs discuss workers/clients reconnecting. | **Documented mismatch:** no scheduler-state persistence; ongoing computation records are lost. Worker source also closes on a broken scheduler stream. Cannot claim surviving calculations are preserved merely because processes reconnect. |
| R5 drain | Retirement evacuates unique in-memory data and marks workers unavailable for new tasks. | Explicit retirement of a busy worker does not establish “finish current atomic unit.” Neither retirement docs nor inspected code is sufficient proof of our boundary-drain contract. |
| R6 failures/retries | Failed tasks propagate exceptions; worker loss can trigger recomputation from the graph. | Automatic recomputation may violate our “reconcile live/uncertain execution first” requirement or repeat side effects. Bounded retry policy and external idempotent acceptance remain ours. |
| R7 resources/memory | Abstract resource tags, worker process memory monitoring, spill/pause/nanny termination. | Resource tags are admission quantities, not physical RAM/VRAM enforcement. Spill cannot evict arbitrary active native-solver allocations. Nanny termination can reschedule/recompute; profile compatibility must be deliberate. |
| Locality | Schedules near known dependent data, minimizing transfers; explicit worker restrictions/preferences and scatter/broadcast. | External artifact staging and file availability remain ours. Broadcast is not automatic replication to future workers or durable storage. |
| R8 offline Kaggle | Could be used inside a notebook for local scheduling if useful. | An offline notebook cannot join the LAN's live scheduler. A finite-batch transport/executor remains necessary. Dask-in-notebook does not unify that control plane. |
| R9 cheap recovery | Maintains useful live scheduling/data state while healthy. | Does not establish durable run restart proportional to incomplete work; persistence/reconciliation/validation still need application infrastructure. |
| R10 GPU/runtime/security | Schedules Python functions using GPU libraries; resource tags/device pinning; supports mutually authenticated encrypted TLS. | Does not convert CPU kernels, provide every native/GPU runtime, prove native Windows compatibility for our stack, or authorize data transfers. |

### Important corrections to loose earlier descriptions

- `retire_workers` is not credited as application atomic-boundary drain. Scheduler retirement explicitly addresses unique in-memory data; automatic worker selection generally avoids busy workers, but explicitly named workers bypass that selection check. “Graceful” alone is insufficient.
- Reconnecting to a restarted scheduler is not recovery of the old execution state. The resilience page explicitly says no persistence mechanism, and inspected `Worker.handle_scheduler` closes when its stream ends. Exact consequences require a selected-version experiment, not optimistic interpretation.
- `fire_and_forget` retains execution intent while a scheduler lives, not completed output retention: its docs say results are not kept after completion without an active future. Side-effecting result publication needs our own durable/idempotent contract.
- Dask resource annotations are not a physical memory sandbox. Worker memory management can kill a process and lose/recompute its unique in-memory results.

### What the source examination actually establishes

Scheduler `retire_workers` sets a closing-gracefully status and `_track_retire_worker` waits for its data-retirement policy. This is not proof that it waits for arbitrary busy user functions to complete. Worker `close_gracefully` asks the scheduler to retire its address and then closes. Worker `handle_scheduler` calls `close(reason="worker-handle-scheduler-connection-broken")` when the scheduler stream ends. These observations justify withholding the required guarantee, not inventing exact timing for every possible runtime configuration.

## 8. Comparison with a minimal custom implementation

Both choices require unit identities, durable outputs, validation, domain dependency barriers, finite offline batches and platform-specific runtimes. Dask does not eliminate that layer. A custom design must not be compared with a fantasy of free reliable scheduling, however.

**Dask-backed approach:** retain a small durable run layer and Kaggle batch lane; delegate connected task scheduling, dependency readiness and in-memory locality to Dask. Strongest benefit when connected CPU/GPU tasks exchange reusable intermediate data and R3 suffices. Main risk: satisfying strict R4 requires scheduler-independent execution ownership, potentially an independent attempt process/service that Dask merely launches. If that rebuilds the difficult lifecycle under Dask, the claimed simplicity benefit shrinks.

**Minimal custom approach:** one durable controller, bounded pull/dispatch assignments, independently owned worker execution and durable result receipts; finite batch packaging uses the same unit/result contract. Start with explicit profiles and simple placement, not work stealing, automatic scaling or an optimizer. Strong fit for coarse, file/artifact-based, long-running units with expensive in-flight work. Cost: implement and maintain network/protocol behavior, exclusive ownership, ambiguous dispatch recovery, retries, authentication, fair resource admission and observability. These are exactly the areas WP05-D showed are not trivial glue.

**A third practical option is a narrower first release.** If strict scheduler-crash survival and offline batches dominate, build only that minimal durable execution seam first, leaving connected fine-grained scheduling to Dask later if measured need warrants it. This is an option to compare, not authorization or a recommendation to implement now.

### Provisional judgment

Dask is a credible **connected execution backend**, not an out-of-the-box implementation of the agreed framework. Its strongest benefits are live scheduling/dependencies/locality. Its largest mismatch is scheduler-crash continuity; its other substantial gaps are durable per-unit completion, atomic-boundary drain and offline batch integration.

Do not select Dask simply because it has “retire,” “resources” and “resilience” APIs. Equally, do not reject it because it does not own domain acceptance or durable application artifacts—those may reasonably remain outside any task scheduler. The decision turns on how much missing lifecycle code remains and whether it displaces or duplicates Dask's own control mechanisms.

**Subsequent direction:** discussion now favors a narrow custom Go implementation because independent durable execution, lifecycle control and offline batches dominate. This supersedes the open technology preference above, not its dated findings or qualifications. No prototype has been performed; formal design is still to be discussed.

## 9. Small decisive investigations, if later authorized

No prototype or performance campaign is released here. Prefer synthetic, application-neutral units in Hermes:

1. **Crash separation:** kill submitting controller, then separately kill Dask scheduler while an instrumented long-running unit continues. Observe execution identity, computation continuity, accepted results and reattachment—not merely worker reconnection. Run the equivalent custom scenario if prototyped.
2. **Drain:** one package with several independently published units; request worker/run drain mid-unit. Establish last unit started, receipts, returned remainder and deadline behavior. Compare Dask native retirement with the proposed integration explicitly.
3. **Policy:** add a worker, remove another, replace one profile and change eligibility for pending work while other units remain live. No global restart or accepted-work invalidation.
4. **Loss/ambiguity:** disconnect control traffic, lose an acknowledgment, deliver a result twice, and restart the controller after publication but before acceptance. No silent duplicate dispatch/acceptance or full historical replay.
5. **Locality:** synthetic representative-size reusable inputs and outputs, local build versus staged remote build. Separate cold transfer from warm-cache reuse; count serialization, validation, disk/network contention and repeated work. Only later apply to explicitly authorized real data.
6. **Batch handback:** simulate a disconnected finite worker with a hard deadline and delayed output delivery, using the same unit IDs and acceptance path. Real Kaggle/Windows/GPU admission is a separate later release.

The repository location/name are now settled. Before those investigations, settle the exact R4 survival semantics, acceptable in-flight unit loss, storage topology/durability and initial worker platform/runtime. Do not choose a full message schema or framework extension architecture before those decisions. The handoff records the proposed decisive custom crash/reconnect/drain check; none of these checks is authorized now.

## 10. Reuse assessment: retryable atomic runs (November 22)

**Documentation-only investigation requested by the operator.** Native macOS coordination without a Linux VM/container is a hard deployment requirement. Airflow's [prerequisites](https://airflow.apache.org/docs/apache-airflow/stable/installation/prerequisites.html) distinguish macOS development from Linux-only supported production, excluding it on that basis. The operator is now exploring whether inexpensive atomic runs, with package aggregation later, can replace the stronger requirement to preserve every surviving computation. This is a proposed requirement relaxation, not a claim that current Perry optimizations are cheap or permission to change their execution.

Evaluate equivalent application outcomes, not compatibility with our proposed Go agent, database, schemas or executable protocol. Direct adoption is preferable to wrapping a product in a second scheduler. Application-specific validation and offline transport alone do not justify building a general executor.

### Proposed smaller contract and what it removes

```text
immutable package manifest: expected stable unit IDs and input/runtime references
                    |
        platform schedules independent unit attempts
                    |
        per-attempt complete result artifacts
                    |
      application validates and commits first valid result per unit
                    |
        aggregate exactly the package's expected unit IDs
```

- A platform run is one bounded, restartable application unit, not necessarily a whole monthly package. Changing host, scheduler run ID or attempt does not change the unit's meaning. One optimization is only a candidate boundary; its loss/preparation cost must be acceptable before selecting it.
- At-least-once execution is acceptable under this proposed model: an interrupted or unreachable attempt may be repeated, even while an old attempt might still exist. No non-idempotent external side effects. This relaxes execution ownership, not data integrity or machine-resource safety.
- An attempt writes isolated result bytes and publishes a completion manifest only when they are complete. Platform success or a log line is not sufficient. A result lost before durable publication may be recomputed; already committed valid results are reused.
- Retain the agreed first-valid acceptance rule: application validation establishes downstream suitability, and only the first valid result to commit becomes canonical for a stable unit. Never overwrite it because another attempt differs. This can be an application-owned validate/publish step using a single canonical storage boundary, not a new Hermes service. Ordinary platform caches are not automatically that boundary.
- Aggregation is a separate retryable operation over an explicit expected-unit manifest and canonical result references. It never zips unordered successful child outputs or treats a missing unit as a scientific negative. Aggregation must not depend exclusively on one live parent retaining Python objects or child process handles.
- Application/runtime/input definitions stay immutable across retry, even if the platform reloads deployment files. Packages and accepted artifacts need retention independent of execution-history cleanup.
- Droppable machinery includes surviving-process adoption, no-overlap redispatch proof and persistent multi-unit session/control protocols. Whole-package atomic acceptance is unnecessary. Stop-taking-new-runs plus finishing/killing the current atomic run may suffice instead of handback of a resident package process.
- Still necessary: finite run/retry bounds, approved data locations, actual host budgets and deadlines, prevention of orphaned-process accumulation, complete durable results and domain validation. Allowing duplicate execution does not make overlapping RAM/VRAM consumption or false host-handback reports safe.

The key unresolved input is the acceptable loss per attempt, including staging/preparation, rather than whether a scheduler advertises retries. Making runs extremely small can increase repeated input loading, publication traffic and scheduling overhead. Immutable input references and permitted per-host caches may amortize staging without requiring immortal numerical processes. No numerical timing investigation is authorized by this assessment.

### Dagu: native platform candidate, not merely a workflow wrapper

Official docs describe a single binary with no required database, broker or language runtime; Intel/Apple Silicon macOS builds are published. There is a native [macOS launchd deployment guide](https://docs.dagu.sh/server-admin/deployment/macos), not merely a development-server example. Its example is a GUI-session LaunchAgent; choose the required boot/login lifetime explicitly instead of claiming machine-wide unattended service from that example. The platform table explicitly says macOS is not tested on every change, so release/host admission remains necessary. See [system requirements](https://docs.dagu.sh/server-admin/system-requirements).

A concrete direct-adoption shape is a coordinator-local root DAG that fans out a child DAG per unit, each executing an application-owned executable, followed by a validate/publish and package-aggregation stage. Dagu supports dynamic `parallel.items`, `parallel.max_concurrent`, and per-child `worker_selector` routing. Keep the parent local so named child resolution does not require a worker-local DAG catalogue. Workers execute whole child DAGs; arbitrary inline steps are not independently assigned to different machines. See [sub-DAGs](https://docs.dagu.sh/writing-workflows/sub-dags), [execution control](https://docs.dagu.sh/writing-workflows/execution-control) and [worker labels](https://docs.dagu.sh/server-admin/distributed/worker-labels).

What could be omitted: custom coordinator API/UI/history, dependency/fan-out scheduler, worker polling/dispatch, label-based placement, ordinary retry/concurrency configuration and run-level drain plumbing. Application code supplies unit manifests, the executable, validation/canonical publication and aggregation. No custom Go agent or second scheduler is assumed.

Consequential boundaries from the documentation:

- [Workers](https://docs.dagu.sh/server-admin/distributed/workers/) poll via gRPC; a heartbeat stale for over 30 seconds causes running tasks to be marked failed. This conflicts with the original no-reassignment-with-uncertain-owner requirement, but may be acceptable with cheap, repeatable attempts. It does not prove old computation stopped. Retry/cleanup behavior under coordinator loss still needs verification for a selected release.
- [Worker deployment](https://docs.dagu.sh/server-admin/distributed/workers/shared-nothing) explicitly requires coordinator connectivity throughout execution. Do not use that mode as a disconnected Kaggle executor. Offline execution/import can remain a separate finite application path producing the same unit-result contract.
- [File dependencies](https://docs.dagu.sh/writing-workflows/file-dependencies) create fresh dispatch snapshots, with 64 MiB compressed / 256 MiB extracted limits including the DAG and selected files. Do not embed the existing 118.7–255.5 MiB monthly payloads in each unit dispatch by default. Use small manifests and separately staged immutable inputs; pin definitions so redispatch does not silently use changed source files.
- [Artifacts](https://docs.dagu.sh/writing-workflows/artifacts) are worker-staged and uploaded before distributed run completion. They are not inherently our immutable acceptance store: local writes go directly to the final directory, stdout/stderr artifact paths are replaced on attempts, and history cleanup removes run artifacts. Use unique attempt paths, completed manifests and explicit canonical publication/retention. Partial/delayed delivery must not make a unit complete.
- A sub-DAG parent's `results` preserve item order, but its successful `outputs` array omits failed children; never associate results to units by success-array index. Include stable IDs in every result. Parent-step retries can rerun a child as a unit; application result reuse must remain valid across platform attempts.
- [Operations](https://docs.dagu.sh/server-admin/operations) offers no-new-runs draining with time limits; this is not proof of our original per-unit gate within an opaque multi-unit program. One unit per child makes the platform boundary useful. [Execution control](https://docs.dagu.sh/writing-workflows/execution-control) documents process-tree termination on step timeout; qualify that on the actual Mac release/backend rather than treating the documentation as a test result.
- Labels such as `memory=64G` are exact-match routing values, not demonstrated physical RAM/VRAM enforcement. Explicit host/profile limits and residual-process accounting remain necessary.
- The inspected upstream [license](https://github.com/dagu-org/dagu/blob/main/LICENSE) is GPLv3. Review applicable obligations before distributing modifications or embedding code; prefer using the platform as a separate executable over importing its implementation into Hermes.

**Provisional finding:** Dagu merits a direct-replacement check under the smaller contract. The timeout/ownership mismatch is no longer an automatic disqualifier if the operator accepts repeated attempts; durable publication, native process cleanup and acceptable unit cost become the decisive questions.

### Alternative selection

**Operator decision: Prefect is excluded, not a fallback.** The choice is Dagu or custom Hermes; do not resume a platform survey if Dagu fails. Earlier Prefect findings remain in source-control history, not an active research agenda.

### Recommendation and decisive evidence

Evaluate **Dagu directly**, not a Hermes wrapper by default. If Dagu cannot meet the retained requirements with reasonable study commands, return to custom Hermes rather than Prefect. The current documentary evidence does not establish the actual Mac lifecycle/resource envelope. Native service examples, product state names and cache features are not runtime verification.

Before a later authorized synthetic check, settle:

1. Maximum acceptable lost compute/preparation time per atomic unit and maximum concurrent duplicate CPU/RAM/VRAM cost. No real-study optimization has been demonstrated to fit that tolerance.
2. Connected host/OS list and one accessible durable result-store/publication boundary. Preserve first-valid accepted references independently of platform retries and retention.
3. Whether a separate finite Kaggle executable/import path is sufficient; requiring an offline platform worker would retain much more custom machinery.

### Next low-load session: WP05D-revival as a Dagu project

**Planned fit test, not executed or scheduled by this note.** The operator proposes the next low-load session ("tomorrow" in discussion). The question is not whether Dagu can run two toy commands: could WP05D-revival have been credibly expressed as study definitions and ordinary commands, without implementing another scheduler? Pin the Dagu release, agree finite wall-time/RAM/disk/concurrency budgets and identify permitted hosts before starting. Nothing here authorizes interruption of current work, real-study numerical experiments, production-state writes, market-data replication or Kaggle submission.

**Gate A — faithful expression before stress:** map WP05D-revival's actual preparation boundaries, independent work, dependency/stage barriers, accepted-prefix reuse, normal/exclusive retry profiles, finite cutoff, publication, collection and scientific validation to Dagu YAML plus named application commands. Use source contracts and metadata, not scientific values. Distinguish pre-existing commands from new application glue. Do not conceal a replacement supervisor inside a shell command or assume an existing package-level command exposes one optimization independently. Identify the smallest usable atomic boundary and its preparation/retry cost; do not invent a universal duration.

**Restart-cost clarification:** [lesson 2's recovery-session clarification](wp05d-distributed-compute-lessons.md#november-21-addendum-repeated-whole-input-hashing-and-delayed-polling) records the current call boundaries. The 144 prepared inputs total 25.75 GiB; many are unfinished work, so their retained scientific history must not be confused with completed results. Programme cache hits still fully decode/snapshot/check prepared packages before dispatch, and the supervisor traverses/loads packages again. The narrow hash repair did not remove these paths; the receipt's roughly 99-minute launch-to-first-worker delay is not a controlled speedup comparison. The target is metadata-only scheduling/completion recovery, **not** eliminating necessary input verification, result-integrity checks or first scientific acceptance. Give each Dagu task a concrete unit/input identity; invoking the existing whole-study resume driver per node would retain the problem. Account separately for construction, JSON decoding/copying, hashes, integrity checks, new scientific validation, reconciliation/collection and actual computation. The clarification used existing code/receipts only, with no new monitoring or experiments.

**Existing operating mechanisms:** remote authentication/deployment already has an operator-trusted SSH workflow; reuse it, including forwarding where appropriate, rather than inventing a new host-authentication platform. Check the concrete worker/coordinator reachability boundary without assuming SSH login alone secures an exposed Dagu API. The operator accepts a study-specific wrapper issuing Kaggle commands from Dagu instructions if needed; that glue is not a failed adoption or a reason to create another scheduler.

**Gate B — bounded native synthetic execution:** exercise the mapped shape using application-neutral fixtures, representative input sizes and controlled operational failures. Local isolated workers can establish local concurrency/lifecycle behavior; they do not certify remote Mac/Windows hosts. Actual multi-host deployment needs explicit host access/admission. Use compact metadata for the 144-input/25.75 GiB history and a bounded representative payload plus read/hash counters where sufficient; do not manufacture or scan 25 GiB merely for realism. Report that this tests the no-history-reprocessing property, not whole-study throughput. Set performance thresholds before measuring rather than declaring any result acceptable afterward.

| Question / scenario | Required evidence and pass condition |
|---|---|
| **Native Mac operation and agent footprint** | Start the pinned Mac coordinator with no VM/container. Record exact OS/architecture, binary and compressed sizes, service lifetime, config/state/credentials and ports. Determine whether each connected agent needs only the matching Dagu binary plus configuration/service definition, or any additional runtime. Application Python/native libraries remain separate. Show install/uninstall or portable deployment, including retained data, without claiming an arbitrary downloaded binary needs no setup. |
| **Atomic computations and later aggregation** | Express independent units as child runs with stable application IDs, not platform attempt IDs. Publish complete per-unit results; fail a unit and restart the parent/reducer. Aggregate the exact expected IDs only after application validation, preserving first-valid acceptance. Reordered/duplicate outputs, missing units and a successful process with invalid output must not produce false package completion. Confirm stage barriers without serializing genuinely independent months. |
| **Normal pools to one larger-memory retry** | Run multiple bounded synthetic units under normal host profiles. Inject a classified resource failure, retain completed units, and route only the failed/missing unit to a permitted larger-memory exclusive profile with bounded retries. Independent normal work continues elsewhere; no blanket serialization. Do not treat historical fixed allocations or local-only larger-memory routing as intrinsic hardware/platform limits. Only approved synthetic budgets are exercised; no actual cloud policy is changed. On the same host, an "exclusive" label is not enough: prove normal admission has drained/stopped or that shared host accounting excludes overlap. Unclassified failures must not silently trigger memory escalation. Record whether this is declarative YAML/existing commands or requires new application routing logic. |
| **Stop/restart without reprocessing 25 GiB** | Restart coordinator, root workflow and a worker separately; distinguish graceful stop from crash. Instrument payload reads/hashes and accepted-result validation. Recover from compact metadata and existing valid unit results without eagerly loading/decoding/copying/hashing the corpus merely to reconstruct scheduling/completion state, or redoing accepted computation. Instrument the producer/application iterator as well as the Dagu coordinator so eager input work cannot hide outside the scheduler. A genuinely new/retried unit may load its own input; report that cost separately. Preserve explicit remaining/failed/pending states. |
| **Add/remove workers and future policy** | Add a compatible worker while other units run and show it receives eligible work. Drain/remove one worker, then simulate abrupt loss. Observe child processes and host resources, not just UI state. Apply future thread/concurrency/profile changes without restarting unrelated jobs. Bound resubmission/duplicate cost without resetting consumed unit retry budgets or absolute deadlines under new platform attempt IDs; no retry storm, orphan accumulation or inference that heartbeat failure proves physical exit. |
| **Kaggle adapter and package limits** | Map the real submission/runtime/data/result channels and their separately verified limits. The historical demonstrated 1 MB embedded source limit is not evidence of one universal binary/data limit. Compare actual Linux-target executable/runtime sizes, compression and required files with the intended channel; keep this distinct from Dagu's 64 MiB compressed / 256 MiB extracted dependency-bundle limits. Determine whether existing finite bootstrap/submit/collect/validate commands suffice, new study-specific adapter code is needed, or a Dagu binary in the notebook is unnecessary. Never assume an offline notebook can reach the LAN coordinator. No real upload/run is implied by this check. |
| **Offline result survival and merge** | Simulate finite batch execution without coordinator access, incremental per-unit publication, termination before the final session envelope and later collection. Import complete results twice through the same application validator/publisher; retain useful units and leave missing ones missing. Finish package aggregation after local/offline results combine. Test retrievable output layout and file-count/collection behavior, not only local writes. This does not certify Kaggle's actual retrieval API or expiry behavior. |
| **Publication crash, duplicates and retention** | Race two valid differing attempts, interrupt one after publication but before scheduler acknowledgment, and retry under a new run identity. No partial canonical result or overwrite of the first accepted result. Test cleanup/retention of execution history without losing accepted study artifacts; stale input/runtime identities must not reuse old results. Keep large bytes out of step-output variables. |
| **Controller responsiveness and finite handback** | While payload transfer/validation/preparation is slow, service worker reports, collection and stop/deadline handling. Measure these phases separately from synthetic compute and restart bookkeeping. At cutoff verify whole-tree/resource behavior and saved outputs; unreachable/pending delivery remains explicit rather than falsely drained. |

**Gate C — account for every missing piece:** classify each requirement as (1) native Dagu feature/configuration, (2) existing study command, (3) new small study-specific command, or (4) new general control-plane/executor machinery. Publish the actual YAML/command map, test outcomes, measured overhead, failures and unresolved platform gaps. No additional proof archive/framework is needed; ordinary test output and source-controlled definitions suffice.

The desired result is **Dagu plus instructions for a study designer/planner**, with no Hermes software if existing study tools cover the application boundary. Planner guidance should cover stable identities, explicit dependencies, atomicity/loss bounds, profiles, durable publication, aggregation, retries, offline exchange and stop limits. Do not promise literally zero application code: Dagu does not implement the scientific calculation/validator, and its connected workers do not themselves supply a Kaggle finite-batch adapter. If a missing command is study-specific, add it at the application boundary rather than creating a generic wrapper by reflex. Reconsider a Hermes software component only for a demonstrated recurring gap that cannot reasonably stay in study definitions/commands.

If those pass with small application adapters, omit the custom Hermes coordinator, agent, control database and session protocol. If adoption requires recreating them to satisfy a specific retained requirement, identify that requirement before choosing a wrapper or returning to a custom build. No installation, dependency change, deployment, live-job control or scientific inspection was performed for this assessment.

## 11. First native Dagu trial — November 23

**Executed, bounded synthetic observations; not WP05D admission.** The operator authorized a small trial and explicitly directed its files to an ignored in-project location after an attempted outside-project cache write was denied. `/.local-trials/` was added to `.gitignore` before any fixtures/binaries were created. Trial scripts, executable, application results, logs and runtime state remain under `.local-trials/dagu-v2.27.0/`, outside source control. No installed services, Perry jobs/data, remote-host deployment or Kaggle submission were used.

### Release and setup

- Released **v2.27.0**, native Darwin/amd64, rather than the source-review checkout `v2.27.0-178-g5bf6cd741`. The GitHub release archive SHA256 matched `c34102b3d6e9225560e771e0e94ca5a172e76ff270ec7a472bd9260af0bc7b52`, and the extracted executable reported `2.27.0`.
- Archive: **65,530,594 bytes**; executable: **203,086,608 bytes**. These are Mac artifact sizes, not measurements of the Linux/Kaggle build or evidence that any Kaggle transport channel admits them.
- Coordinator/UI bound to loopback ports 50065/18080, with separate local worker homes, explicit peer token and at most two simultaneous workers, each admitting one run. No VM, container, database or broker installation. HTTP auth was explicitly disabled only in the isolated loopback trial; the initial default-builtin-auth startup correctly returned HTTP401 and its harness stopped/cleaned up before adjustment.
- Synthetic foreground Python commands used a shared **1 MiB input** and second-scale sleeps. Each application unit wrote a validated one-file candidate and atomically linked the first accepted reference, then skipped computation when that accepted reference already existed. This was trial application logic, not a built-in Dagu acceptance/cache guarantee. Application runtimes are additional to the Dagu executable.

### Observed behavior

| Check | Result / limitation |
|---|---|
| Native coordinator and distributed worker mode | Worked locally: distinct worker IDs `trial-w1`/`trial-w2`, both reporting darwin/amd64 and v2.27.0. Two independent root runs were concurrently running on different workers. This is one physical Mac, not a multi-host LAN test. |
| Brief coordinator crash/restart | SIGKILL of the coordinator followed by restart after about one second preserved the original two application PIDs and single starts. Both Dagu runs reached succeeded. This does not establish survival of an arbitrary outage. |
| Published-result reuse across fresh run identity | A new Dagu run for the already accepted application unit emitted `reused` without another input read. This demonstrates the adapter boundary; it does not measure 144-file/25.75 GiB recovery or instrument Dagu's filesystem reads. |
| Worker removal/addition | An idle worker stopped and a differently identified worker registered while the coordinator stayed up. Later units ran. Active drain/policy replacement on real remote machines remains untested. |
| Resource failure and bigger lane | A synthetic command exited with classified code42. An **explicit harness resubmission** of that application unit through a separate `big` queue completed. No actual memory exhaustion, automatic escalation classifier, larger physical allocation or native enforcement was tested. |
| Same-host exclusivity | **Not supplied by separate queues:** a normal-queue run and big-queue run overlapped on the same Mac despite respective queue limits. This reproduces the admission gap, not a successful exclusive-memory retry policy. |
| Aggregation | The application harness assembled the exact four expected accepted unit IDs after their completion. A Dagu-scheduled reducer, missing/invalid-result barrier and actual WP05D stage graph were not exercised. |
| Worker SIGKILL | In two observations the tracked foreground application PID was absent two seconds after killing its worker; no accepted result or graceful termination event was published. Coordinator metadata could still show running immediately afterward. Released-source review identifies a Unix parent-exit watchdog as a mechanism consistent with this observation; it does not establish protection of descendants that escape the original process group. |
| Longer coordinator outage | During a **105.39 s outage**, the worker logged owner-unreachable cancellation at about90 s. The tracked application PID was absent by105 s, no result had been accepted, and the restarted coordinator marked the run failed with `distributed run lease expired`. This confirms finite owner-connectivity behavior in this release, not independent offline execution. Automatic replacement was not configured/tested. |

### Failure and cleanup limits

The first failure harness incorrectly waited for a graceful completion/termination event after hard worker death and timed out. A corrected harness observed the missing child but then timed out starting another normal-queue run while failed-worker runs still held running metadata/queue slots. These are retained unsuccessful observations, not silently counted as passes or a throughput benchmark. A fresh isolated controller state was used for the long-outage check.

**Permission-sensitive cleanup remains unresolved; no further runtime attempts planned:** the long-outage log reported `Failed to stop step: operation not permitted`, followed by aborted worker state; the tracked application PID was nevertheless absent at the later observation. Read-only **v2.27.0** source review traced `Node.Stop → commandExecutor.Stop → ManagedProcess.Stop → syscall.Kill(-pid, signal)`. There is no synthetic own-process-group rejection on that path: this is an actual OS/security-layer signal denial, not an intentional Dagu safety guard. Source does not identify whether the cause is the sandbox or another OS policy. `Node.Stop` marks aborted before signaling, so terminal metadata does not prove the signal succeeded. Do not change permissions or try alternative signal mechanisms to make the test pass without operator guidance.

The worker did not exit within the harness's12 s cleanup wait (with5 s worker drain configured), and normal harness cleanup forcibly stopped its directly owned process group. Reporting/cleanup waits also exist; this timing alone does not identify the cause. All directly launched coordinator/worker processes were reaped. No alternative signaling workaround for the denied Dagu operation was attempted, and arbitrary orphan-tree cleanup remains uncertified.

**Released Unix parent-exit containment:** `internal/cmn/cmdutil/parent_exit_watcher_unix.go` starts a separate shell watchdog with a pipe. Parent death closes the pipe; absent the normal release token, the watchdog sends SIGKILL to the managed command's process group. This explains why worker death need not leave the foreground command running and is consistent with the observed missing PIDs/no cleanup events. It corrects the earlier assumption that no cleanup can act after worker SIGKILL. However, the watchdog suppresses signal errors and cannot cover descendants that leave the group; neither source nor this small trial establishes universal containment. Sources were inspected through the operator-provided Dagu agent, without modifying its checkout.

The main concurrency/reuse trial completed in **50.71 s**; the long-outage observation in **124.70 s**, including cleanup. Those are harness elapsed times, not scheduler performance claims. Trial artifacts include `report.json`, the unsuccessful `failure-report*.json`, `lease-report.json`, per-process logs, YAML and application events, all ignored. Source-controlled findings are this section; the fixtures are not a reusable Hermes implementation.

### Consequence for the adoption decision

Native Mac dispatch, short-restart continuity, small referenced units and application-owned result reuse are credible. **Instructions/YAML alone have not yet demonstrated the parallel-to-exclusive retry policy**, and long disconnection is not the connected worker mode's contract. The largest remaining questions are shared-host admission, application publication/aggregation interfaces, permission-sensitive cleanup, and a faithful mapping of WP05D's preparation/stage graph. Kaggle command glue and packaging limits remain documentary/unexercised. No decision to build a wrapper or adopt Dagu follows from this first trial.

## 12. Literal source extraction from Dagu v2.27.0

The operator means **copy selected source into Hermes and maintain it independently**, not depend on a library or follow upstream interfaces. Go's `internal/` visibility and Dagu's experimental embedding API therefore do not obstruct this approach. The relevant questions are coherent extraction boundaries, dependencies, tests, defects and maintenance cost. No source has been copied or modified; this is a read-only review of the released **v2.27.0 tag**, not the newer checkout HEAD.

Dagu is modular internally, but taking whole packages would often carry unrelated runtime/configuration vocabulary. Its public embedded engine also registers many built-in executors and is not a smaller replacement for the code we actually need. Prefer a selected mechanism plus its failure-path tests over preserving Dagu package boundaries.

| Candidate | Copy/adapt verdict | Boundary and cautions |
|---|---|---|
| **Durable no-replace publication** | Highest-payoff small extraction | `internal/cmn/fileutil/fileutil.go`: `WriteFileAtomicExclusive`, `WriteFileAtomic`, `ReplaceFileDurable`, `RemoveFileDurable`, `WriteJSONAtomic`; plus the narrow Unix replace/sync helpers. Core roughly100 lines plus platform helpers, using standard-library temp files, sync, hard-link no-replace installation and directory sync. Extract only needed functions, not the package's cache/log/encoding utilities. Same-filesystem and filesystem durability assumptions remain explicit. This is a primitive for canonical commitment, not scientific validation or an atomic multi-file result set. Adapt `atomic_test.go` contention/existing-file/publication tests. Do not take the artifact-handler overwrite semantics instead. |
| **Mac process lifecycle and parent-exit watchdog** | Worth copying/adapting if the implementation needs it | Narrow slice of `internal/cmn/cmdutil/{lifecycle.go,lifecycle_unix.go,parent_exit_watcher_unix.go,cmd_unix.go,termination.go}`, with only necessary signal constants. Several hundred lines and focused tests, not merely a `Kill` wrapper. Retain process-group setup, pipe-based watchdog, idempotent release and ownership/lifetime semantics; strip unrelated shell parsing or generic control vocabulary. Propagate signal errors, bound cancellation waits and do not normalize the observed EPERM into success. Escaped process groups and silent watchdog kill errors remain limitations. Useful tests include `TestManagedProcessForceStopTerminatesCommand`, `TestManagedProcessReleaseIsIdempotent`, `TestStartManagedProcessCleansUpAfterContainmentFailure`, `TestParentExitWatcherTerminatesChildWhenParentExits` and `TestParentExitWatcherIgnoresInheritedShellTimeout`. Native containment is still uncertified. |
| **Backoff helpers** | Little reason to copy | `internal/cmn/backoff` has small policy/jitter code but its retry wrapper imports Dagu logging. A tiny local loop or independently chosen upstream helper is simpler than carrying those dependencies. Operational backoff is not a durable unit retry/escalation budget. |
| **DAG planning/retry runtime** | Do not extract wholesale | `internal/runtime/plan.go` depends on Dagu IR, nodes and persisted step state; the node/runtime dependency fanout pulls much of the engine. Its basic cycle traversal is only roughly30 lines, so importing the surrounding model does not save work. Independent units plus later aggregation may eliminate most graph machinery. Use cycle/dependency/retry test scenarios as requirement input rather than carry Dagu's state types. |
| **Worker/coordinator RPC, leases and persistence** | Do not extract wholesale | Worker/client/remote-handler components total thousands of lines with substantial config, logging, IR, lease, protocol conversion, registry and runtime coupling. The protobuf schema encodes Dagu's root/child attempts, snapshots, status and provider cleanup. Copying this is adopting much of the architecture we are considering replacing. Learn from stale-claim, ambiguous dispatch and rolling-replacement tests; design only the retained Hermes contract. It supplies neither the missing same-host exclusive admission nor our desired coordinator-independent lifetime unchanged. |

There are no hidden special libraries behind the two leading Mac mechanisms: their core uses `os/exec`, context, process-group signals, pipes, temp files, `Link`/`Rename` and file/directory sync. Upstream packages used elsewhere by Dagu—such as `gofrs/flock`, `fsnotify`, `gopsutil`, `x/sync` and `robfig/cron`—can be evaluated independently **if a concrete need remains**, rather than copied through Dagu. Their licenses/versions need independent review before adoption. File locks are not a scheduler, metrics are not enforcement, and existing SSH deployment should not be replaced merely because Dagu contains an SSH executor. Hermes currently has no implementation; this is not a claim that it already has retry/queue/process primitives.

**License boundary:** Dagu's `LICENSING.md` and the candidate file SPDX notices identify **GPL-3.0-or-later**; no special copying/embedding exception was found for these candidates or their tests. Moving, renaming and independently maintaining copied source does not remove those conditions. Private use and distribution are different questions; choose Hermes's licensing/distribution policy before taking code and preserve applicable notices. This is not a finding that extraction is forbidden or that every separately communicating application must use Dagu's license. No licensing choice is inferred from the request to investigate reuse.

**Recommendation:** shortlist only publication and native lifecycle/watchdog source plus selected tests. Confirm the required Hermes interfaces and licensing decision before copying. Do not begin a fork, import the graph engine, or recreate Dagu's worker protocol merely to reuse those small components. The original native trial's unresolved signaling denial remains a blocker to certifying copied lifecycle behavior, not a reason to conceal it in an abstraction.

## 13. Design-review provenance

Historical context for the current [design](design.md), not a competing architecture or operating procedure. Current delivery work belongs in the [implementation plan](implementation-plan.md).

During review the operator recalled D1 and D2 preceding a result-dependent D3 and asked whether this explained the earlier staged-registration proposal. The original design session inherited staged registration from the discovery sketch; it did not establish a scientific requirement to add work to the same live scheduler run or compare that approach with separate fixed submissions.

An explicitly authorized read-only interview with WP05D revival coordinator session `01a1d147-797a-720b-ac19-f3b81f4f5415` clarified its approved design/handoff context:

- D2 chooses from a predeclared finite menu and freezes finalists, auxiliary applicability and the comparison family before D3. The realized branch and assigned keys depend on results, not arbitrary new scientific definitions.
- No scientific requirement for D3 to share a live scheduler submission was identified. Separate fixed submissions can reference accepted earlier results and freeze artifacts under one logical assay.
- Routine authorized phase continuation must be unattended and deterministic. Replacing dynamic registration with a human/LLM forwarding step would not satisfy that requirement.
- The roughly 60-hour review was external human log inspection, not an execution cutoff or approval timer.
- In the coordinator's handoff context the full D phase loop remained future application integration. Existing numerical kernels/probes were not proof of that loop. The interview did not inspect or establish subsequent shipped behavior or actual D1/D2/D3 execution.

The supporting contracts are Perry's [COMPUTE.md](../../perry/root/docs/COMPUTE.md), [D implementation plan](../../perry/root/docs/09_wp05d_implementation_plan.md) and [revival amendments §3](../../perry/root/docs/research/wp05d-revival-amendments.md#3-stopping-freezes-and-inference-bookkeeping). Historical motivation and subsequent execution are not fully verified; any further consultation with the other designer remains deferred unless separately authorized. The interview authorized no code changes, live process inspection or job control.

Other review clarifications placed in the current design include managed Kaggle execution rather than manual exchange as the main operating path, automatic approved resource retries, first-valid acceptance without conflict pauses, one supervised coordinator and reversible packaged agent installation. These are current contracts in the design; the review chronology is not maintained in the README. Dagu reuse was clarified as optional component-level evidence, not a required platform-selection milestone.

## 14. Public Kaggle software/API investigation — November 23

Read-only software-source evidence for the future S7 adapter, not an account probe, provider trial,
capacity entitlement or deployment qualification. No credentials, datasets, notebook payloads or
Perry files were accessed. The investigation inspected the official CLI at
[`ad776d4`](https://github.com/Kaggle/kaggle-cli/tree/ad776d4dddb30467523e64d245c795e4c7fbe394)
and SDK at [`6b2aeef`](https://github.com/Kaggle/kaggle-sdk-python/tree/6b2aeef1709a65d633f2bccc8e5584c9bee49669).
These are source observations; unproved service guarantees remain unproved.

- The inspected SDK uses JSON POST RPCs under
  `https://api.kaggle.com/v1/kernels.KernelsApiService/` for `SaveKernel`, `GetKernel`,
  `GetKernelSessionStatus`, `ListKernelFiles`, `ListKernelSessionOutput` and `ListKernels`.
  Legacy endpoint strings in generated types are not the current transport implementation.
- `SaveKernel` has no native request-id/idempotency/create-if-absent field. Repeating a push can
  create another version/run. Use one unique planned slug per session, persist intent before
  dispatch, and reconcile metadata/source/session token/input identities to an exact version.
  A lookup miss/404 has no documented consistency guarantee and does not authorize resubmission.
- Save responses can omit `versionNumber`; the CLI may still print success. It also warns rather
  than fails for invalid/dropped source arrays. Exit zero therefore proves neither exact execution
  identity nor that every required input was attached. Retain ambiguity after possible dispatch.
- Version-pinned CLI reads use `owner/slug/N`; the inspected code sends version label `vN`.
  Tracking and collection must retain exact owner, slug, kernel ID and version, not latest-slug state.
- Explicitly set private notebook, CPU-only accelerator flags and internet policy. In this snapshot
  the CLI's internet default conflicts with metadata documentation; do not rely on defaults.
  Notebook privacy does not make its inputs private.
- Raw status enums include queued, running, complete, error, cancel-requested, cancel-acknowledged
  and new-script. Source declarations do not establish full-tree termination or output-finalization
  guarantees. Cancel-requested is not terminal evidence; no live cancellation capability is adopted
  merely because an endpoint exists.
- Output listings are paginated names/sizes or signed URLs, not provider SHA256 identities. The CLI
  saves files sequentially; a later HTTP429 can raise after earlier files were retained. Keep each
  independently verified file, refresh listing/URLs and retry missing members. Neither an exception
  nor an empty listing means no usable results/final inventory. Live incremental availability before
  completion was not established by the inspected sources.
- Notebook documentation describes saved `/kaggle/working` output, clean Save-and-Run sessions,
  reuse of saved outputs as later inputs, and a CPU session ceiling. These are not guaranteed account
  capacity or replacement availability. Exact source-version attachment semantics and output survival
  after failures/timeouts remain qualification questions; use immutable authorized source identities
  and Hermes manifests, not vanished container-local caches.

The smallest useful fake-provider boundary is submit (exact/rejected/ambiguous), planned-slug lookup
(absent/unknown/exact match/conflict), exact-version raw status plus qualified terminal evidence,
paginated output listing and individual streamed download. Hermes owns reservations, original
bounds and partial verified retention; this is not a second scheduler. Before real provider release,
qualify ambiguous-submit visibility/matching, termination versus output finalization, and exact
private saved-input binding. Current [design §12](design.md#12-finiteoffline-batches) remains the
operating contract; this dated evidence does not authorize cloud execution.

### Exact readiness and cursor follow-up — November 25

A bounded follow-up reused the same pinned public CLI/SDK, without account calls or provider trials.
The inspected dataset status RPC accepts only owner/slug and returns only status, not a version.
The CLI's JSON combining status with `current_version_number` performs two separate RPCs; it is not
an atomic exact-version readiness observation. Create/version success says the dataset is being
created, while `READY` is a separate state. Exact-version file listing/download and manifest
verification can establish readable expected bytes, but do not by themselves establish the exact
input version mounted by a notebook. The inspected notebook `dataset_sources` documentation does
not settle version attachment semantics. Real staging must establish that binding rather than
promoting upload acknowledgment or latest-slug readiness into execution permission.

The kernel status/output APIs accept an exact version label, but the inspected public surface does
not guarantee durable snapshot ordering or page-token stability while output changes. A real adapter
must keep every read bound to the exact execution and recover expired/ambiguous listing cursors
without discarding already verified results; empty/error listings are not complete inventories.
Neither terminal kernel status nor cancellation acknowledgment establishes whole-environment exit.
The client HTTP transport supplies no native submission-idempotency guarantee, and a notebook
metadata response does not independently supply an exact recovered execution version. A unique slug
and embedded token are correlation evidence, not server-side deduplication or proof of noncreation.
These limitations do not invalidate local fake-provider tests, but their qualified outcomes cannot
be copied into a real provider without matching evidence. See the current operating contract in
[design §12](design.md#12-finiteoffline-batches).

Additional pinned references:

- [Dataset status request/response](https://github.com/Kaggle/kaggle-sdk-python/blob/6b2aeef1709a65d633f2bccc8e5584c9bee49669/kagglesdk/datasets/types/dataset_api_service.py#L1927-L1995) and [exact-version file listing](https://github.com/Kaggle/kaggle-sdk-python/blob/6b2aeef1709a65d633f2bccc8e5584c9bee49669/kagglesdk/datasets/types/dataset_api_service.py#L1998-L2095)
- [CLI two-RPC dataset status](https://github.com/Kaggle/kaggle-cli/blob/ad776d4dddb30467523e64d245c795e4c7fbe394/src/kaggle/api/kaggle_api_extended.py#L5695-L5753)
- [Dataset lifecycle states](https://github.com/Kaggle/kaggle-sdk-python/blob/6b2aeef1709a65d633f2bccc8e5584c9bee49669/kagglesdk/datasets/types/dataset_enums.py#L3-L12)
- [SDK HTTP request preparation](https://github.com/Kaggle/kaggle-sdk-python/blob/6b2aeef1709a65d633f2bccc8e5584c9bee49669/kagglesdk/kaggle_http_client.py#L82-L140)

Software references:

- [CLI push and input/default handling](https://github.com/Kaggle/kaggle-cli/blob/ad776d4dddb30467523e64d245c795e4c7fbe394/src/kaggle/api/kaggle_api_extended.py#L7289-L7488)
- [CLI output retention/download path](https://github.com/Kaggle/kaggle-cli/blob/ad776d4dddb30467523e64d245c795e4c7fbe394/src/kaggle/api/kaggle_api_extended.py#L7635-L7753)
- [CLI exact-version conversion](https://github.com/Kaggle/kaggle-cli/blob/ad776d4dddb30467523e64d245c795e4c7fbe394/src/kaggle/api/kaggle_api_extended.py#L10021-L10055)
- [SDK transport service](https://github.com/Kaggle/kaggle-sdk-python/blob/6b2aeef1709a65d633f2bccc8e5584c9bee49669/kagglesdk/kernels/services/kernels_api_service.py)
- [SDK typed request/response records](https://github.com/Kaggle/kaggle-sdk-python/blob/6b2aeef1709a65d633f2bccc8e5584c9bee49669/kagglesdk/kernels/types/kernels_api_service.py)
- [SDK status enums](https://github.com/Kaggle/kaggle-sdk-python/blob/6b2aeef1709a65d633f2bccc8e5584c9bee49669/kagglesdk/kernels/types/kernels_enums.py)
- [Notebook metadata](https://github.com/Kaggle/kaggle-cli/blob/ad776d4dddb30467523e64d245c795e4c7fbe394/docs/kernels_metadata.md) and [notebook documentation](https://www.kaggle.com/docs/notebooks)

## 15. Operator-referenced grouped Kaggle adapter — November 24

The operator reported a rebuilt Perry adapter running five notebook sessions with four package
workers per notebook, and supplied session `01a20dd0-5bca-736b-9b72-c00ceba86c0e` for engineering
context. This follow-up used that stored transcript only: no Perry repository inspection, agent
contact, study-data access or provider operation. These are reported/recorded observations, not an
independent qualification of the current Perry deployment or Hermes.

- Session concurrency and package-process concurrency are separate ceilings, not occupancy targets.
  The transcript describes finite, non-refilled notebooks, partial batches, and install/build once
  per notebook. It reports a synthetic five-by-four overlap demonstration, not permanent entitlement.
- Reported normal sampled guards were 6 GiB per whole-package process tree and 26 GiB per notebook
  including overhead, with one numerical-library thread per worker. They are neither hard-memory
  certification nor Hermes policy defaults. A sufficient oversized retry exclusively occupies its
  notebook, not the whole fleet.
- A startup-wide inherited-session completion barrier was identified; its removal was reported as
  proposed rather than shipped. Retaining uncertain owners must not create an unrelated global
  completion dependency when independently approved capacity remains.
- Upload/acknowledgment/collection failure lessons belong in
  [the Perry compute lessons](wp05d-distributed-compute-lessons.md#november-24-adapter-follow-up).
  This transcript does not establish precise cold-host inventory-before-execution ordering, resolve
  the pending Hermes offline-admission decision, or qualify Linux/container enforcement.

## 16. First authorized private Kaggle environment probe — November 27

One private CPU-only, internet-disabled synthetic script ran as
`standingtiger/hermes-probe-19ab81457e9a/1`, using isolated official CLI 2.2.5
with its missing `six` dependency supplied through uv. No study data, application workload,
finite bundle or controller service was used. The provider timeout request was 120 seconds;
the script's 60-second work cutoff allowed child joining/finalization afterward, not a
hard whole-process or notebook-exit guarantee.

- Input preparation eventually created private dataset
  `standingtiger/hermes-env-19ab81457e9a` with only the agent and synthetic marker. Interrupted
  uploads were reconciled through this invocation's incomplete resumable state before resuming.
  The server rejected `copyright-authors`; `other`, preserving existing software/dependency
  licenses without a new grant, was accepted. It also rejected a notebook title already used
  by the dataset; a distinct notebook title/slug succeeded.
- The script failed at opening the assumed pre-existing `/kaggle/temp` (`FileNotFoundError`,
  errno 2), before mounted-input verification or agent execution. This does not establish
  whether explicitly creating that directory is supported. Saved `/kaggle/working` output
  worked: the exact-version 40-byte canary was checked against its expected bytes/hash, and
  the 356-byte `FAIL` diagnostic was retrieved. The diagnostic reported owned cleanup released.
- The SDK-decoded representations of the two output RPCs differed: `ListKernelFiles`
  reported basename-only entries with sizes 891/908; `ListKernelSessionOutput` retained
  nested saved names and signed URLs at `https://www.kaggleusercontent.com`, without sizes.
  Actual downloaded payloads were 40/356 bytes. These are SDK-normalized observations, not
  captures of the literal HTTP response bodies. They do not qualify the current adapter's
  path/exact-byte inventory or its separate `DownloadKernelOutput` redirect operation. Do not
  join by basename, invent sizes or assume SDK normalization matches the strict wire decoder.
- Kaggle acknowledged deletion of both owned notebook and dataset. All local synthetic input
  copies, source, metadata, downloaded outputs and temporary launcher/logs were removed; the
  two owned SDK resumable-state files were absent. Only this short result summary is retained.
  Logical deletion is not evidence of physical backing-store erasure or external-slot release.

Mounted input/version binding, Linux agent execution, finite SDK/application behavior, resource
limits, whole-environment termination and reusable capacity remain unqualified. Saved-output
retrieval from this one failed script does not guarantee survival for every failure mode.

### Explicit-leaf and literal-wire follow-up — November 27

A second private CPU-only, internet-disabled script (`standingtiger/hermes-wire-54b1286f52fb/1`)
used no dataset, agent or application. Exclusive leaf creation beneath existing `/kaggle` and
`/kaggle/working`, private/metadata write-and-remove checks, and saved output succeeded. The
unchanged bootstrap helper reopened those exclusively pre-created leaves; this did not exercise
its creation branch. Two distinct nested `a/canary.txt` and `b/canary.txt` payloads (51 bytes each)
and the 518-byte `PASS`/cleanup-`PASS` diagnostic were downloaded and verified.

Literal HTTP captures, with only explicit sensitive spans redacted, confirmed:

- Exact-version `ListKernelFiles` returned duplicate basename-only `canary.txt` entries with
  numeric sizes 893 and a diagnostic size 906, not the downloaded 51/518-byte payload lengths.
- `ListKernelSessionOutput` returned full saved-root-relative `fileName` paths, signed `url`
  fields and a string `log`; sizes and `nextPageToken` were absent. Requests used `userName`,
  `kernelSlug`, `versionLabel: "v1"` and `pageSize`.
- `DownloadKernelOutput`, with `ownerSlug`, `kernelSlug`, `versionNumber: 1` and the full saved
  relative `filePath`, returned HTTP302. A fresh same-version request followed by a separate
  unauthenticated, cookie-free TLS GET to `https://www.kaggleusercontent.com` returned the exact
  expected 51 bytes, `Content-Length: 51`, without content encoding. Signed URLs were not logged.

Kaggle acknowledged deletion of this notebook; the temporary authorization snapshot, program,
helper, downloaded files and redacted capture records were removed after minimal regression
shapes were transcribed. These observations justify correcting the path/optional
length adapter contract, not guessing basename joins, treating absence as zero, or weakening
canonical blob digest/size checks. They do not qualify finite/managed execution, mounted inputs,
Linux agent/runtime behavior, resource limits, whole-environment exit or reusable capacity.

### Mounted input and executable-mode probe — November 27

The third private CPU-only script (`standingtiger/hermes-agent-6211fcb7a017/1`) attached only
its fresh synthetic input dataset. A bounded one-off metadata walk found one marker under
`/kaggle/input/datasets/standingtiger/hermes-input-6211fcb7a017`; this observed path is not a
universal mount default or a production discovery/approval mechanism. Held-descriptor checks
verified the exact 112-byte marker and 15,800,293-byte agent SHA256 identities.

The mounted agent had mode `0666`, with no executable bits. The script rejected it at its
executable-mode guard (`PermissionError`, errno 13), **before attempting to start the agent**.
No chmod, copy or alternate-execution fallback was used. This establishes neither a filesystem
`noexec` flag nor whether the mode's writable bits confer write access on the mount. No Go build
metadata, Linux execution, ISA, finite SDK, application or termination qualification resulted.

The 67-byte canary and 599-byte failure diagnostic were downloaded and verified; owned private
cleanup reported `PASS`. Kaggle acknowledged deletion of notebook and dataset. All local input
copies, source, metadata, staging helper, phase-only log and downloads were removed; the two
owned SDK resumable-state files were absent. The next deployment correction must explicitly
provide any executable copies and account for their physical bytes before writing them—not
silently enlarge the metadata allowance or treat a runtime failure as permission for a fallback.

## 17. First real finite synthetic Kaggle computation — November 28

One separately authorized private CPU-only, internet-disabled notebook ran as
`standingtiger/hermes-compute-83719c1e101e/1` (kernel `147952736`). It replaced the
unsubmitted installed-agent-only probe: no separate version-only job was launched.
The local controller sealed one unit through its ordinary authenticated submission and
fixed-profile planning APIs. The generated Python bootstrap deployed the Go agent and
Go synthetic application, then ran the existing finite executor. No controller or
credentials were shipped to Kaggle; this was not a Python study or a Perry integration.

- Private input dataset `standingtiger/hermes-input-83719c1e101e` contained the verified
  15,800,293-byte agent, 3,348,218-byte Linux synthetic runtime and 112-byte marker.
  A single ZIP upload expanded to the expected `blobs/<runtime-digest>` hierarchy;
  readiness and the listed filenames/sizes were checked before sealing. The generated
  source was 21,426 bytes, SHA256
  `d1842593767c84c113fa8e5319662ec06ad062924d1e16423c656b96de105aed`.
- The synthetic controller configuration declared four CPU cores, 512 MiB RAM and
  32 MiB spool, including a 24 MiB baseline with a 20 MiB executable/metadata
  deployment portion and an 8 MiB assignment allocation. Original stop/terminate/
  handoff offsets were 120/180/300 seconds; the provider timeout request was
  120 seconds. These test-specific values are not measured quotas, operator
  production policy, hard-enforcement evidence or production defaults.
- Unit `tiny-83719c1e` computed SHA256 of `unit_id + ":" + spec_digest`. Its
  183-byte result contained the precomputed expected value
  `b84dbb023e2ca978a775fa5e4d42e2c07dda83fea3dd73557e551b1bf72bcb18`.
  Exact-version official CLI retrieval obtained the result blob, bundle, candidate
  and genuine SDK final. The final recorded process start, completion of the sole
  unit and positive member quiescence, with no interrupted or never-started units.
- Ordinary `ImportFiniteDirectory` durably acknowledged the raw candidate and final;
  the native application validator then accepted the result. Final status was one
  unit, one acceptance, quiescent, zero validation failures/conflicts/uncertain
  assignments. The validator loop was canceled/joined and the local controller closed.
  The managed notebook slot remained held and execution-terminal false: member
  completion did not manufacture whole-notebook termination or reusable capacity.

This demonstrates one real agent-backed finite computation and canonical result acceptance.
Staging, submission and retrieval were operator-mediated; it does **not** qualify the
assembled automatic managed service, rollover, Python/Perry applications, mounted-version
semantics, hard limits, failure recovery or whole-environment termination. The observed
mount and writable paths apply to this fixture, not a general discovery/default policy.

Kaggle positively acknowledged deletion of the owned notebook and dataset before the
pause. During the subsequent cleanup-only release, the remaining owned local source,
helpers, configs, controller catalog/database, logs and downloaded output were removed.
The larger input copies/archive had already been removed. Original `dist` build artifacts,
historical service trials/settings, shared caches and unrelated files were preserved.
Discarding this isolated test database is not a session-slot-release mechanism or a
production-state purge procedure. Only this factual summary remains as trial documentation;
logical cloud deletion does not prove physical erasure or external capacity release.

### Architecture lesson and pause boundary

Reusing the Mac Go executor on Kaggle was an implementation choice, not a Kaggle
requirement. The coordinator pursued its deployment problems without first establishing
why a notebook that runs Python and writes result/completion files was insufficient.
That added probes, implementation work, time and cost contrary to the explicit simplicity
instructions. The successful computation proves feasibility, not necessity of that runner.
A notebook-only backend can be considered without discarding the controller or job/result
contracts; it is not implemented or selected by this trial. Current behavior and the open
runner choice are recorded in [design §12](design.md#managed-finite-sessions).
The operator subsequently limited authority to cleanup/documentation, not more execution
or implementation. The trial does not authorize another run, a backend rewrite or Perry access.

## 18. Ordinary Python study on Kaggle — November 29

The operator released private synthetic Kaggle tests while the study was idle; no Perry
code, study data or sibling-project contact was used. The first test ran the unchanged
`examples/python-study/study.py` and its eight-row CSV directly, without an agent or
controller, in `standingtiger/hermes-python-cbdd4b691272/1` (kernel `148385372`).
Its 12,308-byte source embedded and verified the exact application/input bytes. It used
Kaggle's existing `/usr/bin/python3` (CPython 3.13.18) and NumPy 2.1.3, with no installer
or interpreter copy.

Exact-version retrieval returned a 347-byte result and 718-byte environment record.
An independent analytic check accepted coefficients approximately `[1.5, 2, -0.5]`,
residual sum of squares `1.25`, RMSE `sqrt(5/32)` and weighted prediction sum `108`,
using absolute/relative tolerance `1e-10`. Result identity, SHA256 and length matched;
private-file cleanup reported true with no errors. Notebook deletion was positively
acknowledged. The declared 31,815-byte owned-payload bound is not a platform filesystem,
memory or lifetime quota. These environment observations apply to this test, not a
universal image/path/version guarantee.

This establishes that the ordinary Python calculation works on that Kaggle environment.
It does not implement a notebook-only Hermes backend or prove the managed lifecycle.

### The same Python study through the existing finite runner

A second test, `standingtiger/hermes-python-e0a41bf00664/1` (kernel `148386646`),
ran the same calculation through the unchanged Go finite agent and ordinary controller
submission/sealing/import/validation APIs. The controller was closed during remote execution.
A standard 3,528-byte Python zipapp contained the unchanged study and native application
adapter, plus a small entrypoint requiring Python 3.13 and NumPy 2.1.3 before readiness.
Its absolute `#!/usr/bin/python3` shebang selected Kaggle's interpreter in place. Only the
code archive and the already verified 15,800,293-byte Go agent were deployed executable;
no interpreter, virtual environment or numerical dependency was copied or installed.

The newly owned private input dataset supplied that archive and the 87-byte CSV as blobs.
Readiness and exact paths/sizes were checked before a fresh one-member seal. The original
CPU4/512-MiB-RAM/32-MiB-spool test policy included a 24-MiB baseline, 20-MiB deployment
portion and 128-MiB-RAM/8-MiB-spool unit allocation. Stop/terminate/handoff offsets were
120/180/300 seconds; the provider timeout request was 120 seconds. These are test-specific
provisioned allowances, not observations, hard quotas or production defaults.

The generated 22,498-byte source ran the application archive as an executable, including
under the agent's clean child environment. Exact-version CLI retrieval obtained the genuine
SDK bundle, candidate, member final and 347-byte result. That result was byte-identical to
the direct Python result (SHA256 `5f62c9e322994438833ba26af487f53eaf5f4823816d27454ad214e79f44193b`).
Ordinary finite import acknowledged the raw candidate and final; independent analytic checks
and the native stdlib application validator accepted one unit. Final status was quiescent
with zero validation failures, conflicts, uncertain assignments, exhaustion or data loss.
The member final did not release the external notebook slot or claim whole-environment exit.
Notebook and dataset deletion were positively acknowledged. After factual transcription,
all disposable local material from both tests was removed, including source, helpers,
archive/input copies, downloads and the closed isolated controller database/catalog.
The independently owned next managed test retains its own runtime copy; original build
artifacts, permanent examples and shared caches were preserved. Discarding this isolated
test database is not a production session-slot-release or state-purge procedure.

This qualifies one supplied Python/NumPy application with that observed environment through
manual finite exchange. It does not select the Go agent as necessary, establish arbitrary
Python/Perry compatibility, prove an automated managed-service lifecycle or qualify quotas,
termination, capacity reuse or image/version portability.

### First automatic managed attempt: submitted work, lost creation hint

The separately authorized managed test used a fresh owner/source pin and private notebook
`standingtiger/hermes-managed-3516f93f5b09/1`. The real Go HTTP service created and ran the
job, but retained neither a candidate nor verified execution reference; it stayed in
`submit_intent` until the 240-second local bound. It did not resubmit. Repeated operation
revisions were local resolve attempts with no known candidate, not proof of repeated remote
requests. The provider reported that exact version complete.

Exact-version operator retrieval recovered the genuine SDK output. Ordinary finite import
and the independent native validator accepted its correct 347-byte result, identical to the
two preceding results. This was **manual salvage**, not automatic managed-service success.
The notebook was positively delete-acknowledged. Its input dataset remains in use for the
next independently sealed test; no old assignment window or notebook slot was renewed.

Source inspection identified an unnecessarily exclusive creation-hint condition: the
client required `SaveKernel.ref` to equal `owner/slug`. A first optional-empty-ref/URL
hypothesis passed local tests but did not repair the next actual managed attempt,
`standingtiger/hermes-managed-168ecf1a12eb/1` (kernel `148392394`). A bounded, protected
literal response capture on that real calculation established the actual shape:
`ref` was `/code/standingtiger/hermes-managed-168ecf1a12eb`, alongside its exact canonical
`https://www.kaggle.com/code/...` URL, integer version 1 and positive kernel ID. The first
attempt's unrecorded reply is not retroactively claimed to have this shape. The speculative
empty-ref branch was discarded in favor of the observed exact path/URL pair; the original
full `owner/slug` form remains compatible.

A single exact-version, read-only `GetKernel` call then matched the original pinned source
byte-for-byte, with explicit private/CPU/internet flags, correct input and version. It
exposed a second supported wire value: the default CPU `machineShape` was the literal
string `None`, rather than the client's expected empty string. This does not permit other
shapes or infer absent false flags. These two observed forms are the basis of the narrow
codec correction and generic regression fixtures; source/privacy/input/version checks still
must independently succeed before a creation hint becomes verified execution.

The second managed attempt also did not collect automatically. Its genuine output was
retrieved from exact version 1 and manually imported/accepted, again with the identical
347-byte result. Notebook deletion was positively acknowledged. Both failed managed tests
retained their source pins, original deadlines and held external-slot bookkeeping; neither
was silently renewed or resubmitted. The input dataset remains for a fresh independent
qualification owner, not as proof of recovered/reusable notebook capacity.

### Verified managed execution, recovery and clean confirmation

The next independently sealed owner, `standingtiger/hermes-managed-04c94f690c2a/1`,
successfully submitted and verified its exact private version/source with the corrected
Save/Get metadata handling. Collection initially rejected a fresh redirect whose origin
was `https://www.kaggleusercontent.com:443`; the configured allowlist omitted the explicit
port. Only the local transport approval was corrected. Reopening the same controller with
the original source pin/execution and unchanged assignment bounds then automatically
collected genuine raw/final output and accepted one quiescent numerical unit. No new Save,
manual import, source rerender or deadline renewal was performed for that recovery.

A fresh confirmation, `standingtiger/hermes-managed-c90882576ecf/1`, exposed an early-status
edge: the client rejected an omitted status field. The official SDK response defaults to
queued, so a valid object may omit that field. The original startup body was not captured;
no particular literal body is claimed as observed. The correction preserves omission as
raw unknown/nonterminal, while continuing to reject non-object/malformed envelopes and
remote errors. The same verified owner/source/execution then recovered and automatically
collected/validated its existing result without resubmission or changed rights.

Finally `standingtiger/hermes-managed-8cb5d5178ab5/1` (kernel `148398389`) passed a clean
managed-library run from its original fresh seal through automatic Save, exact source/private/
input/version correlation, status/output observation, bounded downloads, canonical blob/
candidate/final ingress and independent native application validation. The helper completed
in 24.2 seconds with one accepted/quiescent unit and zero validation failures, conflicts,
uncertain assignments, exhaustion or data loss. No operator Save, retrieval, import or
resume was used for this run; only the private input dataset had been staged/qualified
upfront. Its 22,498-byte source remained pinned at
`5c2476e3932ac920865ab34f1b70d03baecdfdce254f504c2db963f338c927ca`.
The automatically collected 347-byte result was identical to the direct baseline.

All successful member finals left external notebook-slot bookkeeping held and execution-
terminal false. Raw completion, collection success and logical deletion were not promoted
to whole-environment exit or reusable-capacity evidence. The clean run qualifies one supplied
Python/NumPy application through the existing agent-backed library service, not installed
controller-CLI service operation, automatic dataset staging, arbitrary Python/Perry workloads,
rollover, hard quotas, broad failure recovery or unattended capacity replacement.

All remaining owned notebooks and the reused private input dataset received positive delete
acknowledgments. Protected authorization snapshots were removed; the original account token,
permanent examples, build artifacts and shared caches were not altered. All remaining owned
local trial source, helpers, controller databases/catalogs, input/archive copies, downloaded
output, CA snapshots, captures and logs were removed after factual transcription. This
isolated-test cleanup is not a production metadata-purge or external-slot-release mechanism.
Source correctness review was clear; final build/lint, focused HTTP-provider regressions, the full Go suite
(fresh controller 180.409 seconds) and the explicit six-case Python/native integration check
passed. Earlier managed failures remain failures/manual salvage, not retroactively counted
as clean automatic successes.

## 19. Normal controller and operator CLI qualification

After the network outages, the operator renewed the staged qualification. The existing private
`standingtiger/hermes-input-d452547c60aa` dataset was READY, with the same independently staged
15,800,293-byte agent, 87-byte CSV and 3,527-byte Python zipapp. No previous notebook submission
or sealed controller owner existed for this namespace. The retry did not duplicate an ambiguous Save.

A coordinator-owned, bounded driver used only the real compiled `hermes-controller` and `hermes`
commands plus contract types and standard-library fixture/TLS handling. It did not open the
controller library, edit SQL, call the provider directly, reconstruct source or import results manually.
The normal controller startup now accepts the existing runtime, validator and profile identities
and ordered literal validator arguments, retaining the old synthetic defaults.

One actual invocation completed successfully (31.3 seconds of tool wall time, including driver
compilation). Its operator sequence was:

1. Start the normal controller; upload the CSV and zipapp with `hermes artifact-put`, use the
   returned descriptors and submit the one-unit Python regression.
2. Gracefully stop and wait for exit zero. Restart the same root with the existing CPU planning
   approval. Invoke `hermes kaggle-cpu-plan` once with fresh original deadlines; validate its full
   bundle envelope. There were 119 seconds left before its original stop-new-work deadline.
3. Gracefully stop and wait for exit zero. Restart the same root with **service configuration only**,
   not planning configuration. The production service performed Save, exact correlation,
   collection and canonical ingress for `standingtiger/hermes-cli-d452547c60aa`.
4. Poll normal `hermes status` until `units:1`, `accepted:1`, `quiescent:true`, with zero validation
   failures, conflicts, uncertain assignments, exhaustion and data loss. The ordinary Python
   application was checked by its independent native analytical validator. Its collected result
   was 347 bytes, SHA-256 `5f62c9e322994438833ba26af487f53eaf5f4823816d27454ad214e79f44193b`,
   identical to the direct and managed-library baselines.
5. Gracefully stop and wait for exit zero, then run the compiled offline
   `hermes-controller check-quiescence`: state `quiescent`, unresolved local children zero, exit zero.

Source review caught one qualification-driver error before execution: pending retained validation
is normal progress, not a failure. Only that false abort predicate was removed; actual failure checks
and the total bound remained. Production code did not gain an error-swallowing retry mechanism.

This is **foreground compiled-command proof**, not installed launchd-service or physical-host/LAN
qualification. Operator status does not expose every SDK acknowledgment/source-pin detail, and
local quiescence does not prove external notebook exit or reusable external capacity. The Go agent
remained in the Kaggle execution path, using the image's existing Python/NumPy environment.

The owned notebook and input dataset both returned explicit successful deletion acknowledgments.
The temporary authorization snapshot was removed immediately after the run; after factual
transcription, all owned local source/helpers, input/archive copies, TLS/CA material, logs and the
closed isolated controller database/catalog were removed. Original build artifacts, permanent
examples, the account token, shared caches and historical service settings were preserved.
Logical deletion is not physical-erasure, notebook-termination or capacity-release proof; discarding
an isolated test database is not a production state-purge or external-slot-release procedure.

## 20. Automatic input staging: public-source investigation

This investigation made no account/provider calls or uploads. At its start, the supplied-input
service performed no dataset upload: setup required qualified input and rendered/pinned source
before `Provider.Stage`, which checked that supplied authority. An upload method alone could not
resolve that ordering. These findings informed the later checkpointed Stage/factory and explicit
service integration now described in the current design/development documents; this source
investigation itself established no live automatic-staging qualification.

CLI `kaggle==2.2.5` declares `kagglesdk>=0.1.38,<1.0`, not an exact SDK lock. A coordinator
metadata-only, offline inspection of the current cached utility environment observed SDK `0.1.38`
and `six==1.17.0`; it did not import/authenticate Kaggle and does not establish the historical
trial dependency resolution. The public SDK tag `v0.1.38` resolves to
`46efde203816039e34205bb6cd62ad57d946c25a`.

Verified source facts at that pin:

- The HTTP client posts to `/v1/<service>/<method>` under the explicit API origin. Generated
  request `endpoint()` legacy paths are not the service routing used by that client.
- `blobs.BlobApiService/StartBlobUpload` takes type `DATASET`, name and content length, with
  optional content type/modification time. It returns a token and upload URL, not a content
  digest or idempotency guarantee. These returned values are protected capabilities.
- The CLI uploads with a separate unauthenticated session to that URL. Its resumable PUT probe,
  Range handling, expiration behavior and six-day local-state heuristic are client behavior,
  not independently verified server guarantees. Hermes must not inherit automatic new-session
  creation on a 404 or ambiguous initiation merely because the CLI does so.
- `datasets.DatasetApiService/CreateDataset` has explicit `isPrivate` (SDK default false),
  uploaded-file tokens and recursive directory entries. Its response has optional reference,
  URL/status/error fields but no exact numeric version. Upload/create success is not READY or
  exact-version/private evidence. Immutable-v1 staging would not call `CreateDatasetVersion`.
- `GetDataset` and `GetDatasetStatus` select only owner/slug. Metadata can include privacy,
  current version and version history; status is a separate call with default
  `NOT_YET_PERSISTED`, not READY. `ListDatasetFiles` and `DownloadDataset` accept an explicit
  dataset version. No atomic exact-version READY or notebook mounted-version guarantee was
  found in these source types.
- The CLI uploads basenames and archives directories. The SDK's recursive
  `ApiUploadDirectoryInfo` is a possible archive-free path, but its presence alone does not
  qualify relative-path preservation or notebook layout. ZIP expansion has prior trial evidence;
  neither ZIP necessity nor safe archive omission follows from these source facts.

No create idempotency key, expected-version precondition or lost-acknowledgment noncreation
promise was found. Ordinary timeout/429/404/absent listing cannot authorize a second creation.
Exact response forms, private/version/inventory/readiness correlation, upload origin/resume
semantics and mounted bytes still need an explicitly authorized synthetic qualification. The
resulting implementation reuses the existing owner/StageKey/CAS/lifetime and original deadlines,
keeping private upload checkpoints outside public owner JSON and generated source. Current
contracts live in the design/development documents; live server/mount qualification is still separate.

Public references:
- [Pinned SDK HTTP client](https://github.com/Kaggle/kagglesdk/blob/46efde203816039e34205bb6cd62ad57d946c25a/kagglesdk/kaggle_http_client.py)
- [Pinned blob DTOs](https://github.com/Kaggle/kagglesdk/blob/46efde203816039e34205bb6cd62ad57d946c25a/kagglesdk/blobs/types/blob_api_service.py)
- [Pinned dataset DTOs](https://github.com/Kaggle/kagglesdk/blob/46efde203816039e34205bb6cd62ad57d946c25a/kagglesdk/datasets/types/dataset_api_service.py)
- [Pinned dataset status enums](https://github.com/Kaggle/kagglesdk/blob/46efde203816039e34205bb6cd62ad57d946c25a/kagglesdk/datasets/types/dataset_enums.py)
- [CLI v2.2.5 upload/resume implementation](https://github.com/Kaggle/kaggle-cli/blob/v2.2.5/src/kaggle/api/kaggle_api_extended.py)

## 21. External termination and reusable capacity: public-source investigation

The initial public-source investigation performed no account/session/API calls or cancellations.
A separately authorized runtime/log-stream trial is recorded below. The bounded source inspection covered
SDK `0.1.38` at `46efde203816039e34205bb6cd62ad57d946c25a` and current public MCP documentation.
[PyPI package metadata](https://pypi.org/pypi/kagglesdk/0.1.38/json) identifies the official
`Kaggle/kagglesdk` repository. Current MCP pages are not version-pinned SDK guarantees.

Verified source facts and their limits:

- `kernels.KernelsApiService/CancelKernelSession` takes numeric `kernelSessionId`. Its response
  contains only optional `errorMessage`; it does not echo exact execution/version/session identity,
  completed termination or reusable capacity. The public MCP tool says to cancel a notebook session
  and describes an optional error message on failure. Neither inspected source promises that a
  successful response or enum `CANCEL_ACKNOWLEDGED` means all processes/descendants exited or a slot
  became available. No lost-ACK/idempotency/429/absence guarantee was found in these sources.
- Save response fields include `versionNumber` and `kernelId`, but no `kernelSessionId`.
  This does not establish a conversion between these different identities. Hermes cannot use
  a version number or notebook ID as a cancellation target without qualified exact correlation.
- `GetAcceleratorQuotaStatistics` has an empty request and returns `quotaRefreshTime`, `gpuQuota`
  and `tpuQuota`. Accelerator fields describe time used/reserved and allowed weekly time, not
  CPU or free concurrent-session slots. No CPU count, active-session ceiling/free count, atomic
  reservation or freshness guarantee appears in the inspected response. Such observations cannot
  increase configured allowance or release a CPU owner.
- The `GetKernelSessionLogsStream` docstring says a running/recent session streams SSE until
  `END_OF_LOG` or disconnect; when the session has already terminated it instead returns the
  persisted worker log as `application/json`. This documents terminated-to-fallback behavior,
  not the converse, complete descendant exit or slot release. Request identity alternatives
  include session ID or owner/slug/version label. Content type, EOF and disconnect are diagnostic
  leads, not new terminal authority. No active-session/capacity enumeration method was found in
  the inspected pinned kernels client method set; this is not a claim about all server APIs.

The outcome is **no qualified release mechanism from these sources alone**. Exact-session mapping,
completed cancellation/termination, logs-fallback meaning, slot accounting/freshness and ambiguous
responses require official clarification and/or separately authorized provider qualification and
an explicit evidence policy. No cancellation adapter, quota allocator or replacement manager was
added merely because a client method exists. Existing held-slot barriers remain; no such evidence
can replace ordinary uncertain-member reconciliation, renew issued rights or expand quota.

Public references:
- [Pinned kernels client/docstrings](https://github.com/Kaggle/kagglesdk/blob/46efde203816039e34205bb6cd62ad57d946c25a/kagglesdk/kernels/services/kernels_api_service.py)
- [Pinned kernels DTOs and serializers](https://github.com/Kaggle/kagglesdk/blob/46efde203816039e34205bb6cd62ad57d946c25a/kagglesdk/kernels/types/kernels_api_service.py)
- [Pinned worker-status names](https://github.com/Kaggle/kagglesdk/blob/46efde203816039e34205bb6cd62ad57d946c25a/kagglesdk/kernels/types/kernels_enums.py)
- [Current public MCP tool documentation](https://www.kaggle.com/docs/mcp) (ordinary extraction was
  JavaScript-only; readable public text retrieved through Jina).

### December 8: isolated runtime identity and live log-stream qualification

The operator separately approved **one private CPU-only diagnostic**, at most300s notebook runtime
and900s overall, and explicitly requested log-stream qualification. The original absolute window
was20:13:43.961–20:28:43.961 UTC and was not extended. No study inputs, existing jobs,
cancellation, deletion, dataset creation or Hermes deployment/backend change were authorized or
performed. This was a diagnostic Python script, **not Go-agent progress integration or a numerical
application qualification**.

- Exact execution: `standingtiger/hermes-identity-cda71c2b0902`, version1, kernel150592299.
  The actual submitted source was1868B, SHA256
  `f1cfba6eecf38464c3c157d8df1f914bb20e6701fc938816e9a449ffcccf9fed`.
  Exact-version GetKernel matched source, original ref/kernel/version, private=true and
  GPU/TPU/internet=false. `sessionTimeoutSeconds=300`, a source-local alarm bounded at240s
  or the original absolute cutoff, and12 ten-second ticks bounded the experiment. Code emitted
  its finished record at120.019s; the provider phase completed in147.348s within the original
  overall window. These observed short-run timings and requested budgets are **not hard HTTP/VM
  wall-time qualification**: socket connect/read timeouts are not total request deadlines, and the
  final schema helper checked the absolute budget before its request but not per response chunk.
  Arbitrary slow transfers, DNS and physical teardown are not bounded/proven by this trial.
  The coordinator observed initial local setup assume a legacy credential filename that was absent;
  that attempt failed **before any request or submit intent**. The official SDK's configured-token
  reader then supplied protected authentication internally; no credential value was printed.
- Exactly12 provider requests: one SaveKernel, one GetKernel, six GetKernelSessionStatus and
  four GetKernelSessionLogsStream. The fourth log request was only a bounded exact-owned
  terminal response-header/JSON-schema check. Save was not retried; exclusive local submit intent
  preceded its one call. No cancellation or deletion request was sent. The private notebook and
  local evidence were retained at qualification completion; the separately authorized cleanup is
  recorded below. Logical COMPLETE is not physical VM/slot-reuse proof.
- **Live delivery is established for this run.** Addressing the log RPC by owner/slug/`v1`, with
  no internal session ID, returned HTTP200 `text/event-stream`. The first stream delivered identity
  and ticks0/1 while an independent status read returned RUNNING. The client deliberately closed
  that response after two distinct ticks; it did not stop the notebook.
- A second exact-version stream returned SSE, **replayed identity and ticks0/1**, then delivered
  new ticks2–11 at approximately ten-second receipt intervals and the finished record. Thus
  reconnection is not a fresh-only cursor: consumers must tolerate duplicate history. This small
  run does not establish unlimited retention, gap-free replay or exact-once delivery.
- The client recognized `END_OF_LOG` in the second stream and closed its response; the reader
  returned at that marker, so this is **not observed server EOF**. The next independent status was
  still RUNNING at138.969s; COMPLETE appeared at147.105s. **Neither the sentinel nor stream
  closure is execution-terminal/resource-release authority.** A third request after COMPLETE
  returned HTTP200 `application/json` with all14 own records. The additional schema read confirmed
  an array with entry keys `data`, `stream_name`, `time`. All owned responses were closed.
- **Cancellation identity remains unresolved.** The startup report contained no environment name
  containing SESSION and none of the six explicitly tested kernel/session/version ID variables.
  Twelve Kaggle/runtime variable names were reported, never arbitrary values. The installed
  `kaggle_session` helper exists; its public implementation, separately inspected by the coordinator,
  exports notebook source,
  not a documented session-ID getter. `KAGGLE_CONTAINER_NAME` was present but its value was not
  inspected. Runtime token/JWT values/claims were not examined. No positive-integer ID was found
  in the selected session-ID headers/JSON fields; other encodings were not qualified. This does
  not prove that no other
  supported metadata source exposes the ID; no ID substitution, guessed mapping or cancellation
  was tested.

Safe filtered evidence is retained at
`dist/qualification/kaggle-session-cda71c2b0902/{summary,log-schema}.json`. The isolated local
probe source/driver/original intent were subsequently removed under the cleanup authority below.
These files contain only the selected own records, safe identity/source/status facts and header
names/schema—not provider body captures, cookie values, credentials or capability URLs.

The result corrects the assumption that all progress must wait for notebook completion:
**provider-mediated live stdout logs are feasible without a notebook-to-Mac connection**. Hermes
had no production log-stream adapter or structured Go-agent telemetry integration at this
qualification checkpoint. The later bounded operator consumer is documented in
[Kaggle operations](kaggle.md#bounded-exact-owned-kaggle-logs); it does not expand this live trial's
scope. HTTP429,
network loss, malformed/large frames, slow consumers, large history and cross-runtime behavior
remain unqualified. Live telemetry would be advisory/best-effort, never result acceptance,
termination, loss, retry or capacity authority. Independent read-only review of the five safe probe/evidence files confirmed the live delivery,
client-disconnect/replay and content-type-switching findings, while requiring the explicit
client-close-versus-server-EOF and non-hard HTTP-deadline limits above. No further provider call is
authorized by this completed one-shot qualification.

**Separately authorized cleanup:** after reviewing the results, the operator explicitly requested
cleanup. The normal Kaggle CLI acknowledged deletion of
`standingtiger/hermes-identity-cda71c2b0902`. An initial version-qualified CLI invocation was rejected
locally because individual-version deletion is unsupported; the supported whole-notebook command
then reported successful deletion. No cancellation was requested. The six exact files in
`.local-trials/kaggle-session-cda71c2b0902/` and the resulting empty isolated directory were removed.
The two safe JSON evidence files above and committed findings remain. Credentials, shared caches,
other local files and existing jobs were untouched. This is logical deletion acknowledgment, not
physical erasure or reusable-capacity proof; cleanup grants no new execution authority.

## 22. Native installed-service trial on the operator's Mac

The operator authorized a short isolated test on this Mac, with a hard finish by **10:30 p.m.
Eastern**. No reboot, logout, other-machine/LAN operation, research data or Kaggle request was
included. Agent `sudo` execution was unavailable; all privileged trial/cleanup commands below were
run by the operator. The records are operator-supplied terminal outcomes, interpreted against the
bounded fixture implementation, not an agent privilege or system-state probe.

The first fresh bundle, `dist/service-trial/darwin-amd64.n16iZX`, installed the two test services,
exercised controller crash with retained agent work, then failed during the controlled leaf-validator
stop: bootout succeeded but the immediately following qualified print still reported registered.
That did not prove eventual removal or bounded leaf cleanup. Both installed read-only inspectors
later reported quiescent (controller unresolved children zero; agent pending delivery zero).
The operator then successfully uninstalled both roles, preserving the failed trial's state at
`/Library/HermesServiceTrial-20ba2a119409ca99a7b6795a`.

The minimum correction retained disable-before-one-bootout, exact absence classification and
mandatory quiescence-before-deletion. It permits ten 0.1-second waits only while registration is
positively known; unknown status or exhaustion still fails. The existing four-second complete
leaf-cleanup attribution window was not relaxed. Both-role private stub fixtures cover eventual
absence, persistent registration, mid-wait unknown status, bootout failure, safe file retention
and already-absent behavior. Source review, focused packaging and assembled regression gates pass.

The corrected fresh bundle, `dist/service-trial/darwin-amd64.EmMYqL`, was run by the operator and
reported **PASS**, with retained state at
`/Library/HermesServiceTrial-421562bd98589576c124f6f2`. The exercised sequence verified:

- Real separate controller/agent install and identical repeat install under the supplied trial policy.
- Controller-only crash/restart while issued agent work continues, with no accepted-prefix replay.
- Controller stop while an exact native leaf validator holds its lifetime lock; cleanup within
  the unchanged four-second proof window, followed by restart and acceptance.
- Drain, persistent intentional agent stop over the fixture interval, explicit start retaining
  pause and separate authenticated resume.
- Busy-root uninstall refusal preserving recovery bytes, then positive quiescence and cleanup.
- Repeated uninstall/reinstall preserving identity/results and accepted history, followed by
  verified final uninstall of **both** temporary services.

The helper bounds preparation to 15 seconds, exercise to 180 seconds and cleanup to 30 seconds;
no additional measured wall-clock or production latency claim is made. The disposable operator
retry wrapper refused a start after 10:25 p.m. Eastern and was removed after success. At trial
completion, test state and historical bundles were preserved; no active test service was retained
by the successful fixture. The bundle paths above are historical identifiers, not an ongoing
requirement to retain unused local binary exports; current output retention is described in
[development](development.md#operationally-configured-build-paths). This is native `darwin/amd64`
leaf-service evidence on this Mac only. It does not qualify
agent crash/uncertain-journal recovery, reboot/login startup, arm64 execution, physical LAN,
arbitrary descendants/hard quotas, scientific workloads or cloud behavior. Deployment contracts
and current remaining target limitations live in `deployment.md` and `design.md`.

## 23. Automatic-input normal-command qualification — December 1

### Failed attempts and bounded diagnosis

The first automatic-input attempt (`b50e3d58-fa5e-48fe-b5b3-589db235e3ff`) recorded one blob
start/handle, then correctly refused its returned origin before PUT: the configured
`storage.googleapis.com` origin was not the observed `https://www.googleapis.com`. No dataset-create
intent or notebook submission occurred. The second independent attempt
(`05fb685a-2981-4566-9496-b80ce6ace1e0`) approved that observed origin but stopped with its first
upload incomplete. The initial typed failure was not retained in the public last error: later
checkpoint replay replaced it with the static unresolved message. Its cause is **not proved** to
be timeout, HTTP429 or a specific network error.

One coordinator-only, zero-file-byte status query against the second owned Google JSON resumable
upload returned HTTP308 in 872ms and reported 2,883,584 persisted bytes of 15,800,293. This is a
server observation separate from local body-consumption counters, not a diagnosis of the original
failure. The coordinator then sent one documented DELETE for each of the two incomplete owned
upload sessions; both returned HTTP499 cancellation acknowledgments. Neither upload was resumed,
replaced in its original checkpoint or used to create a dataset. A public-origin unauthenticated
HEAD returned404 in391ms; that established only basic connectivity.

The third independent attempt (`70b70da9-4e1d-447e-a92f-03f3cb256f87`) declared a 240-second
request timeout before sealing its new request, rather than changing old rights. All three uploads
completed, but dataset-create intent remained unacknowledged. Read-only exact-owned inspection
showed the dataset did exist: private=true, current version 1, one version-1 history status `Ready`,
separate raw status `READY`, and all three expected full paths and known sizes. The direct layout
was `hermes-agent` (15,800,293 bytes), `blobs/<runtime digest>` (3,478 bytes) and
`blobs/<CSV digest>` (87 bytes). No notebook had been submitted; the old intent was not retried or
repaired from these observations.

A separate tiny 40-byte private-file probe (`3f40980b-97c1-40b6-921f-81a51cfdcbec`) captured one
CreateDataset reply without repeating the ambiguous third create. Its safe shape was
`ref=/datasets/<owner>/<slug>`, exact canonical Kaggle dataset-page URL and opaque status `Ok`.
The local implementation had expected bare `owner/slug`, and its version-history fixture had
incorrectly used uppercase `READY`. Minimal compatibility changes now recognize the exact observed
reference/URL pair and distinguish history `Ready` from status RPC `READY`. Identity variants,
missing/foreign URLs and incorrect case remain negative. Positive acknowledgment plus independent
Close failure still preserves acknowledgment truth and the error. Neither `Ok` nor a create reply
manufactures readiness/privacy/version evidence.

A single numeric/boolean diagnostic now records an actual failed one-shot PUT without formatting
URL-bearing errors. It reports response presence/status, local source consumption/expected length,
typed timeout/cancellation/deadline and original-context flags. It does not claim delivery or
commitment, alter the original error tree, or log again on incomplete-checkpoint replay. Synthetic
capability-bearing timeout, independent joined failures, cancellation, HTTP500/Close and no-effects
replay tests pass; source/fixture review is clear.

During diagnosis the coordinator exceeded an intervening read-only restriction by making provider
requests, running further trials and changing code. This was disclosed to the operator. Subsequent
approval is for local wrap-up/cleanup and instructions, not retrospective or standing provider
execution authority. The failed attempts are not automatic successes, and no first-failure cause
has been recovered. The third and tiny-probe datasets later received HTTP200 logical-delete
acknowledgments. Raw capability captures remained coordinator-only; none are reproduced here.

### Successful automatic example

A fresh request (`181578c9-0a8a-496e-a038-8663043660e4`) used the reviewed compatibility changes,
observed explicit upload origin, 240-second HTTP request limit and the preserved Linux agent's
actual build version `dev`. CPU authority remained 4000m/4 cores, with explicit 1 GiB memory,
256 MiB storage and 480-second profile lifetime; request cutoffs were fixed at issuance at 300/360/420
seconds for stop/terminate/handoff. No previous window/checkpoint was renewed or rebound.

A contracts-only local driver invoked the normal compiled controller and operator commands:

1. Prepare loopback mTLS, catalog the unchanged approved agent/code/CSV, submit the fixed unit,
   then SIGTERM/join the seed controller and check offline quiescence.
2. Start with explicit planning approval and one finite `plan_request` service configuration.
   The ordinary service automatically uploaded all inputs, created and observed private v1,
   pinned source, submitted/correlated the notebook and collected output through normal ingress.
3. The ordinary independent native `python-study-v1` analytical validator accepted the result.
   The driver observed one accepted/quiescent unit, zero validation failures/conflicts/uncertain
   assignments/exhausted/data-loss/waiting-retained-validation, and held/nonterminal external state.
   It stopped and joined the controller and required offline inspector `quiescent`, unresolved
   children 0, before success. No manual submission, finite import, result publication, salvage,
   controller-library control or SQLite mutation occurred in the driver.

The unchanged NumPy calculation used Kaggle image Python through the retained Go finite agent;
no interpreter was copied. Verified input was `standingtiger/hermes-auto-input-181578c90a8a/1` and
execution `standingtiger/hermes-auto-run-181578c90a8a/1`. Prepared source was 22,494 bytes, digest
`ea69bef95af8911dc261539b639e0f91de30a9393604af6ac097174ebdd58ad5`.
The tool's 221.9-second wall time includes preparation and helper compilation, not isolated compute
latency or a production SLO.

**Separate coordinator verification:** after driver success, a read-only acceptance→candidate→file
metadata query and one explicit artifact read/hash established the canonical 347-byte JSON result,
SHA256 `5f62c9e322994438833ba26af487f53eaf5f4823816d27454ad214e79f44193b`, byte-identical to the
previous native/Kaggle results. It gives coefficients≈[1.5,2,-0.5], RSS≈1.25,
RMSE≈sqrt(5/32) and weighted prediction≈108 for 8 rows. This linkage/hash check was not a driver
assertion or an artifact-get CLI. The source/measurement reviewer independently read the allowed
driver, accepted status and safe result, and accepted that narrower provenance distinction.
Safe result and exact candidate/artifact/reference/source/status/cleanup facts are retained in
`dist/qualification/kaggle-auto-181578c90a8a/{result,summary}.json` (ignored generated output).

Final stable gates passed: build `1796144026353`, lint `1796144028664`, focused `1796144030684`,
full `1796144205034` (controller 221.387s/contracts 1.474s fresh, unchanged packages cached), explicit
Python 6 tests/0.690s, native acceptance 0.606s and Darwin/arm64 compile only. Source/wire/diagnostic
and driver/result-scope reviews are clear. Documentation-only wrap-up does not imply another fresh
full source gate or provider run.

The successful notebook and input dataset each received one HTTP200 empty-error logical-delete
acknowledgment. After the operator's local-wrap-up approval and safe evidence retention, all five
owned temporary trial/probe roots were removed (132 files), including copied authorization,
generated TLS private keys, private upload checkpoints/captures and retired test databases. The
safe result/summary, original Linux binaries, shared credentials/caches, historical service
packages/settings and retained native evidence were preserved. This is retired test cleanup,
not production recovery or a way to bypass held capacity. These acknowledgments, member quiescence and accepted output are **not** physical
erasure, external-machine termination or reusable CPU capacity. Managed state remained `collecting`,
`slot_held=true`, `execution_terminal=false`. The operator accepted automatic external-slot recycling
as unsupported/outside this release. General mount/version guarantees, arbitrary Python/Perry,
other hosts/LAN/reboot and hard containment remain unqualified. Design/deployment own those current
boundaries; the implementation plan owns the concrete deferred support question and GO/NO-GO gates.

Upload status/cancellation semantics used in the coordinator diagnosis came from
[Google's resumable-upload documentation](https://docs.cloud.google.com/storage/docs/performing-resumable-uploads).
They establish neither Kaggle create idempotency nor an automatic resume/replacement policy.
No capability URL, path, token, query value, credential or raw error is included in these records.

## 24. Historical attempt-ceiling source evidence — December 28

A read-only source investigation read both complete production `cmd/hermes-controller/main.go`
and `internal/controller/controller.go` at every one of the 38 linear snapshots from
`qktkkxuz` through `upwzolmo`. Every constructor omitted `Config.MaxAttempts` and an attempt
flag; every `Open` used the unchanged zero-default-to-2/positive-value guard. Key intermediate
snapshots include `qzktnwvm`, `zzvxwpvv`, `okokzzvp`, `pmwtonns`, `rnzxznku` and `pyplpktu`.
Historical retry/reservation source also establishes **two TOTAL charged attempts**, not two
retries after the first; genuine refunds and separately explicit extra grants remain distinct.

Transcript anchors date the December 10 source and December 22 investigation/baseline, not every
production binary. The earliest reported R1 binary mapped to `qktkkxuz` with `vcs.modified=true`
and an uncaptured dirty delta. Thus all committed source consistently supports base2 but cannot
prove that binary's exact effective default or every historical deployment. The R1 operational
owner separately reported original launch receipts without an attempt flag and individual limit2
observations; these corroborate, but do not erase, that provenance limit. No live state, operating
receipt files, binaries or provider were opened in the source investigation.

The standing release decision therefore uses an explicitly restrictive absolute cap of 2 TOTAL,
no greater than current unit allowance and any established stricter evidence, with grant0/no
counter reset. It does not claim original byte-level proof or invent a historical base for legacy
rows. Known new first-issuance pins further restrict future policy; missing legacy provenance
alone is not a per-unit human-approval requirement. Behavioral authority remains in
[design](design.md#standing-ordinary-interrupted-retry), not this investigation record.

## 25. Loopback input-reply failure boundaries — December 30

A bounded synthetic investigation used real loopback HTTPS and Go1.25.5's ordinary
`http.Transport`, not a fake RoundTripper, to distinguish remote reply failures from
source/cleanup and controller-authority errors. All inputs, certificates, SQLite and scratch
were synthetic and project-local; no provider, live root, scientific data or historical
capability was accessed. This is not attribution of the earlier masked PUT incidents.

The command constructs a custom TLS1.3 configuration without `ForceAttemptHTTP2`.
Pinned Go `net/http/transport.go` documents and implements conservative HTTP2 disablement
for that configuration. Even when the loopback server offered HTTP2, the measured requests
used HTTP1.1/TLS1.3 with empty negotiated ALPN. A forced HTTP2 stream/GOAWAY fixture would
therefore not reproduce this command's transport. The library's explicitly supplied-client
interface is a separate scope; this investigation changed neither negotiation nor dependencies.

After the loopback server positively consumed the complete authorized source, it owned and
closed the connection after supplying one bounded synthetic reply:

| Reply boundary | Existing PUT qualification/disposition |
|---|---|
| No reply bytes, clean close | EOF-qualified, committed operational unresolved owner |
| Unterminated first status-line prefix | No EOF identity; unclassified/fatal |
| Complete invalid numeric status token | No EOF identity; unclassified/fatal |
| Valid status line, incomplete headers | UnexpectedEOF-qualified, committed operational unresolved owner |

All four had no returned HTTP response, no original-context timeout/cancellation, and no
source/file/response-close failure. The original started/incomplete checkpoint and held owner
survived; a fresh claim made no Start/PUT/Create/probe or duplicate PUT diagnostic.

Pinned `bufio.Reader.ReadLine` explicitly returns a final unterminated line without EOF
indication. `net/http.ReadResponse` then rejects an incomplete first-line prefix as malformed
response data; `badStringError` returns a formatted error without an exported typed parser
identity. Consequently a clean full-source incomplete remote reply need not reach Hermes as
EOF. This establishes a real supported-transport counterexample, not the cause of either old
incident. Neither full local byte consumption nor the sanitized error mask identifies a leaf.
No parser-message/type-name matching or blanket Do/netURL/unresolved classification was added;
unknown PUT leaves remained fatal at that initial characterization. The subsequent explicit
design review selected a construction/operation-origin contract instead of trying to infer an
unavailable typed truncation identity: privately owned PEM-based standard transport, exact nonempty
helper-body binding, no inherited trace/cancellation cause and clean local cleanup, with every outer
failure and the accepted/committed owner finish still independently checked. This decision neither
identifies the earlier incident leaf nor permits general arbitrary-client errors. The current
[design contract](design.md#cpu-protocol-and-immutable-prepared-source) owns the precise guards.

Separately, actual input HTTP200 Start/Create/inspection empty and short bodies exposed a
narrow missing remote-read origin. Their correction reuses the existing response reader and
direct EOF marker, retaining semantic/size/identity checks, unknown read siblings and independent
local/Close/checkpoint/SQL failures. Existing original-effect and readiness recovery permissions
remain unchanged. Current contracts live in [design](design.md#cpu-protocol-and-immutable-prepared-source),
not in this historical observation.

## Sources

These Dask links are retained references from the dated investigation, not newly fetched or reverified during relocation.

- [Dask resilience](https://distributed.dask.org/en/stable/resilience.html): scheduler non-persistence; recomputation; scattered-data loss.
- [Dask API](https://distributed.dask.org/en/stable/api.html): retirement, futures, `fire_and_forget`, retries.
- [Scheduler source](https://distributed.dask.org/en/stable/_modules/distributed/scheduler.html): `workers_to_close`, `retire_workers`, `_track_retire_worker`.
- [Worker source](https://distributed.dask.org/en/stable/_modules/distributed/worker.html): `close_gracefully`, `handle_scheduler`.
- [Worker resources](https://distributed.dask.org/en/stable/resources.html): late joining, abstract/per-process quantities.
- [Worker memory](https://distributed.dask.org/en/stable/worker-memory.html): spilling, pausing and nanny termination/recomputation.
- [Data locality](https://distributed.dask.org/en/stable/locality.html): placement, scatter/broadcast and future workers.
- [GPU execution](https://docs.dask.org/en/stable/gpu.html): GPU functions, device assignment and concurrency.
- [TLS](https://distributed.dask.org/en/stable/tls.html): supported authenticated encrypted transport; default TCP is not that boundary.
- [WP05-D preparation checkpoint](../../perry/root/docs/research/wp05d-local-package-preparation-plan.md) (optional historical evidence requiring sibling Perry) and Perry-internal `perry/range_placement_programme.py`, `_build_monthly_input`: actual local immutable-row boundary and measured package volume, not a remote timing comparison.
