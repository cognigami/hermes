# Separation-of-concerns discovery

## Scope and evidence boundary

This is bounded discovery for the questions in
[separation-of-concerns.md](separation-of-concerns.md), not an architecture contract,
a design approval or an implementation plan. That assessment is unchanged.
[Design](design.md) remains authoritative. A later design proposal will live in
`docs/soc-design.md`; this investigation does not create it.

Evidence comes from direct source/test inspection and local source-control history.
The inspected baseline is the empty working change `mmwsytmw` on `ysvmzpoo`
(`Record owner-reported activation boundary and close source handoff`). File/line
references below describe that source snapshot. Fourteen recent ancestors were
sampled for changed-file scope, with selected patches examined as described below.

No application, service, provider, research data or operational state was accessed.
No tests, benchmarks, builds or deployment checks were run. Test descriptions below
mean assertions inspected in source, not freshly passing results. The `discover`
tool failed to inspect the repository; none of its output is used as source evidence.

The investigation followed three paths: operator policy mutation; candidate
validation through acceptance/readiness; and managed execution through a qualified
no-execution release. Shared-client dependencies and representative tests/history
were inspected alongside them. This is not an exhaustive route or dependency audit.

## Findings in brief

| Finding | Evidence supports | Evidence does not establish |
|---|---|---|
| The transport/operation boundary is uneven, not absent. | Policy routes compose transactions/replay in HTTP; workflow and unit-repair operations already own those steps. Artifact HTTP contains assignment-access decisions and SQL. | That all controller operations require HTTP, or that current authorization is defective. |
| Dependency readiness already has a small implementation seam. | Transaction-taking helpers have no HTTP, process or provider imports. | An independent graph core: scheduling eligibility also reads ownership, candidate and recovery facts. |
| Several cross-concern transactions are intentional. | Acceptance couples readiness and redundant-work control; qualified refusal couples owner closure and member/attempt reconciliation. | That separating files/packages should split these commits or introduce another authority. |
| The shared client is nearly self-contained, but moving it is not entirely mechanical. | `client.go` imports only standard-library packages and contracts. Worker retry logic depends on its private close-error type. The CLI also uses `agent.ID()`. | That moving the client alone removes CLI dependencies on agent/controller implementations. |
| History contains a concrete cross-boundary error-propagation problem. | Qualified PUT EOF handling required adapter-origin evidence and controller service classification. | That HTTP extraction would prevent it, or that unrelated-concern edits are routinely required. |

## 1. Operator mutation and transport ownership

### Policy path

```text
CLI resource-policy REQUEST.json
  -> agent.Client.Do(POST, /v1/resource-policy, PolicyRequest, ...)
  -> controller TLS/principal and operator checks
  -> HTTP calls mutate(principal, request ID, body, callback)
  -> updateResourcePolicy(tx, request)
  -> installPolicy(tx, policy)
  -> commit policy changes and replay outcome together
```

Evidence:

- [`cmd/hermes/unit_ops.go:80–100`](../cmd/hermes/unit_ops.go#L80-L100)
  reads the request and sends it; it does not choose a new request ID or policy revision.
- [`http.go:95–109`](../internal/controller/http.go#L95-L109) derives the
  principal from a verified client certificate and checks worker admission.
  [`http.go:285–327`](../internal/controller/http.go#L285-L327) binds worker
  bodies to the certificate and gates policy mutation to the operator before invoking
  `mutate`. Request identity and the authenticated principal are not interchangeable.
- [`controller.go:317–366`](../internal/controller/controller.go#L317-L366)
  implements replay by `(principal, request ID)` and body digest. An exact replay
  returns stored outcome bytes before reapplying the callback; changed-body reuse
  fails. A successful mutation and its stored response commit together. This is
  controller authority, although the policy handler currently composes its use.
- [`resource_policy_http.go:9–40`](../internal/controller/resource_policy_http.go#L9-L40)
  contains policy rules, despite its filename: it imports no HTTP package. It checks
  expected/advancing revisions and immutable controller-host binding, installs the
  policy, then checks controller overhead against approved/observed capacity.
  [`resource_policy.go:33–95`](../internal/controller/resource_policy.go#L33-L95)
  owns policy validation, immutable revisions/host bindings and policy-head SQL.
  Failure after installation relies on rollback of the enclosing transaction.

**Actual seam:** the policy rules are already outside the handler. What is missing
relative to newer operations is a typed controller entry point owning the complete
mutation/replay transaction. `updateResourcePolicy` has one production caller,
the HTTP dispatch. This does not prevent an in-package test from calling the helper;
it means a non-HTTP caller must reproduce its transaction/replay composition.

### Existing counterexamples and stronger overlap

- [`workflow_http.go:13–79`](../internal/controller/workflow_http.go#L13-L79)
  mostly handles routing, role/method checks, bounded decoding and response mapping.
  `RegisterWorkflow` validates the approved adapter identity and owns its replay
  transaction; initial graph submission and workflow registration use that same
  transaction ([`workflow.go:42–86`](../internal/controller/workflow.go#L42-L86)).
- `RepairUnit` and `RetryValidation` validate requests and own their `mutate`
  calls, inspection-token checks and safety decisions
  ([`unit_repair.go:54–123`](../internal/controller/unit_repair.go#L54-L123),
  [`validation_retry.go:38–111`](../internal/controller/validation_retry.go#L38-L111)).
  Their HTTP adapter mostly delegates. However, GET policy opens a SQL transaction
  directly in [`unit_ops_http.go:62–69`](../internal/controller/unit_ops_http.go#L62-L69).
- The artifact path has more substantial transport/domain overlap:
  [`http.go:151–214`](../internal/controller/http.go#L151-L214) reads assignment
  ownership, loads work and decides whether an input/preparation digest is assigned
  to the worker. The following download path owns transfer admission, cancellation
  of response IO, store access and HTTP streaming
  ([`http.go:215–250`](../internal/controller/http.go#L215-L250)). Moving all HTTP
  at once would therefore be much broader than wrapping policy operations.

**Trust boundary:** existing exported operations such as `RepairUnit` use an
operator replay namespace; they do not authenticate an arbitrary caller. HTTP
provides external authentication/role checks. Workflow approval comes from local
server configuration, not request-selected executable configuration. An extraction
must distinguish trusted in-process invocation, transport authentication and
operation-specific invariant/approval checks; a public method alone does not solve
that boundary.

**Packaging consequence:** `Controller.Handler`, `HandlerWithWorkflows` and
`HandlerWithApprovals` are controller methods. The command constructs the server
with the last of these ([`cmd/hermes-controller/main.go:149`](../cmd/hermes-controller/main.go#L149),
[`fixed_cpu_http.go:9–27`](../internal/controller/fixed_cpu_http.go#L9-L27)).
A new transport package importing concrete controller types cannot also be imported
back by the controller without a cycle. Constructor ownership or a deliberately
small dependency interface would need a decision. No package layout is selected here.

## 2. Validation, canonical acceptance and graph readiness

### Actual path and transaction boundaries

1. Candidate ingress binds worker/session/assignment and unit/spec identity, verifies
   referenced artifacts are durably registered, and records a pending candidate.
   The ACK means raw publication, not acceptance
   ([`controller.go:505–559`](../internal/controller/controller.go#L505-L559)).
2. `validateNext` selects a candidate, checks its original assignment/unit binding,
   reserves validator capacity and commits `validating`/attempt state. It invokes
   the application validator **outside** that transaction, using the original
   cancellable context ([`validation.go:33–133`](../internal/controller/validation.go#L33-L133)).
3. A second transaction records the verdict/operational outcome. A valid candidate
   attempts the unique acceptance insert. Only the first insert advances readiness,
   clears the unit blocker and requests drains of fully redundant assignments.
   Terminal/resource reconciliation occurs before the acceptance commit
   ([`validation.go:134–206`](../internal/controller/validation.go#L134-L206)).
4. SQL enforces one acceptance per run/unit and a matching valid candidate
   ([`controller.go:295–296`](../internal/controller/controller.go#L295-L296)).

### Existing separation worth preserving

[`readiness.go`](../internal/controller/readiness.go) has transaction-taking
helpers, no controller receiver for its core functions, and imports only SQL,
JSON/errors/formatting and contracts. `acceptReadiness` updates direct dependents
using the reverse-edge index and enqueues packages in the caller's transaction
([`:127–169`](../internal/controller/readiness.go#L127-L169)). This is already a
useful local seam; it does not require an HTTP server or provider to exercise.

But graph readiness and permission to execute are different facts. The eligibility
query in [`readiness.go:174–195`](../internal/controller/readiness.go#L174-L195)
also consults owners, managed collection blocks, terminal-finite overlap consent,
non-rejected candidates, acceptances and run drains. Extracting this whole file as
a generic graph core would carry execution/recovery semantics with it or require
a new explicit boundary between dependency readiness and execution eligibility.

### Coupling that is not just a naming problem

`drainAcceptedRetry` checks **all members** before draining an assignment; a shared
assignment with still-needed work must survive
([`control.go:127–177`](../internal/controller/control.go#L127-L177)).
Acceptance does not itself erase execution ownership: final inventory separately
removes owners and reconciles resource state
([`controller.go:560–690`](../internal/controller/controller.go#L560-L690)).
Consequently, a proposed graph/execution split must preserve the acceptance commit's
coordinated effects and must not turn an acceptance event into quiescence or an
immediate capacity refund. The source supports distinguishing responsibilities;
it does not support independent state stores or asynchronous replacement of these
transactional effects.

## 3. Managed execution and provider boundaries

There is already a provider interface for staging, submitting, resolving, observing
and collecting ([`kaggle/provider.go:229–237`](../internal/controller/kaggle/provider.go#L229-L237)).
The adapter performs provider work; the controller retains durable owner/claim,
assignment, capacity and recovery decisions. That is meaningful separation, even
though the owner state machine contains provider-specific policy.

The representative real-CPU path is:

```text
joined controller lifetime and managed-action admission
  -> claim exact due owner; persist instance/revision and action
  -> release claim transaction
  -> admitted provider IO
  -> validate outcome against original owner/input/source/bundle
  -> fenced finish transaction
  -> ordinary pending result only after the owner update commits
```

- [`managed_step.go:31–121`](../internal/controller/managed_step.go#L31-L121)
  selects/persists the claim. The advancer holds existing lifetime/admission ownership
  before setup/IO ([`:240–290`](../internal/controller/managed_step.go#L240-L290)).
- Submission marks the CPU intent before calling the provider. Only the exact clean
  capacity-refusal result enters atomic no-execution retirement
  ([`:403–425`](../internal/controller/managed_step.go#L403-L425)).
- `managedFinishTx` fences the result by controller instance and operation revision.
  It completes its metadata transaction independently of caller cancellation while
  its caller retains lifetime ownership. Atomic callbacks roll back all mutations
  on failure ([`:129–204`](../internal/controller/managed_step.go#L129-L204)); this
  is not permission to detach arbitrary work from cancellation.
- `retireCPUCapacityRefusal` verifies original inputs/source/bundle, member identities,
  absence of execution contradictions and original reservations. Within the same
  transaction it records proof, refunds member attempt charges, removes owners and
  closes/releases the managed slot with the original cooldown
  ([`cpu_capacity_refusal.go:62–235`](../internal/controller/cpu_capacity_refusal.go#L62-L235)).
- An expected remote error alone is insufficient for the service to continue:
  `managedOperationError` is attached only after owner finish commits. The service
  checks that marker and every error branch, not just `errors.Is` on one expected
  cause ([`cpu_service.go:12–81`](../internal/controller/cpu_service.go#L12-L81),
  [`managed_step.go:198–203`](../internal/controller/managed_step.go#L198-L203)).

**Implication:** there is evidence for making IO outcomes and authoritative decisions
easier to follow, but not for a second scheduler/backend framework. Moving provider
calls must preserve claim fencing, lifetime joins, original intent, no-replay rules,
atomic refunds and the distinction between external-slot release and member finality.

## 4. Shared client: extraction scope and hidden dependencies

[`internal/agent/client.go`](../internal/agent/client.go) is a small concrete
transport: HTTPS/TLS construction, JSON requests, route-specific ACK checks,
artifact publication and response-close handling. It imports contracts but no agent
journal, runner, process manager or provider. A neutral home is plausible without
inventing another wire model or adding a client interface everywhere.

Two details prevent treating this as a blind file move:

1. `clientResponseCloseError` is private to the agent package, but worker `retry`
   uses that type to keep independent response-close failures fatal
   ([`client.go:21–26,74–83`](../internal/agent/client.go#L21-L83),
   [`agent.go:136–150`](../internal/agent/agent.go#L136-L150)). A move needs an
   intentional cross-package way to preserve this classification and error causes.
   HTTP status/ACK semantics, including a lost committed response, must also remain.
2. Production CLI use is not limited to the client: finite-export and archive-download
   scratch names call `agent.ID()`
   ([`cmd/hermes/finite.go:143`](../cmd/hermes/finite.go#L143),
   [`cmd/hermes/download_archive.go:96`](../cmd/hermes/download_archive.go#L96)).
   Moving only `Client`, `NewClient`, `HTTPError` and `ErrProtocol` would leave the
   CLI importing `internal/agent`. Whether removal of that dependency is a goal
   must be explicit; moving ID generation into a client package is not implied.

There are also separate API-type dependencies: the CLI decodes controller-owned
managed/resource status types
([`cmd/hermes/managed.go:24–63`](../cmd/hermes/managed.go#L24-L63),
[`cmd/hermes/unit_ops.go:73`](../cmd/hermes/unit_ops.go#L73)). A neutral client does
not remove those imports. Separately, notebook bootstrap generation uses
`agent.FiniteRuntimeBinding`
([`kaggle/notebook.go:37,201–203`](../internal/controller/kaggle/notebook.go#L37-L203));
client relocation would not isolate the controller/adapter from agent types either.
These are dependency facts, not a recommendation to relocate every shared type.

## 5. Maintenance evidence from source history

The changed-file sample covers 14 recent first-parent ancestors from `ysvmzpoo`
through `xoopmnnl`, including documentation-only changes. It is a convenience sample,
not a statistical churn study. Selected patch findings:

| Change | Observed change | Interpretation |
|---|---|---|
| `rossyxrx` — full-ledger registration for fresh connected admission | The behavioral edits reject missing totals in `resource_policy.go` and reject fresh allocation from historical missing-total observations in `resource_usage.go`. Tests span registration, native issuance and finite export. The same change also adds the controller-only build recipe. | The admission edits span related enforcement sites; file breadth does not show unrelated graph coupling. The build recipe is mixed-purpose change scope, not evidence that admission depends on builds. |
| `upwzolmo` — qualified notebook failure explanation | Provider classification/observation fields, durable owner fields/schema, a safe status projection, HTTP route and CLI support change together. The HTTP patch adds view selection and encoding, not a new graph algorithm. | Mostly expected end-to-end feature work. Controller-owned public status types are a real API dependency; separating HTTP alone would not eliminate this coordination. |
| `tvlvqkou` — full-source upload EOF remains unresolved without stopping CPU service | Adapter code records source-read failures and qualifies EOF origin. `cpu_service.go` consumes the qualified origin while rejecting local/unknown siblings. Tests exercise the actual standing-service path and unchanged unresolved checkpoints. | Concrete evidence that provider error meaning crosses into service-liveness policy. The preceding `xoopmnnl` characterization captured the premature-exit behavior. This is synthetic failure evidence, not a proven diagnosis of a historical live incident. |

Other sampled scopes included interrupted-unit retry, memory observations and bounded
collection/reconciliation. Their file lists show breadth but were not treated as
proof that the concerns changed were unrelated. No edit-time, test-duration,
change-frequency or refactor-benefit metric was measured.

## 6. Existing verification seams and their limits

All entries are source-inspected, not rerun.

| Source | Assertions relevant to separation | Setup/evidence limit |
|---|---|---|
| [`resource_admission_test.go:19–75`](../internal/controller/resource_admission_test.go#L19-L75), `TestPolicyRevisionChangesUnassignedNotIssuedAllocation` | Policy changes affect new allocation, preserve issued manifests and survive reopen. | Uses `setup`, which builds five commands, starts mTLS and a validator loop; this is concrete avoidable setup for a narrow policy-rule test, not a measured runtime cost. |
| [`perry_unit_ops_test.go:30–71`](../internal/controller/perry_unit_ops_test.go#L30-L71), `TestPerryUnitRepairExtraAttemptIsAtomicIdempotentAndPersistent` | Direct operation preserves counters, exact replay, stale-token rejection and reopen state. | No HTTP call in the test; its shared fixture still configures CPU planning and publishes a synthetic runtime artifact. |
| [`workflow_http_test.go:35–131`](../internal/controller/workflow_http_test.go#L35-L131) and [`perry_unit_http_test.go`](../internal/controller/perry_unit_http_test.go) | Role/method/body limits, local approval, replay and operator-only inspection/control. | Some route-only tests use an empty controller; broader tests use controller fixtures. They are transport tests, not a reason to eliminate integration coverage. |
| [`readiness_test.go:12–40,133–225`](../internal/controller/readiness_test.go#L12-L225) | Direct SQL tests cover joins, duplicate notification and candidate eligibility. | No HTTP/provider process, but the fixture installs ownership/control/recovery schema. Readiness eligibility is not isolated graph theory. |
| [`integration_test.go:326–445`](../internal/controller/integration_test.go#L326-L445), `TestValidationBoundary` | Missing bytes/rejected results cannot be accepted; duplicate valid candidates leave one acceptance and retained live ownership. | Real synthetic validator/transport fixture; no new qualification inferred. |
| [`validation_cancel_test.go:63–147`](../internal/controller/validation_cancel_test.go#L63-L147) | Acceptance commit survives normal caller cancellation; independent/joined SQL failures stay visible; child exit precedes return. | Uses an actual synthetic validator and commit hooks; not physical storage-fault qualification. |
| [`demand_native_integration_test.go:245–469`](../internal/controller/demand_native_integration_test.go#L245-L469) | First validation drains only redundant work; mixed-needed assignments and reservations survive until real final/exit evidence. | Native synthetic child plus finite CPU fixture, not a real Kaggle execution. |
| [`cpu_capacity_refusal_test.go:303–381`](../internal/controller/cpu_capacity_refusal_test.go#L303-L381) | Second-member/precommit faults roll back all releases; committed lost replies replay; atomic finish retains original claim on SQL failure. | Synthetic SQL/provider evidence; must not be weakened into independent per-member commits. |
| [`managed_sessions_test.go:140–240`](../internal/controller/managed_sessions_test.go#L140-L240) | Ambiguous submit resolves original intent after reopen; external terminal status does not manufacture member finality. | Uses the local fake provider; its positive non-dispatch proof is not real-provider authority. |
| [`resource_stop_execution_test.go:104–163`](../internal/agent/resource_stop_execution_test.go#L104-L163) | Response-close failures prevent ACK/final advancement and are not retried as ordinary network failures. | Protects the private client-error/worker-retry coupling that a client move must preserve. |

Fixture details: [`integration_test.go:93–148`](../internal/controller/integration_test.go#L93-L148)
shows the broad setup; [`fixed_cpu_test.go:23–43`](../internal/controller/fixed_cpu_test.go#L23-L43)
shows the direct-operation fixture. The test suite already offers several levels
of isolation; it is inaccurate to say every meaningful operation needs HTTP/provider setup.

## 7. Conclusions for the next decision

The evidence is sufficient to discuss a **narrow operation-boundary design**.
It is not sufficient to justify reorganizing graph, compute and transport as three
independent layers.

The strongest initial candidate is completing a small metadata-operation family,
using policy read/update as the example: operation-owned validation, replay and
transactions, with HTTP left responsible for authenticated dispatch, bounded decoding
and response behavior. The existing workflow/unit-repair pattern is a starting
point, not a mandate to introduce another service object or repository layer.
This is a candidate for `docs/soc-design.md`, not an approved interface or sequence.

A neutral client move is a separate modest candidate, with the private close-error
classification and residual `agent.ID()` dependency explicitly in scope for the
decision. Dependency-readiness helpers already offer local reasoning; no new graph
engine is justified by this evidence. Managed IO/state separation requires preserving
its existing claim/finish protocol, not replacing it with generic orchestration.

Before selecting implementation, a design should answer:

- Is the goal clearer operation ownership, enforced package dependencies, removal
  of CLI implementation imports, or some explicitly bounded combination? Each has
  different scope and success criteria.
- What is the trusted-call/authentication contract, and where do server-local
  approvals enter? Existing in-process methods must not be mistaken for external
  authorization checks.
- Does the first slice need any package move? If so, who constructs the handler,
  and which existing public methods/callers remain compatible?
- Which exact operation tests can avoid the broad fixture, while keeping wire,
  replay, transaction, cancellation and recovery coverage intact?
- For client relocation, how is response-close origin preserved without changing
  worker retry/ACK behavior, and is removing all CLI agent imports actually required?

A full HTTP extraction would additionally require an exhaustive route/approval/
streaming-lifetime inventory. A graph-package extraction would require cataloguing
all eligibility and acceptance-side transaction participants. Those larger studies
are conditional follow-ups, not prerequisites for the narrow metadata slice.

For a first slice, useful verification would demonstrate direct operation tests
without HTTP/validator/provider setup, a handler no longer composing SQL/replay for
that family, and unchanged wire/replay/failure semantics. These are proposed
acceptance criteria; no maintainability improvement has yet been implemented or
measured.
