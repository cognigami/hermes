# Design proposal: inbound controller HTTP extraction

**Status: conditional follow-up design, not implemented or selected for execution.**

This document owns the proposed inbound-HTTP package extraction formerly described as step 3
of the [controller/client boundary proposal](controller-boundaries-proposal.md). It is a separate
refactoring scope, not a separate repository, service or controller authority. Completing the
client move or controller-operation work does not automatically select this project.

[Design](design.md) remains authoritative for implemented behavioral contracts;
[development](development.md#repository-map) owns the current repository map. This proposal does
not change either. If implementation is selected, its bounded tasks belong in the
[boundary coordinator plan](boundaries-implementaion.md), linked from the general
[implementation handoff](implementation-plan.md), not a progress ledger here.

## Decision and benefit

Consider moving inbound authentication, routing, decoding and response IO to
`internal/controllerhttp/` only after sufficient controller-operation seams exist. The benefit
is compile-time enforcement: transport code cannot reach controller-private SQL, storage or
ownership helpers. This is a local reasoning boundary, not process/security isolation or a
measured improvement in performance, binary size or build time.

Keeping transport files controller-local with explicit operation calls is a valid stopping point.
Package size alone does not justify extraction. The neutral-client move is independently useful,
not a technical prerequisite; the first connected-operation slice alone is not sufficient to
extract the complete server.

No protocol, schema, replay, retry, execution-policy, provider-effect or deployment change is in
scope. Do not introduce a graph engine, repository abstraction, second durable store, event bus,
generic backend interface or new server lifecycle. Existing controller-owned response types may
remain in `controller`; eliminating every CLI/controller dependency is not a requirement.

## Source assessment

These are static source observations at assessment, not fresh test results or rewrite estimates:

- Inbound-bearing code spans 11 files and 1,418 lines, including domain code that must remain in
  the controller. The files are listed in the affected-file map below.
- All 128 top-level controller test files use `package controller`. There are 36 calls to
  `Handler`, `HandlerWithWorkflows` or `HandlerWithApprovals` in 18 of those files, plus four
  direct private-route calls in the workflow and worker-budget tests.
- Immediate callers of shared HTTP-building fixtures and direct constructor/private-route
  callers already reach 64 distinct controller test files. This is a textual lower bound on
  affected reach, not 64 full rewrites; deeper fixture chains were not exhaustively counted.
- Seven additional test files outside the controller package call handler constructors. They
  need ordinary import/constructor updates, not access to controller-private fixtures.

No builds, tests, services, provider requests, research data or live state were used to establish
these observations. Recheck source counts and call-site scope when selecting implementation.

## Package and composition design

```text
cmd/hermes-controller       composes controller, frozen approvals, HTTP server and service loops
internal/controllerhttp     inbound authentication, routing, decoding and response IO
internal/controller         operations, SQL authority, ownership, lifecycle and state machines
internal/controller/kaggle  provider transport and prepared notebook implementation
internal/contracts          existing versioned request/result records
```

The dependency direction is `controllerhttp -> controller`, never the reverse. Start with a
concrete `*controller.Controller` dependency and the existing approval/source inputs. There is
one backend; a broad interface and per-route mock hierarchy would add unnecessary machinery.
If the independently proposed `controllerclient` package exists, its shared outbound client stays
separate from this inbound package.

Initially preserve the three constructor shapes as package-level functions:

```go
controllerhttp.Handler(c)
controllerhttp.HandlerWithWorkflows(c, approval)
controllerhttp.HandlerWithApprovals(c, workflowApproval, cpuApproval, source...)
```

These are proposed API shapes, not existing functions. Their distinct behavior must survive:

- Plain `Handler` does not enable workflow routes.
- Workflow-enabled construction with nil workflow approval still exposes status/control, but
  registration remains unavailable.
- Nil CPU approval disables fresh planning, not existing finite read/import operations.
- CPU planning configuration is copied at construction, as today.
- More than one optional managed-log source remains a programming error.

Keep approval construction, TLS configuration, listener/server settings, service-loop ownership,
shutdown ordering and controller Close in the existing command composition root. Replace all
repository `Controller.Handler*` call sites in the completed extraction. The old methods cannot
forward by importing the new package; do not install production callbacks to hide that cycle.

Do not combine extraction with a router replacement. Preserve route order, matching and fallback
behavior, role checks, certificate/body identity checks, body limits, status/error wording,
headers, encoding and exact stored replay outcome bytes. Trusted in-process controller operations
are not authentication APIs. They retain record, assignment/session, reservation and policy checks;
transport retains mTLS, role, worker admission and certificate/body identity enforcement.

## Required operation seams

The [boundary proposal](controller-boundaries-proposal.md#transactions-and-lifetimes-that-must-remain-intact)
and [design](design.md) describe the transaction/authority invariants that remain intact. SQL and
private transaction-taking helpers stay beside their owning operations. HTTP must not receive the
database, store root, `mutate`, or arbitrary-principal transaction callbacks. Preserve failure-stage
provenance through small operation-specific error categories where required, not a global taxonomy;
the same underlying error can have different route mappings depending on where it occurred.

| Route family | Controller responsibility before extraction | Transport responsibility |
|---|---|---|
| Submission, registration, poll, receipt, candidate, final, resource-stop | Own existing validation, original replay namespace/body/request identity, transaction and commit; return existing outcome bytes where needed. | Authenticate, decode and preserve route-specific response behavior. |
| Control/reconciliation | Own mutations and the control-poll read transaction. | Preserve operator/worker routing and existing status mapping. |
| Worker admission | Expose a narrow query over the existing controller-configured allowlist (`Controller.allowedWorker` today); a concrete controller pointer alone does not expose that private method. Do not maintain a second server allowlist. | Interpret the verified certificate principal before operation dispatch. |
| Worker budget | Own original native registration/reservation checks and read transaction. Preserve begin/commit versus lookup failure categories, even when their underlying causes have the same type. | Validate the exact query shape; retain 503 for begin/commit failures and 403 for any reservation-lookup failure. |
| Artifact GET | For workers, check original assignment ownership and that the digest is an assigned input/preparation reference. Preserve operator access. Provide the download-only [artifact read-handle contract](controller-boundaries-proposal.md#artifact-read-handle-contract), not a database or store accessor. | Preserve `ServeContent`/ranges, response deadlines, Close-before-Release ordering and cancellation/abort behavior. Never hold SQL across the stream. |
| Artifact PUT | For workers, check original assignment ownership before existing publication/admission, integrity and output-accounting checks. An output digest need not be an assigned input/preparation reference. Preserve operator publication without worker-assignment binding. | Preserve upload streaming, declared-size handling, cancellation, publication acknowledgment and existing status mapping. Do not apply GET digest-scope checks or the read-handle contract to PUT. |
| Native job logs | Bind the original assignment and emit observation-only logs, including late batches. No durable logging store or mutation replay. | Authenticate the worker, bound/decode the batch and preserve acknowledgment/error behavior. |
| Workflow status | Expose the approval-aware read projection; existing `WorkflowStatus` alone does not include the no-server-approval waiting reason. | Supply server-local approval availability and retain registration/status/control distinctions. |
| Managed status | Reuse existing terminal/failure operations. The memory-status operation also needs owner-load versus projection failure categories from one owner load; direct reuse without stage classification is insufficient. Do not export private projection helpers. | Map managed-memory failures by stage before inspecting their causes, preserving the safe wording below and strict legacy response shapes. |
| Managed logs/archive | Retain exact original owner/source validation, detached snapshots and transfer admission. Keep private checkpoints and capability-bearing data inaccessible to transport. | Use the configured read-only source and preserve response framing, limits, no-store headers, trailers, interruption and abort behavior. |

Finite and preparation routes already call public operations for most metadata work. Their
remaining transport composition, such as CPU-plan decoding and envelope retrieval, does not
justify a generic command framework. Outbound provider/cancellation transports stay with their
current owners even if that leaves `net/http` imports in `controller`.

### Managed-memory failure stages

[`ManagedMemoryStatus`](../internal/controller/managed_memory.go) currently returns errors from
both owner loading and projection without identifying their stage. In contrast, the existing
[`managedRoute`](../internal/controller/http.go) maps those stages differently. The extracted
operation must preserve the cause and classify the stage; transport must select the stage before
using `errors.Is` on the cause:

| Failure stage | Existing HTTP result to preserve |
|---|---|
| Owner load, cause matching `sql.ErrNoRows` | 404, `managed session not found`. |
| Owner load, other failure | 500, `managed session metadata unavailable`. |
| Memory projection, any failure including `sql.ErrNoRows` | 500, `managed memory metadata unavailable`. |

Preserve the existing stage-specific static log messages; do not print underlying causes or
private metadata. A missing finite-export dependency during projection is not a missing owner.
Use the same loaded owner for projection and stage classification; do not load the owner once
in transport and again through `ManagedMemoryStatus` merely to recover the distinction. Adapt
the operation's error result or provide an equivalent narrow entry point without duplicating
the projection or introducing a global error framework.

Add synthetic wire tests for an absent owner versus an existing owner whose projection dependency
is missing and yields `sql.ErrNoRows`, asserting both status and safe wording. Keep the existing
successful/optional-state behavior: an absent optional diagnostic row is `not_collected`, not a
projection-dependency failure. Verify cause preservation in direct operation tests and review
that projection uses the same loaded owner without adding fixture-only production hooks. These
are new verification requirements, not claims about existing tests.

### Streaming lifetime and error provenance

Two non-mechanical dependencies need explicit treatment:

1. In [`managed_logs.go`](../internal/controller/managed_logs.go), terminal-frame grace applies
   only to the observation's own deadline, not caller disconnection or controller shutdown.
   Today the handler reads `c.lifetime` to distinguish these cases. Provide a narrow read-only
   lifecycle observation or an equivalent admitted-transfer property; the derived transfer
   context alone cannot distinguish all three. Do not create a second shutdown owner or change
   the existing grace period.
2. `managedLogOnlyDeadline` is also used by the background observer in
   [`job_logs_managed.go`](../internal/controller/job_logs_managed.go). It cannot simply move to
   `controllerhttp` and create a reverse dependency. Keep the shared error-origin behavior
   controller-owned through a narrow shared helper or producer operation, with one implementation
   and its domain tests. Joined independent Close/protocol failures must not become normal timeout
   completion.

Use the boundary proposal's [artifact read-handle contract](controller-boundaries-proposal.md#artifact-read-handle-contract)
for seekable content, modification metadata, cancellation, partial acquisition cleanup and the
separate Close/Release responsibilities. HTTP still owns its response-interruption callbacks.
Controller Close must cancel and join owned transfers before releasing state-root authority.
Preserve the separate caller-IO and owned metadata-completion contexts; opening or releasing a
handle must not silently change those transaction/lifetime rules.

For archives, preserve the original source/publication binding, explicit completion trailer and
abort on Read/Close/cancellation failure. For logs, preserve bounded NDJSON records and terminal
events; bare EOF or a failed terminal write is not success. Never unwrap capability-bearing
causes into response text or logs.

Exact operation/handle signatures, the narrow lifecycle observation and route-specific error
results must be settled against the then-current seams before code implementation. This is not
permission to export all existing helpers to make a file move compile.

## Test architecture and migration

Once `controllerhttp` imports `controller`, a same-package controller test cannot import the new
server package without an import cycle. Moving only `*_http_test.go` does not solve it: shared
fixtures such as `setup`, `newFiniteFixture`, `workflowWire`, `fcxWire` and `fcpWire` also support
mixed wire/domain/fault tests.

The preferred starting design is an explicit **test-only scenario bridge**:

1. Keep private setup/assertion bodies in controller `*_test.go` files as exported test-only
   scenario functions. SQL assertions, store hooks and commit fault injection remain local.
2. Put their `TestX` entrypoints in external `package controller_test`. These entrypoints import
   `controllerhttp` and pass a per-invocation constructor adapter to the scenario and its fixtures.
3. Preserve all three constructor modes in that adapter. Do not use mutable global registration,
   `init` hooks, production callback plumbing, database accessors or fixture-only runtime flags.
4. Every entrypoint that reaches a network fixture must participate, or genuinely become an
   operation-only test. Adding an `export_test.go` file alone cannot supply a constructor to
   existing same-package `TestX` functions.
5. Preserve existing test names and subprocess entrypoints, especially
   `TestMetadataCrashHelper` and its exact `-test.run` selection.

This minimizes assertion rewrites, but does not eliminate fixture-argument plumbing. The bridge
is for the controller's own external test package, not a production fixture API. Pure server
helper tests can live in `controllerhttp`; pure operation/private fault tests stay in controller.
Existing external agent/CLI/example tests require ordinary constructor/import updates.

Workflow dispatch-only tests that currently call `serveWorkflowHTTP` can move with transport.
Mixed replay/status/control tests should use the authenticated handler. Keep the worker-budget
held-connection cancellation proof at the operation seam and separately retain its wire 503
mapping. The archive binding contention test remains beside controller-owned source binding.

Validate this bridge on a representative mixed wire/fault family before committing to broad
migration. A public synthetic fixture with narrow assertion/fault helpers is an alternative only
if experience shows it is smaller; do not externalize all 128 test files by default or weaken
private fault assertions to reduce migration work.

## Affected-file map

This is an ownership map, not authorization to move whole files unchanged.

| Current area | Proposed treatment |
|---|---|
| `internal/controller/http.go`, `control_http.go`, `worker_budget_http.go` | Complete operation seams; move only authentication/routing/decoding/response code. |
| `unit_ops_http.go`, `finite_http.go`, `preparation_http.go`, `workflow_http.go`, `fixed_cpu_http.go` | Move inbound adapters/constructors after private projections are replaced with narrow operations. |
| `job_logs.go`, `managed_logs.go`, `managed_output_archive.go` | Separate observation/source/lifecycle ownership from HTTP; keep shared models and background-observer behavior with their owners. |
| `cmd/hermes-controller/main.go` | Compose the new handler without changing TLS/server/service lifetime behavior. |
| Controller test fixtures and mixed tests | Introduce the test-only bridge, preserve fault assertions and migrate the full transitive fixture reach. |
| Agent/command tests and staged-workflow example | Update handler imports/construction; keep integration behavior. |
| `docs/design.md`, `docs/development.md` | Update implemented boundaries only when the extraction lands; retire superseded proposal detail rather than retain a competing current architecture. |

## Verification and go/no-go

Proceed only when all of these hold:

- All extracted route families use narrow operations/owned handles without exposing SQL, storage
  roots or private durable owner machinery.
- Streaming lifetime observation and shared error-origin ownership are explicit.
- A representative mixed wire/fault family demonstrates a workable test bridge and its actual
  cost; the complete test migration is included in the selected scope.
- Package enforcement provides enough maintenance benefit to justify that cost. Otherwise stop
  with controller-local transport and explicit operation calls.

Required regression coverage includes:

| Contract | Existing coverage and required additions |
|---|---|
| Replay and durable commit | `commit_crash_test.go`, registration replay and resource-policy tests: pre/post-commit process loss, original outcomes, changed-body conflicts and rollback. |
| Authentication and safe metadata | `managed_http_test.go`: verified-chain/role checks, private checkpoint exclusion, no payload opens and safe post-close errors. |
| Workflow approval/status | `workflow_http_test.go`: exact replay bytes, unavailable registration, status/control without approval and no persistence of projected waiting reasons. |
| Worker-budget reads | `worker_budget_http_test.go`: read-only SQL, original reservation/registration checks, held-connection cancellation and wire mapping. |
| Managed-memory stages | Retain `managed_memory_test.go` success/role/method coverage; add absent-owner versus missing-projection-dependency wire cases with exact safe wording and operation-level cause preservation tests. Review reuse of the loaded owner. |
| Artifact GET/PUT scope | Retain transfer/ingress coverage; verify unassigned worker GET is refused while an owning worker can PUT a new output digest, foreign assignment access is refused and operator behavior is unchanged. |
| Managed logs | `managed_logs_test.go`, `managed_logs_controls_test.go`: exact owner, malformed owner rejected before source IO, Close-error provenance, slow-client cancellation and joined controller shutdown. |
| Archive transfer | `managed_output_archive_test.go`, `managed_output_archive_contention_test.go`: exact binding, trailers, independent Close failure and cancellation while metadata is contended. |
| Cross-concern invariants | Existing acceptance/readiness, every-member redundant drain, accounting, capacity-refusal atomic rollback, preparation fencing, validator cancellation/commit and workflow intent recovery coverage. |

Use the [documented contributor workflows](development.md#build-lint-and-test) and independent
correctness/engineering review for selected code changes. Retain representative metadata/no-payload-
open and transfer/validation responsiveness tests; no new payload scans or long SQL transactions.
Do not claim a latency improvement without measurement.

This design needs no live/provider exercise. Future synthetic source gates do not establish
installed/live qualification. Builds replace operational `dist/local/` paths and require the
existing owner-coordinated handoff. Do not rebuild or republish old issued agent artifacts as a
refactoring convenience. Documentation approval and successful tests confer no deployment,
service-control, provider or study-data authority.
