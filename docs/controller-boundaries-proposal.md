# Proposal: controller and shared-client boundaries

**Status: analysis and proposed work, not an implemented architecture or approval to refactor.**

[Design](design.md) owns behavioral contracts and [development](development.md#repository-map)
owns the current repository map. This document answers the repository review's concern about
`internal/controller/` concentration and the shared API client's placement. It proposes internal
refactoring only: no protocol, database, execution-policy, deployment or distribution changes.

## Recommendation

Keep one controller authority and its operation-owned SQL. Improve boundaries in this order:

1. Move the shared controller HTTP client out of `internal/agent/` into a small neutral package.
2. Complete explicit controller-operation boundaries for routes that still compose transactions.
   Start with connected metadata operations, following the existing resource-policy pattern.

Do **not** split graph scheduling, resource accounting, acceptance and managed ownership into
independent services, stores or generic subsystem interfaces. Their shared transactions often
express required invariants. Package size is a maintenance signal, not evidence that those
transactions or the one-authority architecture are wrong.

The client move and operation work should be independently reviewable; the ordering above is
not a technical dependency. The recommended initial operation slice is submission and receipt,
not the entire connected exchange.
The former step 3 is now a [separate inbound-HTTP extraction design](controller-http-extraction-design.md),
conditional on sufficient operation seams and an explicit test-migration decision. It is outside
this implementation scope; completing these changes does not automatically select it. A graph-engine
extraction is not recommended.

## Analysis and evidence

This is a static source/documentation assessment, not a performance measurement or exhaustive
correctness/dead-code audit. No service, provider, research data, live state or distribution was
accessed for this analysis. No tests or builds were run for the proposal; test references below
identify inspected coverage and future gates, not fresh results.

At assessment, the controller package excluding its Kaggle subpackage contains **80 production
Go files, approximately 15,900 lines**, plus 128 test files. The files are already mostly named
by responsibility. The problem is that package membership permits transport code to reach
transactions and implementation helpers directly; more directories alone would not fix that.

### Existing boundaries worth preserving

| Boundary | Source evidence | Consequence for the proposal |
|---|---|---|
| Controller operations versus HTTP already exist | [`resource_policy_ops.go`](../internal/controller/resource_policy_ops.go): `ResourcePolicy` and `UpdateResourcePolicy`; [`unit_ops_http.go`](../internal/controller/unit_ops_http.go) delegates to operations. | Extend this pattern; do not introduce a second service layer above the same operations. |
| Other routes already use operation entry points | [`workflow_http.go`](../internal/controller/workflow_http.go), [`finite_http.go`](../internal/controller/finite_http.go), [`preparation_http.go`](../internal/controller/preparation_http.go). | There is no need to replace all handlers or invent a uniform command framework. Some private projections still need explicit entry points before package extraction. |
| Readiness has a transaction-local seam | [`readiness.go`](../internal/controller/readiness.go): `registerReadiness`, `acceptReadiness`, `readyPackages`. | Dependency updates can be understood and tested locally without an independent graph service. |
| Provider IO is behind an adapter | [`kaggle/provider.go`](../internal/controller/kaggle/provider.go), [`managed_step.go`](../internal/controller/managed_step.go). | Keep protocol/staging implementation in the adapter and durable owner/charge decisions in the controller. |
| Validation separates metadata and application execution | [`validation.go`](../internal/controller/validation.go): claim transaction, invocation outside SQL, acceptance transaction. | Preserve this sequence rather than moving validation behind a long-running transaction or asynchronous acceptance event. |

### Concrete remaining overlap

1. **HTTP still owns parts of connected operation composition.**
   [`http.go`](../internal/controller/http.go) calls `mutate` with transaction callbacks for
   submission, registration, polling, receipt, candidate and final reports. The receipt callback
   includes its SQL update. [`control_http.go`](../internal/controller/control_http.go) similarly
   composes control/reconciliation mutations and the control-poll read transaction.
   These are real ownership seams to improve, not evidence that their present behavior is wrong.

2. **Artifact routing includes domain-access decisions.**
   `http.go` reads assignment ownership, loads assigned work, and checks whether a requested
   digest is a preparation/input reference before download. It also owns HTTP streaming and
   cancellation of response IO. Assignment access belongs with controller operations; response
   mechanics belong with transport. Moving the entire branch unchanged would preserve the mixing.

3. **Some smaller handlers mix transport with metadata work.**
   [`worker_budget_http.go`](../internal/controller/worker_budget_http.go) opens the read
   transaction around `retainedWorkerBudget`; [`job_logs.go`](../internal/controller/job_logs.go)
   binds an original assignment before emitting observations. These need modest operation seams,
   not another scheduler or durable logging store. Managed log/archive files also combine HTTP
   handling with controller-private owner/source projections and lifetime admission.

4. **The shared client has an executor-specific home.**
   [`internal/agent/client.go`](../internal/agent/client.go) provides the common HTTPS client,
   protocol sentinel and HTTP error type. Operator commands use it even when they do not execute
   work. The client file itself depends only on the standard library and contracts; the enclosing
   agent package also owns spooling, execution and platform facilities.

5. **Not every `net/http` import represents an inbound API dependency.**
   For example, [`preparation_cancel.go`](../internal/controller/preparation_cancel.go) uses an
   outbound, exact-owned cancellation transport. A future HTTP extraction should not move that
   operational policy into the server package merely to eliminate an import.

The current production import graph also includes `cmd/hermes → internal/controller` for
controller-owned response types. Moving the client alone must not be presented as eliminating all
CLI dependencies on controller/agent implementation packages. In particular, this is an ownership
cleanup, not a demonstrated reduction in CLI binary size, compilation cost or operational latency.

### Costs and alternatives

- Leaving the package layout unchanged avoids broad import/test churn and is reasonable while
  these boundaries are not being modified. This assessment found no correctness defect caused
  by package size alone.
- A neutral client has a small implementation surface but many caller/fixture references. Its
  benefit is explicit transport ownership and focused tests, not elimination of all agent imports.
- Operation methods add some wrappers. They are worthwhile only when they take transaction/replay
  ownership away from transport; wrappers that merely expose private internals add little value.
- A full HTTP move enforces the strongest compile-time boundary but has the highest test-migration
  cost. Doing it first would encourage oversized interfaces or excessive exports to make it compile.

## Transactions and lifetimes that must remain intact

| Path | Boundary to preserve |
|---|---|
| Request replay | [`Controller.mutate`](../internal/controller/controller.go) binds principal, original request ID and canonical body digest; mutation and replay outcome commit together. Exact replay precedes fresh operation checks. Empty polls deliberately do not persist an outcome. |
| Assignment issuance | [`poll`](../internal/controller/resource_schedule.go) and the reservation path coordinate original ownership, attempt/resource accounting and spool observations in the caller's transaction. Do not split selection from committed reservation. |
| Canonical acceptance | [`validateNext`](../internal/controller/validation.go) records verdict, first acceptance, dependency readiness, redundant-assignment control and terminal/resource reconciliation together. A result receipt is not acceptance; acceptance is not execution quiescence. |
| Shared-assignment drain | [`drainAcceptedRetry`](../internal/controller/control.go) requires every member to be accepted before stopping redundant work. A graph event cannot independently cancel an assignment containing needed work. |
| Qualified no-execution closure | [`retireCPUCapacityRefusal`](../internal/controller/cpu_capacity_refusal.go) runs inside `managedFinishAtomic`; proof, member charges/refunds, owners, resource reservations and managed closure must roll back together. Generic finish-on-error is not equivalent. |
| Managed provider effects | `managed_step.go` persists fenced claim/intent metadata, performs IO outside SQL, then finishes under the original operation revision. Moving an adapter must not add retries or erase uncertain effects. |
| Workflow continuation | [`workflow.go`](../internal/controller/workflow.go) commits workflow registration with its initial graph. Existing successor intent/publication/seal steps retain their distinct durable boundaries; no new event bus or successor authority is proposed. |
| Transfer shutdown | [`transfer_lifecycle.go`](../internal/controller/transfer_lifecycle.go) joins owned transfers before authority release. Caller cancellation, controller shutdown and short metadata completion contexts have intentionally different roles. |

These constraints favor controller-local operation functions receiving the existing transaction
where needed. They do not favor a generic repository API, independently committing resource or
graph service, or copying controller state into separate models.

## Proposed changes

### 1. Neutral shared client — recommended first

Proposed home: **`internal/controllerclient/`**. The name describes what it talks to, not which
executor happens to use it.

Move the existing client implementation; retain the current concrete client shape, HTTPS/mTLS
setup, timeouts, encoding/decoding limits and behavior. Update imports in connected-agent code
and `cmd/hermes`/`cmd/hermes-agent`. No production controller code uses this client: controller
command and Kaggle-adapter imports of `agent` independently use `FiniteRuntimeBinding`.
Keep existing versioned records in `internal/contracts/`; do not generate a second API model or
add typed endpoint wrappers as part of the move.

Preserve the existing HTTP-200-only success rule and operation-specific explicit ACK validation
when `Do` receives a nil destination. With a nonnil destination, callers still own semantic and
identity validation. Keep one `ErrProtocol` sentinel identity; do not create a parallel error
that existing `errors.Is` checks fail to recognize.

The non-mechanical seam is `clientResponseCloseError`: connected retry logic recognizes its
origin even when errors are joined. Export that wrapper as `ResponseCloseError` from the client
package, keeping its cause private and retaining `Unwrap`, the safe error wording and the exact
underlying cause. The agent continues to use `errors.As` before other retry decisions. Do not turn
a response-close failure into a retryable remote operation or recognize it by matching text.
Keep the existing origin-aware retry rule in the agent.

Do not move `agent.ID()` or execution helpers merely to make every CLI import disappear. Remaining
agent/controller imports should be recorded honestly; a broader identifier/response-type cleanup
would need its own concrete benefit.

Raw streaming callers in `connected_inputs.go` and CLI finite/log/archive commands deliberately
use the exposed `URL`/`HTTP` fields and own their own read/Close/cancellation/completion rules.
Keep that access and those distinct rules in the initial move; do not force streams through
metadata `Do` or unify read-only input retry with mutation retry. Existing unrelated streaming
error-policy issues are outside a behavior-preserving package move.

There is no standalone client test file today. Add focused neutral-package tests for explicit
ACKs, strict decoding, bounded remote errors, publication headers and joined Close failures;
preserve caller/integration coverage. Add a direct agent retry test proving that a nested joined
close marker prevents a later successful retry from hiding the failure.

**Acceptance:** no wire, retry, timeout or close-ownership changes; metadata and artifact client
coverage exercises the neutral package; joined close failures still prevent unsafe retries.
No new dependency is required.

### 2. Controller-owned connected operations — recommended incrementally

Keep the implementation in `internal/controller/`. Add explicit methods around the existing
transaction-taking helpers rather than exporting the database, `mutate`, or transaction callbacks.

The recommended first slice is **submission and receipt** in `http.go`: one operator mutation
and one original-assignment-bound worker mutation establish the pattern without also moving
scheduling or terminal accounting. Migrate registration/poll and the remaining candidate, final
and resource-stop reports in subsequent independently reviewable slices, followed by
control/reconciliation and the read-only worker-budget seam. Each operation owns its existing
validation, replay namespace, transaction and commit; the HTTP branch only adapts the request and
writes its result. Do not bundle workflow/provider restructuring into this work.

Interface rules:

- Inputs are the existing request records and `context.Context`. Trusted in-process methods are
  not authentication APIs. The transport still verifies mTLS, operator/worker role, worker
  admission and certificate/body identity **before calling an operation**. Operations retain
  their own record, assignment/session, reservation and policy checks.
- Preserve the exact existing `operator`/`worker:<id>` replay namespaces, request bodies and IDs.
  Derive these in explicit operator/worker operations; do not offer an arbitrary-principal
  transaction executor. Preserve original replay ordering rather than adding fresh-state checks
  ahead of the existing replay lookup.
- Preserve stored JSON outcome bytes where existing routes write them directly. Returning those
  bytes from a narrow operation is acceptable initially; decoding/re-encoding for cosmetic type
  uniformity must not silently change replay/wire behavior. Existing typed operations stay typed.
- Keep SQL and private `*sql.Tx` helpers beside their owning operations. HTTP must not choose
  commit/rollback boundaries. Do not force read-only logs or budget reads through mutation replay.
- Preserve failure-stage provenance as well as existing error/status mapping. Small
  operation-specific error categories are appropriate when the same underlying error requires
  different responses depending on where it occurred. For example, worker-budget transaction
  begin/commit failures map to 503, while any failure from its reservation lookup maps to 403.
  The transport maps these categories; operations remain independent of HTTP. Preserve original
  causes for internal classification without exposing protected causes in responses or logs.
  Do not infer the stage from error text or underlying cause alone. A global error taxonomy or
  automatic mapping framework is not part of this change.

**Acceptance:** migrated handlers no longer compose SQL transactions or replay callbacks; direct
operation tests use the existing small synthetic fixtures, and wire tests retain authentication,
status, request/body bounds, exact outcomes and cancellation behavior. No database migration.

### Artifact read-handle contract

Artifact access should be its own subsequent slice, with method-specific authorization:

- Worker GET requires original assignment ownership and a digest among that assignment's
  preparation/input references.
- Worker PUT requires original assignment ownership and the existing publication/admission,
  integrity and output-accounting checks. Its new output digest need not be an assigned input
  or preparation reference; do not apply the GET digest-scope check to publication.
- Operator GET and PUT retain their current behavior, without worker-assignment binding.

The read-handle contract below applies only to downloads (GET), not publication (PUT). The
operation must not expose the store root or database. Its admitted read result must provide:

- Content implementing `io.ReadSeeker` and `io.Closer`, the stable content name/digest and
  modification time required by `ServeContent`, and the transfer cancellation context.
- Separate content Close and idempotent admission Release responsibilities. Close closes the
  content; Release runs the existing admission/lifetime cleanup, not content closure, and does
  not guarantee durable metadata release. HTTP calls Release only after response IO and the
  content Close call have returned. Preserve the current defer ordering: content Close, stop the
  HTTP-owned interruption callback, then Release.
- Cleanup owned by the operation on partial acquisition failure: close any opened content and
  invoke the existing release path for any acquired admission before returning no handle. Keep
  the existing owned-cleanup/pending-completion rules rather than assuming cleanup succeeded.
- Unchanged caller-visible treatment of content-Close and admission-release failures. Failed
  metadata release retains durable reservations/charges under the existing logging/owned-cleanup
  rules; it is not proof of successful reservation release and must not rewrite an already
  streamed response.

HTTP retains `ServeContent`/range behavior, response write deadlines and abort semantics;
controller operations retain access/admission/authority lifetime. Do not stretch a SQL transaction
across a response stream or introduce a generic transfer abstraction for this seam. Direct and
wire tests must cover partial acquisition cleanup, Close-before-Release ordering, repeated
Release, cancellation and retained durable charges after metadata-release failure.

### Graph/execution separation — retain local seams

`acceptReadiness` already updates direct dependents in the caller's transaction. Conversely,
`readyPackages` combines dependency readiness with owners, retained candidates, managed collection
blocks, explicit overlap permission and run drains. It is not a pure graph algorithm.

Keep these facts together in scheduling eligibility. If future changes make that file difficult
to reason about, distinguish dependency maintenance from execution eligibility with local helpers
or files and focused tests. Do not create a graph engine, duplicate an in-memory readiness store,
or replace cross-concern commits with asynchronously delivered events. This assessment establishes
no need for those changes.

## Affected-file map

These are proposed implementation scopes, not new files created by this analysis:

| Slice | Principal affected files |
|---|---|
| Neutral client | Move `internal/agent/client.go` to `internal/controllerclient/client.go`; update client/error references in `internal/agent/agent.go`, `native_recovery.go`, `job_logs.go`, `connected_inputs.go`, `gate.go`, `resource_stop.go` and operator/agent commands. Update affected fixtures under agent/controller, `cmd/` and the staged-workflow example; actual execution imports remain. |
| Connected operation entry points | Add controller-local connected/submission operation files; adapt `internal/controller/http.go` while preserving its private transaction helpers in `controller.go` and `resource_schedule.go`. Add operation tests and retain wire/fault tests. |
| Control/read seams | Adapt `control_http.go`, `worker_budget_http.go` and their owning helpers; add controller-local operation methods rather than exposing transactions. Artifact/job-log/managed-projection seams are separate subsequent slices. |
| Authoritative documentation on implementation | Update design §14 and development's repository map for each implemented boundary; retire implemented proposal sections rather than maintain a competing current architecture here. Sequencing and temporary status belong in the [boundary coordinator plan](boundaries-implementaion.md), not a second task ledger here. |

## Verification and implementation boundaries

For any selected code slice, use the [documented contributor workflows](development.md#build-lint-and-test)
and arrange independent correctness review of the assembled boundary. The following are coverage
requirements, not a claim that the existing tests alone prove a new extraction correct:

| Slice | Preserve/check |
|---|---|
| Shared client | HTTPS/mTLS configuration; strict bounded metadata decoding and bounded HTTP error bodies; unchanged caller-owned streaming limits/cancellation/Close handling; joined error provenance and agent retry refusal after independent Close failure; affected agent/CLI tests and controller integration fixtures. |
| Metadata operation seams | Existing resource-policy operation/HTTP tests as the pattern; original principal/body/request replay, changed-body conflict, lost committed reply, pre-commit rollback, empty-poll behavior and historical registration replay. Add direct tests for each newly owned operation, including failure-stage categories with the same underlying cause type. |
| Ownership and acceptance | First-valid acceptance, readiness propagation, retained candidates, every-member redundant drain, and unchanged ownership/attempt/resource accounting under replay and cancellation. |
| Transfers and observations | Worker-budget original-reservation checks, artifact scope, ingress cancellation/admission, job-log binding/no authority mutation, managed log/archive close/trailer and shutdown joins. |
| Cross-concern regression | Capacity-refusal atomic rollback, managed preparation fencing, validator cancellation/commit behavior and workflow intent recovery remain unchanged. |
| Efficiency | Existing representative metadata/no-payload-open and transfer/validation responsiveness tests; no new payload scans or long SQL transactions. No claimed latency improvement without measurement. |

Meaningful success is a smaller reasoning surface: operations can be tested without reproducing
HTTP transaction composition, and the neutral client does not import executor facilities. Fewer
lines in one directory alone is not an acceptance criterion.

No live/provider test is needed to assess this document. Future source tests are synthetic and do
not replace installed/live qualification. Builds still write operational `dist/local/` paths and
require the existing owner-coordinated handoff; do not rebuild or republish old agent artifacts as
a refactoring convenience. The earlier housekeeping lint attempt reported missing `goimports`;
resolve the selected tooling workflow before claiming a full future lint gate.

## Decision requested

Select the neutral-client move and a bounded connected-operation slice if their maintainability
benefit is worth the changes. Reassess the [separately designed inbound-HTTP extraction](controller-http-extraction-design.md)
only after sufficient seams exist, using actual interface and test-migration experience; keeping
transport controller-local is a valid stopping point. Until implementation is selected, current
design, source layout, runtime authority, deployment procedures and qualification limits are unchanged.
