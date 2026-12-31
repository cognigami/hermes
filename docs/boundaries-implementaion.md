# Boundary refactoring: coordinator implementation plan

**Status: proposed execution plan; no code implementation, gates or operational work started.**

The operator requested this plan, not execution. Before starting code work, establish the actual
approved project/slices and source-test scope. Approval of client/operation work does not select
HTTP extraction. Once a bounded scope is selected, the coordinator can sequence and delegate its
ordinary implementation without seeking approval for every routine method or test change.

This file owns boundary-work sequencing and temporary status. The general
[implementation handoff](implementation-plan.md) is an entry point, not a second boundary ledger.
[Controller/client boundaries](controller-boundaries-proposal.md) owns the proposed client and
operation contracts; [HTTP extraction](controller-http-extraction-design.md) owns the separately
conditional server design. [Design](design.md) and [development](development.md) remain the homes
for implemented behavior and repository/build workflows. Do not copy their contract matrices here.

## Scope and stopping points

- **Project A:** behavior-preserving extraction of the shared client to `internal/controllerclient`.
- **Project B:** controller-local operation boundaries, starting with submission and receipt.
  Registration/poll, reports, control/read and artifact/observation work are later bounded slices.
- **Project H:** optional inbound-HTTP extraction, including remaining seams and wire-test migration.
  It requires explicit selection after actual maintenance experience and its design go/no-go gates.

A and B have no technical dependency on one another. Default to A first and serialize shared
fixture/import edits to keep integration simple. B's early slices remain useful if no later slice
is selected. Stopping with controller-local transport and explicit operations is a valid outcome;
H is not an automatic completion criterion for A or B.

All work is local source refactoring with supplied synthetic fixtures. No schema/protocol/policy
change, new backend/store/framework, real-provider requests/execution, research-data access, service
control, installation, operational-resource cleanup or artifact republication is included. The existing one-authority SQL,
replay, ownership/accounting and streaming-lifetime contracts remain unchanged.

## Proposed queue and ownership

Owners below are assignment roles, not already launched workers. Each row is a reviewable work
unit; split a row further if its actual diff is too broad. Do not silently combine the whole queue
into one refactor or interpret proposed later rows as execution approval.

| ID | Proposed work unit | Owner and principal write scope | Dependency / current status |
|---|---|---|---|
| A | Move shared client and migrate its callers/tests. | Client implementer: `internal/controllerclient`, client references in agent/commands and affected fixtures. Coordinator owns shared docs. | Independent of B; proposed, not started. |
| B1 | Submission and receipt operation pilot. | Operation implementer: new controller-local operation/test files and the two branches in `internal/controller/http.go`. | Review the existing resource-policy pattern first; proposed, not started. |
| B2 | Registration and polling operations. | Operation implementer: controller operation/test files and corresponding `http.go` branches. | Reuse B1's reviewed conventions; proposed follow-up. |
| B3 | Candidate, final and resource-stop operations. | Operation implementer: controller operation/test files and corresponding `http.go` branches. | Reviewed operation conventions; schedule after B2 by default; proposed follow-up. |
| B4 | Control/reconciliation, then worker-budget reads as separate slices. | Operation implementer: `control_http.go`, `worker_budget_http.go`, owning operations and tests. | Reviewed conventions; proposed follow-up. |
| B5 | Selected artifact-access and native job-log seams, separately. | Operation implementer: relevant `http.go`/`job_logs.go` branches, owning operations and tests. | Finalize owned read-handle/error contracts before editing; proposed follow-up. |
| H0 | Reassess benefit, remaining exports and transitive test migration; select or decline H. | Coordinator; independent read-only engineering review. | Actual operation-seam experience; code execution still requires explicit H selection; conditional. |
| H1 | Complete remaining route/source/lifecycle seams needed for extraction. | Operation implementer: narrow controller operations/tests; serialize by route family. | H selected and H0 feasibility established; conditional. |
| H2 | Prove the per-invocation test-only scenario bridge on one mixed wire/fault family. | Test implementer: assigned controller test/scenario/entrypoint files and any minimal server-package trial code. | Agree constructor shapes and a runnable representative trial with H1; conditional. |
| H3 | Extract inbound package and complete constructor/test migration. | Server implementer plus serialized test work: `internal/controllerhttp`, inbound controller files, command composition and affected callers/tests. | All required seams and representative bridge accepted; conditional. |

For every assignment, replace the broad paths above with exact owned files, a self-contained
objective, agreed interfaces, dependencies, allowed checks, one-slice effort boundary and a required
completion report. Do not let two writers edit `http.go`, shared fixtures or command imports
concurrently. A read-only reviewer may work independently while the coordinator integrates docs
or another disjoint slice. Follow [coordination](COORDINATION.md) for placement, the Eng preset,
launches, reporting and review roles; this plan adds no sibling-project contact authority.

## Per-project acceptance and handoff

### A: shared client

Move the existing implementation rather than redesigning its API. Preserve the single protocol
sentinel identity, the exported Close-origin marker and agent retry refusal through nested joined
errors. Retain caller-owned raw streaming access and do not move execution helpers just to remove
all agent imports. Follow the [client acceptance contract](controller-boundaries-proposal.md).

Add focused client tests and the direct agent retry regression; update affected command,
controller-fixture and staged-workflow references. Review actual remaining imports honestly.
**Exit:** focused tests and independent correctness review accept unchanged transport/retry/Close
behavior; update design/development for the implemented package. A can finish independently of B.

### B: explicit controller operations

Before B1 edits, agree the concrete method/result shapes, request-derived replay principals,
exact-byte outcome ownership and route-specific error categories. Use the existing resource-policy
operation pattern, not a new service layer. Keep transport authentication and controller-private
SQL in their current owners. Do not change replay-before-fresh-check ordering.

- **B1:** prove operator submission and original-assignment-bound receipt without also moving
  scheduling or terminal accounting. Test direct operations and retained wire/replay/fault paths.
- **B2:** preserve historical registration replay, changed-body conflicts, empty-poll behavior and
  atomic assignment/reservation issuance. Do not add fresh admission checks ahead of replay.
- **B3:** retain first-valid acceptance, original ownership/attempt/resource accounting, final and
  resource-stop semantics, and every-member redundant drain. No new retry or release policy.
- **B4:** preserve failure-stage provenance, not just causes/status types. Budget begin/commit and
  reservation-lookup failures must remain distinguishable; keep read-only and cancellation tests.
- **B5:** distinguish artifact GET input/preparation scope from PUT output publication. Implement
  the download-only Close/Release contract, partial-acquisition cleanup and retained-charge
  behavior. Native logs remain original-assignment-bound observations, not replayed mutations.

**Exit per slice:** migrated handlers no longer choose transactions/replay callbacks; direct tests
and existing wire/fault coverage protect the selected contract; independent correctness review
is accepted before downstream code depends on the new seam. Update authoritative docs with each
implemented boundary. Do not require unrelated later routes or H to call a bounded B slice done.

### H: conditional extraction

At H0, inventory the then-current private dependencies, exact constructor callers and transitive
network-fixture reach; the design's source counts are assessment evidence, not a migration list.
Keep the concrete controller dependency and existing constructor modes. A broad interface, SQL
exports or lost fault coverage are reasons to revise/decline extraction, not shortcuts.

H1 must account for worker admission, approval-aware workflow status, managed owner/source binding,
lifecycle observation and the background-observer/shared deadline classifier. Managed-memory
operations must distinguish owner-load from projection errors using one loaded owner, with safe
404/500 wording and cause preservation. Add the missing-owner versus missing-projection-dependency
wire cases; retain optional diagnostic absence as a successful state. Settle exact signatures and
stage results against the [reviewed extraction design](controller-http-extraction-design.md).

H2 must demonstrate explicit per-invocation constructor adapters, retained private fault assertions
and original subprocess test entrypoint names. Agree a runnable representative trial through the
documented test workflow before assignment; a constructor stub alone is not proof of preserved
wire/fault behavior. Include any minimum server-package trial code in its exact write scope and
remove or absorb temporary scaffolding before H3 integration. No global factory registration,
production test flags or database accessors. Start with one mixed family, then account for every
network-dependent test entrypoint; moving only `*_http_test.go` is insufficient. Do not retain
duplicate production handler implementations merely to make a trial pass.

H3 moves only inbound transport, updates composition and all constructor call sites, and completes
the full accepted test migration before integration. Preserve nil approvals, copied CPU limits,
route/status/encoding behavior and streaming ownership. No reverse controller import, forwarding
callback trick or router replacement. Outbound provider transports remain with their owners.

**Exit:** the design's operation/streaming/wire regression gates pass, no private authority leaks
into transport, and independent correctness plus integrated engineering review accept the result.
If the bridge trial or required exports make the cost unjustified, stop and report the reason;
do not weaken coverage or enlarge the architecture to force H through.

## Verification, builds and review

Use the [documented contributor workflows](development.md#build-lint-and-test) through provided
`build`, `lint`, `test` and `just` tools. For ordinary code gates the documented order is build,
lint, test; the operational-path exception below permits source checks first, not a false claim
that the build passed. Current `Justfile` lint uses gofmt plus repository-wide vet; if the tool
selects an unavailable formatter or another workflow, report/resolve that mismatch rather than
adding dependencies or claiming a successful lint gate.

- Use focused affected-package tests during a slice; A includes the new client, agent and affected
  commands/fixtures, B focuses on controller operations and retained wire tests, and H includes
  the new server plus all migrated callers/tests. Use documented controller test filters when
  appropriate, not invented recipes.
- At each selected project's integration checkpoint run the full Go suite, retaining the relevant
  cross-concern regression coverage linked by its design. Synthetic tests may compile fixture
  executables; that does not replace the normal-output build gate or qualify an installed image.
- `build` replaces operational `dist/local` commands. Establish the existing owner's exact safe
  handoff before replacement; do not treat this plan as authority to stop a process or drain a
  service. If that handoff is unavailable, source lint/tests may proceed with established resource
  headroom, while the normal-output build remains explicitly pending.
- A changes agent/client code: a controller-only build is not a substitute for its affected
  outputs. Do not create retained/frozen binary copies, republish old digests or refresh unrelated
  cross-target outputs to bypass an operational-path blocker.
- Reviewers are read-only, including no mutating lint. Supply selected design, exact diff, checks
  and evidence limits. Fix confirmed defects and obtain focused follow-up; a reviewer suggestion
  is evidence, not automatic scope expansion. Use integrated engineering review at project exits.

No live/provider run is required for this refactor. Record actual checks, failures and unrun gates;
do not equate local compilation, synthetic correctness, deployed generation and scientific
acceptance. A pending binary handoff blocks that gate, not unrelated authorized source work.

## Coordinator startup and closeout

1. Read `AGENTS.md`, the docs index, this plan, both boundary designs, development and coordination.
   Inspect the working change through VC tools; preserve unrelated changes and describe each
   owned change before mutation. Confirm the operator's actual selected A/B slices or separate H
   selection, local source-test authority and any build-output constraints. This document is not
   that execution grant.
2. Reconcile the selected slice with current source. Settle interfaces and exact file ownership;
   do not repeat completed historical gates or access live state as a test fixture. Assign only
   work that can proceed independently, and serialize shared integration surfaces.
3. Integrate one meaningful slice, update design/development and retire superseded proposal text,
   run permitted checks and obtain the appropriate review before downstream dependency. Report
   real blockers without inventing retries, alternate binary paths or operational permissions.
4. Keep temporary status only in the queue above: selected scope, current owner, remaining gate
   and blocker. Remove completed row instructions rather than build a completion/test-history
   ledger; source control owns ordinary history. Preserve any still-needed future prerequisites
   by updating their dependencies when an earlier row is retired.
5. Finish with changed scope, check/review evidence, explicit unrun gates, remaining work and the
   chosen stopping point. Do not mark H started or imply rollout merely because A/B succeeded.
