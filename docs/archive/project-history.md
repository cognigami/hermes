# Hermes project history

A controller restarts while its workers keep computing. A notebook returns independently validated results without joining a live worker pool. Those two cases shaped Hermes more than queueing did.

This is a **partial retrospective reconstruction** from the design, selection, deployment, boundary and discovery documents available during the documentation refactor. It is not an exact original design, an exhaustive chronology, or a new contract. No source-control history was searched. Dates follow the existing records; the order and rationale of undated decisions remain incomplete.

For current behavior, read [Design](../design.md) and the [Kaggle adapter design](../kaggle-adapter-design.md). The root [README](../../README.md) owns tested coverage. The selective [investigation and trial record](distributed-execution-discovery.md) retains failures and evidence limits behind this summary. None of these historical observations grants execution authority.

## Original direction

The November 21, 2026 discovery baseline separated three things:

- **Work:** application-defined immutable units, inputs, dependencies and acceptance rules.
- **Policy:** eligible resources, profiles, budgets, retry allowances and operating windows.
- **Attempts:** particular placements and executions of that work.

A package grouped units to reuse preparation, not to redefine their meaning or make acceptance all-or-nothing. Workers would publish completed units independently; interrupted packages could return their unfinished remainder. Operational failure could not stand in for a scientific or business conclusion.

The controller-crash requirement concerned the execution authority, not merely an interactive client. Workers needed to finish already-issued work, retain results, and reconcile with a replacement controller before uncertain work could be reassigned. Recovery would use compact records and verified immutable identities instead of reopening all historical payloads. A stale heartbeat would not prove that computation had stopped.

Connected machines and finite offline sessions would share work/result identities, but not controls. An offline notebook could not receive live drain commands. Its issued work needed its own finite bounds and handback rules.

The baseline agreed on Go but had not selected a database, protocol or precise reconciliation mechanism. It allowed staged generation as dependencies became known. The later first-release design made the shape concrete: one authoritative Go controller, local SQLite metadata, immutable artifacts, independent Go agents with durable spools, an operator CLI, and application-owned executables and validators. Native macOS coordination without a Linux VM was a deployment requirement. It was not a distributed-database or general cloud-management design.

## Selection and the narrower alternative

The initial comparison asked whether Dask could supply the required lifecycle. Documentary review found useful scheduling, dependencies and locality, but no established recovery of scheduler state and surviving computations after scheduler failure. Durable acceptance, atomic-boundary drain and disconnected exchange still needed their own layer. Dask was credible as a connected backend, not an out-of-the-box answer to that contract.

On November 22 the operator explored a smaller model: cheap retryable atomic runs, allowing repeated execution while retaining first-valid application acceptance. That could remove surviving-process adoption and some resident-package controls. It did not remove resource accounting, durable publication or finite retry bounds. The acceptable loss and duplicate-resource cost had not been measured for arbitrary applications.

Dagu became the direct-adoption candidate under that narrower model. The November 23 native v2.27.0 trial demonstrated local dispatch and brief coordinator-restart continuity. It also showed that separate queues did not supply host-wide exclusive admission and that a longer outage canceled work. Application-owned validation and result reuse were supplied by the fixture, not inherited from Dagu. Cleanup had an unresolved signaling denial. The trial did not establish a complete replacement.

Airflow's supported production deployment required Linux; the native-Mac requirement excluded it. Prefect received documentary review and was explicitly excluded as a fallback. Hermes ultimately retained responsibility for admission, independent execution, recovery and durable acceptance rather than placing another lifecycle layer beneath a workflow engine. [Why Hermes?](../why-hermes.md) owns that selection rationale, not a continuing platform survey.

## Significant changes and clarifications

These decisions are supported by the retained documents. Except where dated above or in the trial record, their exact sequence is not established.

| Change | Supported reason or consequence |
|---|---|
| Staged registration became separate sealed, fixed submissions under one logical workflow. | Later work could reference earlier canonical results without adding units to a live graph. Continuation still had to run deterministically and unattended; replacing it with human or LLM forwarding would not meet the requirement. |
| Canonical first-valid acceptance stayed separate from execution and delivery. | A differing later result could be reported without overwriting acceptance or pausing dependent work. Process exit, receipt, logs and final inventories were not validation decisions. |
| Resource-stop recovery became ordinary scheduling within existing approvals. | A retry needed a sufficient approved placement, possibly exclusive, rather than another run under the same inadequate allocation. No-fit and exhausted allowance remained explicit waits/failures, not new resource grants. |
| Managed Kaggle execution became the normal finite-cloud path; manual exchange remained a fallback. | Shared result contracts alone were not enough. The controller also needed durable ownership of staging, submission, exact-version correlation and collection. |
| Kaggle staging and recovery gained explicit checkpoints and immutable prepared-source binding. | Lost acknowledgments and observed wire differences showed why lookup absence, successful exit or a create response could not justify replay or imply readiness. Partial verified results had to survive later transfer failures. |
| Execution-slot accounting, member ownership, delivery and acceptance became explicit independent dimensions. | A genuine member final and accepted output did not prove whole-notebook exit or reusable capacity. Later exact-owned logical release policies did not turn old held-slot observations into proof of physical termination. |
| Lifetime and retry rules became mode-specific. | Connected native work gained omission of an implicit framework execution expiry. Fixed Kaggle omission and standing interrupted retry required separate qualified authority; old bounds, charges and identities could not be renewed by reinterpretation. |
| Continuation gained bounded accepted references and application-state carry. | Applications could pass accepted catalogue metadata between stages without making Hermes recursively load scientific payloads or choose scientific state. The surviving material records the interface's purpose, not a dated decision. |
| Progress observation remained advisory. | The December 8 live-log trial showed provider-mediated progress before notebook completion, including replay on reconnect. It did not make logs, stream closure or an end marker execution or acceptance authority. |
| Controller transport and operation ownership were separated. | A shared HTTPS/mTLS client removed duplicated client ownership; concrete inbound HTTP depended on controller operations without reaching private SQL, replay or source-binding machinery. Transactions and lifecycle stayed with their owners. This added no service, backend framework, protocol change or demonstrated performance gain. |

## Runner choice and reuse limits

The first finite Kaggle implementation reused the Go agent through a generated Python bootstrap. The November 28 computation proved that path feasible. It did not prove that an ordinary notebook writing result/completion files would have been insufficient. The trial record explicitly criticized pursuing deployment problems before establishing that need. The November 29 direct Python baseline subsequently showed the supplied NumPy calculation could run without the agent. Neither observation selected or implemented a notebook-only replacement.

Dagu source reuse remained optional. Durable publication and native lifecycle/watchdog mechanisms looked more useful than extracting its RPC, persistence or graph runtime wholesale. The inspected code and tests were **GPL-3.0-or-later**, with no special copying exception found; the [reuse assessment](distributed-execution-discovery.md#optional-source-extraction-and-licensing) neither settled Hermes's distribution policy nor authorized incorporation.

## What the trials established

The retained [trial record](distributed-execution-discovery.md) distinguishes local documentary/source evidence, synthetic runtime checks, operator-reported service outcomes and actual Kaggle examples. It preserves failed attempts as failures, including manual salvage before automatic collection worked, and the disclosed December 1 overrun of a read-only restriction.

The successful examples were bounded: one Intel Mac service fixture and supplied synthetic Go/Python calculations on observed Kaggle environments. They did not establish other-host/LAN behavior, arm64 execution, reboot/login recovery, arbitrary applications, hard containment, universal image/mount semantics or real-account successive-session recovery. Later source changes do not retroactively qualify those cases. Historical cleanup and logical deletion acknowledgments prove neither physical erasure nor reusable capacity.

