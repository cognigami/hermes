# Hermes implementation plan

## Purpose and authority

This is the implementation handoff and temporary task ledger. The local Python, supplied-input
Kaggle and automatic-input normal-command example paths pass within their recorded S7/S10 scopes.
The operator has approved local wrap-up and accepted automatic external-slot recycling as excluded
from this release. Completion of this slice does not certify every platform or deployment.
[Design](design.md) owns architecture, identities, state transitions and operating contracts;
[this plan](implementation-plan.md) owns delivery sequence and temporary task status.
[Coordination](COORDINATION.md) owns delegation, launch, messaging and review rules.
If implementation exposes a contract problem, resolve it in the design rather than silently changing it here.

**Current authority: local wrap-up only.** The operator has approved final documentation, human/AI
usage instructions, recording reviewed changes and removal of owned retired private trial files,
while preserving the result, credentials, original artifacts and shared caches. No further provider
request, cloud run, deployment, privileged command or other-host operation is included. The bounded
Intel-Mac installed-service trial passed and both temporary services were uninstalled; retained
native evidence stays preserved. Its November 30 **10:30 p.m. Eastern** deadline is historical,
not a daily cloud deadline. Agent `sudo` is unavailable; never reroute it through another tool.

The automatic-input normal-command example now passes end to end (discovery §23), following earlier
supplied-input qualifications (§§17–19). The operator explicitly accepted **automatic Kaggle external-
slot recycling as unsupported/out of scope for this release**. The concrete deferred work is below;
more happy-path runs do not prove its missing provider guarantee. The coordinator alone owns any
separately authorized provider/credential operation. Never retry unknown Start/PUT/Create/Save,
renew old windows, infer capacity from completion/deletion or resurrect cleaned trial resources.
The selected path retains the Go finite agent and image Python; no interpreter copy, translation,
agent-free backend, production-data access or broader deployment certification is implied.

Perry access/contact, scientific/study data, sibling-agent contact, other hosts, reboot/logout and
unrelated deployments remain outside authority. Reuse existing workers for bounded disjoint work;
no fresh agent launch is needed. Preserve original artifacts, historical trial settings/packages,
user data, shared caches, retained native trial evidence and unrelated files.
Before any Perry access, integration or contact, consult the operator; never use a running study as a
fixture. Sandbox denials remain boundaries: report exact denied access without another tool/path
workaround. Neither this plan, a successful trial nor a review expands authority.

Deliver the custom Go controller, agent and CLI: one transactional local SQLite metadata root,
immutable artifacts, native macOS coordinator and LAN Mac agents, plus managed finite Kaggle CPU sessions.
Windows/WSL execution and GPU admission are deferred; compilation alone never admits a platform.
No active-active authority, generic cloud manager, arbitrary checkpointing, second scheduler or research planner.
Application numerical code and actual Perry adoption remain outside Hermes implementation scope.

## Coordinator operating model

Default to delegating substantial bounded implementation, investigation and independent review;
keep small integration edits local. The coordinator retains architectural context, decisions,
interface ownership, sequencing, integration and operator communication—not merely message forwarding.
Delegate only when independent work can continue. Agree shared contracts first; serialize shared files.

Follow local [COORDINATION.md](COORDINATION.md), including for descendant launches:
- Verify `HERDR_ENV=1` and use the coordinator's inherited `HERDR_WORKSPACE_ID`.
- Launch every worker/reviewer in a **tab in that workspace**, never a split or the visible workspace.
- Pass the exact Pi option `--presets:preset eng`; assign roles in the brief.
- Through the provided Herdr tool, create a tab with explicit workspace/cwd and `--no-focus`;
  use returned `result.root_pane.pane_id` for `agent start … --kind pi --pane … -- --presets:preset eng`.
- Use `session_list` to identify sessions and `session_send_message` with `report_back: true`
  for requested reports, `false` for one-way messages. Do not use unreachable legacy tool names.
- Continue useful work after assignment; if only the response remains, end the turn. Do not poll or sleep.
  A timeout does not prove non-delivery; inspect before assigning duplicate work.
- Brief each worker with cwd, exact allowed files, design/interface references, authority limits,
  dependencies, meaningful checks and completion report. Reviewers are read-only by default.
- No cross-project contact without explicit authorization; do not operate Perry through a worker.

Use one fresh correctness review at each meaningful dependency boundary. Review may cover a coherent
assembled slice, not every edit. Obtain an independent engineering/integration review after major
cross-module integration and before release. Review concrete behavior and failure arguments, not test counts.
Coordinator evaluates findings, applies minimal warranted corrections and requests focused re-review.
No statistical-finance panel is needed for application-neutral infrastructure fixtures.

## Task ledger and dependency map

All entries start unassigned and not started; update this table rather than creating a second tracker.
Dependencies mean integrated, reviewed behavior, not merely an interface stub.

| ID | Slice | Depends on | Suggested owner | Status |
|---|---|---|---|---|
| S1 | Foundation and executable contracts | implementation release | hermes-foundation | Complete: full build/lint/test passed; independent correctness review and focused re-review passed after three contract fixes |
| S2 | Complete local acceptance path | S1 | hermes-foundation (vertical slice); coordinator (artifact integration) | Complete within synthetic-local leaf-process scope: full build/lint/test and commit-crash evidence passed; independent correctness and engineering reviews plus focused re-reviews passed after four fixes |
| S3 | Independent execution, control and recovery | S2 | hermes-foundation (recovery); coordinator (interfaces/integration) | Complete within synthetic leaf scope: full checks and independent correctness/engineering re-reviews passed after three fixes. Generic descendants/native services remain unqualified |
| S4 | Aggregate admission and resource recovery | S3 | hermes-foundation (host/resources); hermes-readiness (indexed helpers) | Implemented and reviewed within supplied-input native-Darwin leaf/accounting scope. Agent/controller regressions, aggregate admission, immutable issued rights, both resource-evidence orderings, sufficient bounded retries, retained ingress/spool and child/scratch checks pass; coupled follow-up review clear. No hard quota, arbitrary descendants, real multi-host/service or Linux/Windows/GPU/cloud qualification inferred |
| S5 | Qualified native build/service packaging | S3; S4 for admission | hermes-integration-review (packaging implementation role) | Both-role uninstall inspectors and trial safety reviewed; four Darwin packages built/checked for the immutable staged snapshot (arm64 compile-only). The corrected current-source amd64 installed-service trial now passes on the operator's Mac (§22), including strict leaf cleanup, restart, persistent stop/start and safe uninstall/reinstall. Reboot/login, agent crash, LAN/other hosts and arm64 execution remain unqualified. Current-source Darwin arm64 commands also compile in isolated development output without replacing historical packages. Native synthetic compute is rehearsal-ready; physical iMac/Mini, arm64 execution and real LAN/service qualification remain pending |
| S6 | Finite runner and explicit exchange | S3 | finite worker | Implemented and correctness/engineering reviewed within registered native-Darwin supplied-input leaf scope. Two-member real-mTLS raw/final exchange, partial/repeated import and ACK, no-replay recovery, exact managed-source/ACK accounting and operator HTTP original-rights/tight-budget regressions pass. Repository build/lint/tests pass; controller suite separately passed fresh. Domain validation deliberately not exercised. Linux/cloud/cold-host reservation and service/hard-quota/descendant qualification remain outside this gate; the approved fixed-profile Kaggle CPU planning extension is tracked in S7 |
| S7 | Managed Kaggle lifecycle | S4, S6 | platform-adapter worker | Implemented and source-reviewed within supplied-input scope: fixed four-core CPU planning, original resource/runtime authority, compact publication, immutable source pins, strict opt-in one-owner service activation, cancellation/join, exact-version path inventory with optional lengths, bounded collection/partial ACK/recovery and baseline-accounted executable deployment. Prior assembled build/lint/tests passed, with fresh coupled suites and cached final reuse reported honestly. One separately authorized real Kaggle CPU computation now passed: a generated Python bootstrap ran the Go agent and Go synthetic application; operator-mediated exact-version retrieval, ordinary finite import and the native application validator produced one accepted/quiescent unit. Follow-ups S7-KPy/S7-Auto now add a supplied Python application and one clean automatic managed-library run; installed services, arbitrary applications/Perry, hard limits, rollover, whole-environment termination and reusable capacity remain unqualified. Cloud notebook/dataset deletion was acknowledged; disposable local trial material is cleaned up. See [the factual trial summary](distributed-execution-discovery.md#17-first-real-finite-synthetic-kaggle-computation--november-28). The agent-only probe was superseded without submission. The operator selected retention of the Go agent; a notebook-only alternative is neither implemented nor selected. Keep further checks application-neutral and within actual authority. Automatic staging is qualified separately in S10-Live; external-slot recycling is excluded |
| S7-P | Ordinary Python example and local integration | S2; existing native protocol | existing finite worker; coordinator | Complete within local supplied-synthetic scope: six Python calculation/validator tests and a fresh explicit native connected-agent/mTLS test pass; the independent analytic validator accepts the NumPy regression. Build/lint and one fresh full Go suite pass; source correctness review clear. Interpreter stays in its existing environment; no provider operation, interpreter deployment, physical-host qualification, Perry integration or Kaggle runner selection |
| S7-KPy | Live Python study qualification | S7-P; existing S7 finite path | coordinator (all provider operations); existing source worker/reviewer | Complete within supplied-synthetic/manual-exchange scope: direct NumPy baseline and Python zipapp through the existing finite agent produced identical correct result bytes on Kaggle. Ordinary ingress and independent native validation accepted one quiescent unit; both notebooks and the input dataset have deletion ACKs. No interpreter copy, arbitrary application/Perry support, replacement-backend selection or whole-environment/capacity qualification |
| S7-Auto | Live managed Python submission and collection | S7-KPy; managed service/source pin/HTTP path | coordinator (all provider operations); existing source worker/reviewer | Complete within supplied-input library scope: a fresh Python owner passed automatic Save/exact-source correlation/collection/raw+final ACK/native numerical acceptance without manual submission/import/resume. Earlier interrupted jobs also recovered with original pins/execution/deadlines. Confirmed wire fixes cover Save path-reference/URL pairing, CPU shape `None`, and omitted default status; download origin includes exact `:443` via configuration only. Build/lint/focused provider and fresh full Go suite pass, plus six Python tests/native check; correctness review clear. No installed service, dataset automation, Perry, rollover or external capacity qualification |
| S8 | Automatic application successor integration | S3; S7 for rollover integration | hermes-readiness (continuation implementation role) | Core/example, resource bridge and live operator mTLS/CLI/startup integration pass checks and scoped reviews. Production startup/unconfigured restart exercised. Fresh supplied-synthetic three-stage numerical qualification passes independent review and tests through real native-Darwin mTLS/library services, application children, domain validation and automatic 14→55→91 continuation; restart/no-extra-attempt, explicit stop/history and retained allowance-blocked intent checks pass. Not a production CLI/service/cloud/Perry qualification. S7 rollover/usage hooks remain pending |
| S9 | Operator interface and documentation | S4–S8 | CLI/documentation worker | Incremental controls/docs delivered with prior slices. Fixed-profile CPU planning CLI/operator route and server-owned local approval/configuration are implemented, tested and correctness/engineering reviewed; operator-mediated finite and one supplied-input automatic managed-library Kaggle CPU trial passed; foreground normal-command qualification and combined regression gates pass. Bounded installed-service behavior now passes on this Intel Mac; other-target/LAN, cloud gaps and final deployment acceptance remain pending |
| S9-CLI | Application-neutral controller startup and operator qualification | S7-Auto; existing CLI/planning/service configuration | existing source worker (startup flags/tests); coordinator (operator path/docs/live qualification) | Implemented and source-reviewed: existing runtime/validator/profile configuration and ordered literal validator argv exposed with preserved synthetic defaults. Focused command tests pass. Real normal-binary operator flow passed artifact upload/submission, planning restart, service-only restart, automatic Python/Kaggle acceptance, three graceful exits and offline local-quiescence check. Cloud deletion and local cleanup complete; combined native-agent/full regression gate passes. No registry/backend/dataset automation or physical-host deployment |
| S9-Native | Application-neutral connected agent startup | S9-CLI interface; existing native execution | existing source worker; coordinator | Source implemented/reviewed, focused commands pass: normal agent runtime/profile IDs and artifact-size bound now expose existing configuration with preserved defaults and literal argv. Compiled child integration accepts custom IDs and stages a real input above 1 MiB. Fixture transfer reservation corrected to cover that input. This exposed an existing validator metadata-cancellation race; reuse detached short metadata contexts while the actual child remains cancellable, with deterministic commit/cancellation regressions and the combined full gate passing. No new policy, backend or physical-host deployment |
| S9-Stop | Controller metadata shutdown regressions | S9 native/CLI gates | coordinator (production); existing test worker | Validator and workflow short metadata steps detached from automatic SQL cancellation while actual application work remains cancellable. Original-context guards precede new reservations/successor work. Existing commit-seam tests cover durable intent/acceptance, deferred successor replay and unchanged mixed SQL/fatal failures; selected controller regressions including production startup/restart pass (10.979s), and the final assembled full gate passes |
| S10-Cancel | Native connected shutdown error ownership | Existing agent lifetime/completion channel and CLI exit contract | source worker (bounded investigation); coordinator (decision/integration) | Implemented and reviewed: retain late owned completion, control/delivery, execution/reporting and close failures through existing channels/joins. Share one strict pure-cancellation rule across both commands; genuine errors remain visible. Deterministic bounded regressions and the assembled full gate pass. No new lifecycle framework, provider operation or physical deployment |
| S10-R9 | Representative metadata efficiency acceptance | S9/S10 regression gates; design §15 R9 | existing test worker (bounded source/test plan); coordinator (interface/integration) | Complete within supplied-synthetic local scope, source/measurement reviewed: 128 native-validated small results with one shared verified 16-MiB preparation artifact; zero canonical payload-open attempts during measured status/ACK replay/idle validation/fresh polls/reopen. Held admitted transfer and native validator coexist with control/status/report responses and 257 bounded polls reaching work beyond 256 ineligible packages. Positive and failed-open controls prevent a vacuous zero count. Full build/lint/test, explicit Python/native and arm64 compilation pass; no production metrics framework, new SLO, physical-host or broad workload claim |
| S10-Input | Automatic managed input staging preparation | Existing supplied-input owner/state machine; design §15 managed contract | existing source worker (read-only source/wire facts); coordinator (decision/interfaces) | Complete local building blocks: immutable manifest/checked byte totals, private checkpoint/migration/CAS/recovery, upload/create wire codecs, one-attempt API/unsigned exact-origin PUT and read-only inspection. Reuse original CPU-stage validation/catalog/accounting and keep capabilities private. Source review and regression checks pass; Stage and explicit service composition are recorded below. Public SDK findings are in §20; S10-Live now qualifies the exercised automatic example. General server/mount guarantees and resume remain unqualified |
| S10-Stage | Checkpointed automatic input staging in library execution | Private input state, one-attempt transport/inspection | existing provider worker (Stage algorithm); existing controller worker (factory/pin ordering); coordinator (contracts/integration) | Implemented and source-reviewed within local HTTPS scope. Single-use automatic provider snapshots prevent repeated effects even when saves are idempotent; intent/handle/completion checkpoints preserve unknown effects on restart. Controller injects original catalog/checkpoint authority, defers source until the ready/staged claim, pins before Save and preserves supplied mode. Focused faults, build/lint and the full suite pass (controller 212.640s fresh). Explicit service configuration is recorded in S10-Config and actual example-path qualification in S10-Live. General mount/version and resume guarantees remain absent |
| S10-Config | Explicit automatic-input command service setup | Reviewed local Stage/factory library | existing provider worker (configuration/deferred renderer); existing controller worker (local HTTPS/production-entry tests); coordinator (integration/docs) | Implemented and source/fixture reviewed. Strict mutually exclusive `input`/`input_staging` configuration uses one original sealed owner and bootstrap agent identity; current ready/staged phase gates rendering. Local HTTPS plus actual run() child tests prove pending-input stop/restart, inspection-only recovery, pin-before-single-Save, opaque recovery, original bounds and held slots. Focused command tests pass fresh (3.897s), full suite passes with cache, and full controller rerun passes fresh (215.947s). Build/lint, Python/native acceptance and arm64 compile pass. Local entry/restart scope only; S10-Live separately establishes the real automatic example, not execution from an installed controller service |
| S10-Remainder | Explicit multi-owner partial-result/remainder proof | Existing planning/final/candidate APIs; reviewed automatic fixed-owner service | existing controller worker (new synthetic integration tests); coordinator (contracts/integration) | Complete and source/measurement reviewed, test-only. Bound partial final plus actual native validation preserve accepted/pending/interrupted distinctions; only never-started remainder enters a distinct available slot. Lost planning ACK/restart replay preserves owner/rights/counts/charges. Positive eligibility controls prove held-slot cap and sticky uncertainty remain authoritative despite raw COMPLETE/EOF/finals. Focused cases and full suite pass (controller 211.300s fresh). No scheduler/replacement manager, capacity release, renewed windows or inferred run/workflow filter |
| S10-Issuance | Minimal finite preapproved planning caller | Existing request replay/selector/planner and fixed-owner service | existing controller worker (narrow planning validation/expiry); existing command worker (frozen configuration/thin caller); coordinator (contracts/integration) | Implemented and combined correctness/engineering source reviewed. Explicit `plan_request` XOR `owner_id`; repeat the existing flag for at most 64 frozen entries using existing planning limits. Metadata preflight, hard-before-cap diagnostics, exact wait outcomes, cache-first replay/current-owner bind, original cutoffs and joined loops are covered. Real-cutoff replay, two independent entries, bad later credentials/server TLS and SIGTERM fixtures pass. Build/lint/full suite pass (controller 218.524s fresh; command focused 6.552s fresh, then cached). No new ledger/selector/allocator, sliding window or capacity reuse; no account operation authorized |
| S10-Capacity | External-slot recycling follow-up | Existing strict no-release contract; provider clarification | coordinator; operator for support contact | Deferred and explicitly excluded from this release. Bounded SDK investigation is complete (§21), not an invitation to repeat it. Next action is the exact support question and endpoint/field GO/NO-GO table below; no implementation or live trial until its missing contract is established |
| S5-Stop | Bounded native launchd removal | Operator-run current-Mac service trial | existing command worker (minimal wait/tests); coordinator (integration/operator evidence) | Corrected successful bootout followed by still-registered observation using at most ten 0.1-second known-state waits. Unknown/stuck still fails, one bootout, unchanged inspector/deletion gates and 4s leaf proof. Source review, build/lint/full suite and the corrected operator-run native trial pass. Final temporary services uninstalled; state retained (§22) |
| S9-Status | Safe managed-session operator status and failed-PUT diagnostic | Existing public owner projection and one-shot PUT | existing source worker; coordinator | Implemented, source/fixture reviewed and gated: mTLS operator-only metadata GET, strict identity-checked CLI and one safe numeric/boolean log at actual failed PUT, not checkpoint replay. No private state/payload/provider probes; original error causes unchanged |
| S10-Live | Automatic-input normal-command Python/Kaggle qualification | S10-Issuance, S9-Status, exact observed wire checks | coordinator; existing source/measurement reviewer | Passed one unchanged NumPy example: automatic upload/private-v1 preparation, Save/correlation/collection/native validation, accepted=1/quiescent with no failures/manual import. Result exactly matches the prior 347-byte output. Logical cloud deletion acknowledged; five owned local trial/probe roots cleaned after safe evidence retention. Evidence/provenance/earlier failures are in §23. General mounts/version guarantees and slot recycling are not inferred |
| S10 | Integrated first-release acceptance | S9 | coordinator + independent reviewers | Bounded native Intel-Mac service and automatic Python/Kaggle example paths pass, with final source/results reviewed and gates green. Human/AI use instructions and local cleanup complete this slice; general release certification still excludes untested other targets/LAN/reboot/agent-crash/arbitrary applications/hard containment. External-slot recycling is an accepted exclusion, not an unresolved gate for this bounded release |

The stable S9/S10 shutdown slice passes build (`1796054098367`), lint (`1796054100118`),
and full tests (`1796054101857`): controller 203.831s fresh, agent 15.204s fresh, both command
packages fresh; some unchanged packages used Go's cache. The explicit Python check passes six
cases (0.735s) plus real native Hermes acceptance (0.589s). Darwin/arm64 commands compile only;
no foreign execution, historical-package replacement or physical deployment occurred.

The Python zipapp qualification uses the existing platform interpreter without relocating it;
it proves one working application packaging option, not a Kaggle requirement for Go. Automatic
managed submission/correlation/collection now passes in both supplied-input library and normal
compiled-command scope. The current Mac's bounded installed-service trial and automatic-input normal-command example also
pass. Other-target/LAN qualification and application-specific compatibility remain separate work;
automatic external-slot recycling is an accepted exclusion with a concrete deferred support gate,
not a reason for more isolated binary probes or blind cloud runs. Current backend selection and limits are in design §12.

Deliver S2 early, then harden its real end-to-end path rather than prebuilding a framework.
After S3, S4/S5 and S6 can proceed in lanes with disjoint ownership; reserve shared agent/controller
entrypoints for coordinator integration. S8 can proceed alongside S7 against an agreed submission interface.
CLI coverage grows with each slice; S9 completes it rather than withholding all operator controls until last.
Publish interface changes before downstream work; do not let concurrent workers independently redefine schemas.

## Ordered slices

### S1 — Minimal foundation and contract fixture

Candidate ownership: `go.mod`, `go.sum`, `Justfile`, `internal/contracts/`, `testdata/synthetic/`,
`docs/development.md` for authoritative build/lint/test/dependency workflows. Coordinator owns initial package/interface decisions.
Choose and pin Go toolchain, SQLite driver and minimal dependencies during implementation;
keep agent dependencies compatible with `CGO_ENABLED=0`. Keep SQL beside its owning operations.
Use standard Pi `deps`, `build`, `lint` and `test` workflows; document supported discovery/recipes,
including eventual `just build-agent <goos> <goarch>`. Do not invent commands before wiring them.

Define bounded versioned manifests, application stdin/stdout protocol and validator verdicts needed by S2.
Keep application unit, reusable package, execution assignment and platform session distinct.
A synthetic executable prepares once, waits for unit grants, emits files/results and supports controlled failures;
a synthetic validator distinguishes domain rejection from operational failure. No research inputs.
**Acceptance:** fixture runs through the declared protocol; same scientific unit/spec stays identical across
placement/profile changes; incompatible re-registration is rejected. Review contracts before S2 depends on them.
Do not generate unused platform scaffolding or a generic repository abstraction.

### S2 — Local complete vertical slice

Candidate ownership: `cmd/hermes/`, `cmd/hermes-controller/`, `cmd/hermes-agent/`,
`internal/controller/`, `internal/agent/`, `internal/artifacts/`; worker owns this lane initially.
Implement artifact ingress, a local metadata authority/root lock, run sealing, assignment receipt/journal,
one admitted package process, per-unit publication, isolated bounded validation, acceptance and status.
Use the real connected contract on an authorized local test endpoint, not an in-process fake replacing ownership.
Persist mutating request IDs and outcomes; reserve before reply and journal before execution.

**Acceptance:** submit a multi-unit package; accepted prerequisites release dependent units; CLI exit has no effect.
Only durable blobs can acquire metadata references. First application-valid candidate to commit is canonical;
identical redelivery is idempotent, differing candidates warn without pausing acceptance or unrelated work.
Validator failure is not a scientific negative. Reject malformed manifests, undeclared paths and oversized messages.
Crash at artifact/transaction/ack boundaries without losing acknowledged data or accepting missing bytes.
Independent correctness review follows the full path, including SQL uniqueness and raw-publication acknowledgment.

### S3 — Ownership, outage, drain and restart

Candidate ownership: `internal/agent/` journal/start gate/spool, `internal/controller/` reconciliation/control,
`internal/platform/` macOS process-tree backend; serialize edits with S2 or hand off those directories.
Persist finite bounds and control revisions; serialize unit grants with drain. Keep controller and agent lifetimes
independent. Restart reconciles owned trees, inventories and pending candidates before allowing new starts.
Implement explicit uncertainty, terminal evidence and lost-spool recovery rather than timeout-driven duplication.
Assess narrow Dagu publication/native lifecycle mechanisms here or in S2 only if useful; see discovery §§11–12.
Reuse is optional, not an adoption milestone or mandatory fork. Before copying source/tests resolve licensing
and notices; otherwise write the minimal local mechanism. Do not import Dagu's engine/protocol/state model.

**Acceptance:** kill controller while work runs; agent continues only issued finite work and retains results.
Recover without restarting those units or replaying accepted units. Lost reply/ack retries the same assignment.
An unreachable agent or stale heartbeat never licenses reassignment. Agent restart with surviving children
establishes quiescence or reports uncertainty, never silently starts another tree.
After confirmed termination plus irrecoverable spool loss, reconcile retained candidates/validation first,
record operational data loss, then retry only missing units—do not demand an impossible final inventory.
Drain acknowledges a start-grant barrier, enforces deadlines against the full owned tree and reports delivery
separately from quiescence. Persisted stop/pause survives controller, agent and service restart.
Review the failure matrix and two-worker drain behavior independently before scheduling expands.

### S4 — Aggregate scheduling and automatic resource escalation

Candidate ownership: controller scheduling/admission files, agent admission files, contract resource fields;
agree exact files with S5/S6 rather than granting overlapping whole-directory scopes.
Use stable indexed ready ordering, capability/data restrictions, then optional cache locality.
Reserve preparation, application/native children, transfer and validation overhead against aggregate host budgets.
Keep observed inventory distinct from approved limits; unknown or unavailable required enforcement blocks admission.
Policy changes affect unassigned work; issued work keeps its recorded profile until acknowledged handback.

**Acceptance:** concurrent synthetic packages cannot over-admit the host. Independent work continues while a unit
awaits capacity or validation. After quiescence and result reconciliation, resource failure automatically selects
a sufficient larger/exclusive same-host allocation or another eligible bigger worker within approved limits.
Exclusivity must actually provide sufficient allocation, not merely remove neighbours under the old small cap.
Never repeat the known inadequate profile; persist bounded retries/backoff and explicit exhausted/waiting reasons.
No per-failure approval. Verify status/recovery/readiness use indexed metadata and zero accepted-payload reads
or full-byte hashes after boundary verification. Exercise bounded transfers/validators while controls remain responsive.

### S5 — Native capability qualification and service/build packages

Candidate ownership: `internal/platform/` target files, `deploy/agent/darwin/`, build packaging recipes,
controller service packaging and operator lifecycle documentation. Coordinate manifest changes with S1 owner.
Provide explicit target builds with binary, install/uninstall scripts and service templates together;
target hosts need no compiler, Go, `just` or checkout. Preserve design ISA baselines and agent cgo-free builds.
Qualify macOS `launchd` controller/agent supervision as separate services; reject unproved hard-limit profiles.
Linux notebook finite startup belongs to S6/S7, not a speculative persistent Linux service rollout.
If any additional persistent OS target is claimed, select/qualify its service backend and bundle its scripts first.

**Acceptance:** inspect each deployment directory and verify target/version/capability reporting.
In an explicitly released host exercise, repeat install/uninstall, start independently of interactive login,
restart a failed service without replay, and confirm intentional stop stays stopped.
Uninstall confirms owned process termination, unregisters service and removes binaries/credentials while preserving
unpublished results/recovery state; purge is explicit. Uncertainty or incomplete cleanup is reported honestly.
Compilation, script presence and synthetic process tests do not alone certify service deployment or containment.
Review platform claims against actual evidence, including macOS memory-enforcement limitations.

### S6 — Same agent, finite execution and exchange

Candidate ownership: finite-mode files under `internal/agent/`, controller export/import files,
CLI exchange commands and synthetic bundle fixtures. Reuse S2/S3 execution, journal and publication code.
Reserve exact members transactionally before export; bind single-use assignment/session identities and deadlines.
Provide compact result inventory, incremental per-unit artifacts and partial idempotent import.
**Acceptance:** disconnected execution stops new grants and flushes results within original bounds;
interruption before a final envelope still permits usable published units. Import twice without duplicate acceptance.
No implicit live drain, remote refill or permission to execute a copied bundle twice.
Uncertain dispatch remains reserved; terminal evidence plus retained-result reconciliation precedes missing-unit retry.
Test finite Linux startup with synthetic inputs when released; no service installation is needed in notebooks.

### S7 — Managed finite Kaggle CPU sessions

Candidate ownership: `internal/controller/kaggle/` (one adapter, not a second scheduler), finite staging assets,
provider fixtures and adapter-specific operator documentation. Keep credentials on the submitting host.
Use a fake provider first, then only explicitly released private synthetic cloud exercises.
Persist session owner/member reservations, submission intent, exact external version, original deadlines and collection.
Separate `max_sessions` from `workers_per_session`; capacity examples are not account entitlement or defaults.
Do not cross dependency barriers or wait indefinitely to fill a session.

**Acceptance:** automatic stage/submit/track/collect reconciles ambiguous submissions without blind resubmission.
Controller restart preserves ownership/deadlines. Collect shared session output once and fan out members idempotently;
a failed member/pending collection does not block unrelated work. Keep valid files saved before HTTP429 or later errors.
Stop grants early enough to save/retain output before the platform hard cap; reconcile termination and candidates
before rollover. Reuse compatible saved preparation where supported, not vanished container-local caches.
Enforce allowed input locations/privacy and approved cumulative capacity/budget; no provisioning or policy inflation.
Fresh correctness review covers ambiguous submit, partial retention and once-only collection before real submissions.

### S8 — Deterministic application successors, not manual phase forwarding

Candidate ownership: `internal/controller/` logical-workflow/submission records and API files,
`examples/staged-workflow/` synthetic application adapter; keep scientific selection outside infrastructure.
Seal each graph. Application continuation reads accepted/terminal metadata and a pinned decision/freeze artifact,
then automatically submits the next fixed graph or records its prescribed stop under the logical workflow ID.
Persist intended successor/request ID and reconcile creation idempotently; no live Pi/LLM or review timer.
**Acceptance:** restart before and after successor submission yields one successor. Explicit workflow stop remains
stopped through service restart. Cumulative elapsed/progress history, actual configured budgets and stop state
survive submissions and Kaggle rollover; do not invent a whole-workflow deadline or reset allowances.
Reference earlier acceptances and compatible preparation rather than repeatedly preparing the accepted prefix.
Review the synthetic application boundary; actual Perry integration requires separate authorization and ownership.

### S9 — Complete CLI and authoritative operator documentation

Candidate ownership: `cmd/hermes/`, focused operator docs linked from `docs/README.md`;
coordinator serializes shared documentation/index edits. Expose the design's API-equivalent controls and stable
metadata-only status: accepted versus execution-complete, last progress, delivery, uncertainty and blocked reasons.
Document inventory/admission, credentials, supported builds, service lifecycle, finite recovery, managed Kaggle,
resource policy, stop/resume and manual reconciliation—including the duplicate-risk override distinction.
**Acceptance:** a fresh reader can operate a synthetic workflow with packaged artifacts, understand pending drain,
and recover a lost response without creating work twice. State precisely which targets/capabilities were exercised;
mark unexercised host/cloud behavior, deferred Windows/GPU and machine-loss/manual restore limitations honestly.
Do not duplicate contract definitions or promise disaster recovery not implemented and exercised.

### S10-Input / S10-Live — Automatic input preparation and qualification

Manifest/checkpoint, one-attempt transport, explicit Stage/factory/service setup and finite
preapproved callers are implemented and reviewed. Local HTTPS/fault/restart tests cover the
negative paths; the December 1 normal-command trial now passes the full automatic example.
Exact observed create-reference/URL pairing and distinct history/status literals replaced the
unqualified local hypotheses. Design §12 owns those contracts; development owns configuration and
human operation; discovery §§20/23 own source findings, failed trials and actual evidence.

The final stable source gate is build `1796144026353`, lint `1796144028664`, focused
`1796144030684` and full `1796144205034`: controller 221.387s and contracts 1.474s fresh;
unchanged packages cached. Explicit Python six tests/0.690s, native acceptance/0.606s and
Darwin/arm64 compilation pass. Source and normal-driver/result measurement reviews are clear.
The real path accepted one correct quiescent unit without manual import, with the external slot
still held/nonterminal. Retained safe output is `dist/qualification/kaggle-auto-181578c90a8a/`;
its summary distinguishes driver checks from coordinator postrun read-only linkage/hash checks.
Local wrap-up adds documentation only after that stable source gate, not another cloud run.

General mount/version guarantees, upload resume, automatic replacement and external-slot recycling
are not inferred. Unknown prior effects stay unknown and original windows stay fixed. Removing
retired isolated test files after evidence retention is not a procedure for freeing live capacity.

### S10-Capacity — Concrete deferred external-slot recycling work

**Status: unsupported and explicitly excluded from this release. No work below is started or
provider contact authorized by wrap-up.** The bounded pinned-SDK investigation in discovery §21
is already complete. More successful computations cannot prove a release guarantee; repeating
broad SDK research is not the next task. The missing dependency is a specific provider contract.

**C1 — Obtain one official answer; GO/NO-GO before code.** Coordinator maintains this field table;
the operator can send the question below through their Kaggle support channel when this follow-up
is resumed. No account probe, guessed endpoint or trial is needed to prepare the question.

| Known input/operation | Established fact | Missing contract |
|---|---|---|
| SaveKernel `kernelId`, `versionNumber`; verified owner/slug/version | Exact notebook-version/source correlation exists; these numbers are not a session ID | Documented read-only mapping to the exact execution's `kernelSessionId`, including whether one version can have multiple sessions |
| CancelKernelSession `kernelSessionId` | Response has only optional `errorMessage` | Exact terminal observation proving that session cannot continue executing and no longer consumes concurrent CPU allowance; recovery after lost reply |
| Raw COMPLETE, logs fallback/EOF, deletion acknowledgment | Diagnostic/metadata observations only | No converse termination or slot-release guarantee in the inspected sources |
| Accelerator quota statistics | GPU/TPU weekly time | Not a CPU concurrent-slot signal or new entitlement |

Copyable support question:

> For a private CPU notebook submitted with SaveKernel, given its returned kernelId and
> versionNumber and verified exact owner/slug/version, which documented read-only endpoint and
> response fields uniquely identify that execution's kernelSessionId, including whether one
> version can have multiple sessions? Which documented terminal/cancellation observation for that
> exact session guarantees it cannot continue executing and no longer consumes the account's
> concurrent CPU-session allowance? What is the read-only recovery procedure after a lost
> cancellation reply? Please cite the endpoint/field/state contract and clarify whether cancellation
> acknowledgment itself guarantees release or a separate terminal observation is required.

**C1 deliverable:** fill mapping, attempt uniqueness, terminal state, CPU-accounting guarantee and
lost-reply recovery cells with an official citation/answer. If any required cell remains absent or
ambiguous, record **NO-GO**, keep recycling unsupported and stop. Do not substitute a trial outcome,
latest-version guess or timeout. A sufficient cited answer permits **GO** to C2—not live operation.

**C2 — Implement exact identity/proof in the existing adapter.** Work scope:
`kaggle/{cpu_http_rpc.go,cpu_http.go,provider.go}` and controller
`{cpu_managed.go,managed_sessions.go}`. Persist the qualified mapping against original owner,
submission, exact version and pinned source; the current numeric kernel ID is only a transient
creation hint. Restart must resolve read-only. Only if cancellation is necessary and supported,
record one exact-session cancel intent before dispatch and reconcile an ambiguous reply without
blind repeat. Acceptance: wrong/old session never binds; missing mapping holds; lost Save never
resubmits; lost cancel never releases or repeats without a documented guarantee. Preserve mixed
fatal/SQL/cleanup causes. No generic cancellation manager or second scheduler.

**C3 — Use the existing atomic release point.** `managed_step.go` currently rejects CPU
`Terminal=true`; change that gate only for the C2-qualified proof. Its existing fenced finish
transaction already records `ExecutionTerminal=true` and `SlotHeld=false` together. Reuse the
`fixed_cpu.go` held-owner count and `managed_collection.go` collector, not another counter.
Extend existing provider/controller/remainder tests: MaxSessions=1 blocks before proof and makes
exactly one slot eligible after proof; duplicate proof/restart/stale claim and crash before/after
commit cannot double-release. Lost replies, partial collection and retained candidates remain
safe. Raw completion, finals, EOF, deletion, cancel acknowledgment or accelerator quota alone
must still fail to release. External release never fabricates member finals, resolves uncertain
work, accepts results, renews cutoffs or enlarges approval.

**C4 — Qualify one-slot sequential reuse, only after separate approval.** After C2/C3 build/lint,
fault/recovery tests and independent review pass, use one explicitly approved slot and synthetic
jobs A/B: submit A, observe its exact documented terminal/release condition (exercise cancellation
if required), then admit the separately preapproved B. Retain original finite bounds and clean up
owned resources. A successful B is empirical integration evidence, not a new account entitlement
or proof of guaranteed future admission. No general rollover/replenishment claim follows from it.

### S10 — Integrated first-release acceptance

Coordinator assembles macOS controller/LAN agent plus Linux finite/Kaggle CPU evidence under the released authority.
The representative-size controller-efficiency exercise now passes. Its final stable gate is build
`1796056259865`, lint `1796056260223`, full tests `1796056261030` (controller 212.587s fresh,
agent 15.057s fresh; unchanged packages may be cached), explicit Python six cases/0.694s plus
native acceptance/0.573s, and Darwin/arm64 compilation only. Selected R9 cases pass in 12.275s;
one observed run completed the 257-poll scan in 463.889ms while status/control/report responses
were 4.139/9.916/1.319ms under their shared existing test bound—not a production latency SLO.
Local input staging and explicit automatic command/service configuration now pass the bounded
checks recorded above. Latest command slice: build `1796070109124`, lint `1796070109488`, fresh
command tests `1796069919339` (3.897s), cached full suite `1796070110321`, plus a separate full
controller rerun (215.947s, `-count=1`). Explicit Python six cases/0.744s, native acceptance/0.583s
and Darwin/arm64 compile-only checks pass. The following test-only remainder composition also passes
build `1796071195893`, lint `1796071197262`, full suite `1796071198077` (controller 211.300s fresh;
unchanged packages cached), explicit Python six cases/0.669s plus native acceptance/0.585s and
Darwin/arm64 compilation. The finite preapproved caller slice also passes build `1796074516754`,
lint `1796074517106`, command-focused `1796073703707` (6.552s fresh), full `1796074518110`
(controller 218.524s fresh; unchanged packages cached), explicit Python six cases/0.664s plus native
acceptance/0.587s and Darwin/arm64 compilation. Initial failed admission fixtures were corrected at
their actual intended gates, without weakening production admission. No live readiness/mount
qualification or new account operation is implied.
The corrected operator-run current-Mac installed-service trial now passes its bounded leaf scope
(§22). Its final source gate is build `1796087597688`, lint `1796087598052`, full tests
`1796087598930` (controller 215.465s fresh; unchanged packages cached), explicit Python six cases/
0.646s plus native acceptance/0.598s and Darwin/arm64 compilation. Other physical Mac/LAN,
reboot/login, agent-crash and arbitrary descendant evidence is not supplied by this trial. Finite preapproved callers now issue explicit new owners under existing
bounds, but full replenishment/rollover still lacks qualified external-capacity reuse. Bounded public SDK/MCP
inspection found cancellation and diagnostic leads but no sufficient release guarantee (§21);
full automatic rollover remains deferred and unqualified. The operator has accepted recycling as
an exclusion from this release; C1–C4 above exclusively own that deferred work, not a current §15 gate.
The automatic-input example subsequently passed S10-Live with the final gates recorded above;
this does not change the external-session evidence boundary.
Run the design §15 behavioral scenarios across integrated paths, not isolated mocks alone: controller outage,
agent restart, acknowledgment loss, retained candidate races, drain, disk-full, resource escalation,
finite partial import, shared Kaggle collection/remainder and unattended successor/explicit stop.
Use application-neutral fixtures; no research dataset, scientific experiment or Perry cutover is implied.
Independent correctness and engineering/integration reviewers inspect the assembled implementation and evidence.
Before first deployment, the operator will conduct an engineering review informed by expanding WP05D
experience. Present the adaptive dedicated-execution gap, GPU deferral and limits of the selected
agent-backed Python/Kaggle environment explicitly; do not presume that recorded gaps are accepted for deployment. The review determines
release-critical versus deferred work and does not authorize accessing a running study.
**Acceptance:** no unsafe reassignment, lost acknowledged bytes, accepted-prefix replay or payload-heavy status;
claimed service/process/resource and platform behavior has target evidence. Report missing evidence as a limitation,
not success. If host/cloud release is absent, finish available engineering and identify the unexercised capabilities;
do not call mocked integration a certified first release. Resolve concrete findings before relying on the result.

## Recorded follow-ups for pre-deployment engineering review

Recording these items does not resume implementation or authorize trials. Behavioral scope and open
questions have one home in [design §16](design.md#deferred-follow-ups-dedicated-execution-and-gpu).

| Follow-up | Current status and review question |
|---|---|
| Adaptive dedicated package execution in Kaggle | Known demand should select exclusive execution before a predictable failure. Locally switching between shared/dedicated execution, recognizing unexpected resource failure and performing a bounded authorized dedicated retry remain an unimplemented/unqualified Kaggle gap. Determine required first-deployment scope, retry authority and evidence without assuming the Go agent must be retained |
| GPU execution | Deferred outside the current first release; no implemented/qualified Hermes GPU path. Determine later environment, application/runtime compatibility and device/VRAM admission and recovery scope separately from CPU dedicated execution |

## Copyable coordinator start brief

> Read `AGENTS.md`, `docs/README.md`, the human workflow in `docs/development.md` and
> `docs/COORDINATION.md`. Design owns contracts; this plan owns current authority and deferred tasks.
> The reviewed automatic-input normal-command Python/Kaggle example now passes without manual
> import, as does the bounded Intel-Mac installed-service trial. Source gates pass; arm64 is
> compile-only. General applications, other hosts/LAN, reboot/login, agent crash and hard containment
> remain unqualified. Automatic external-slot recycling is explicitly excluded from this release.
> Its next action is C1's exact provider-support question and GO/NO-GO table, not more happy-path
> runs or broad research. C2–C4 require its answer and separate implementation/live authority.
> Current release is local wrap-up only: documentation, reviewed commit and authorized retired-test
> cleanup. No provider call, support contact, deployment, privilege, Perry/data access or new agents.
> Preserve original binaries, shared credentials/caches, retained native trial evidence and unrelated
> files. Never reset state or renew an old request to bypass uncertainty or held capacity. User-facing
> results and provenance are retained under `dist/qualification/kaggle-auto-181578c90a8a/` and §23.
