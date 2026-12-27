# Hermes implementation handoff

## Purpose and current authority

This is the compact delivery ledger and next-work handoff, not an operating procedure or
history archive. [Design](design.md) owns architecture and behavioral contracts;
[operations](operations.md) owns common/native operation and recovery;
[Kaggle](kaggle.md) owns backend-specific configuration and managed administration;
[application contracts](application-contracts.md) owns application integration;
[development](development.md) owns developer workflows; and
[deployment](deployment.md) owns installation and qualification boundaries.
[Coordination](COORDINATION.md) owns delegation and integration practice.

**Selected source/synthetic task (implementation and focused review complete; broad gates pending):**
fair notebook observation and retained-output collection, safe resumable collection turns,
and durable qualified terminal status distinguishing ERROR.
The operator approved this scope through R1 coordination; no new retry/resource policy,
live-state/data/provider access, configuration change or deployment is authorized. Activation
waits until R1 completes unless separately reviewed and released. Historical permissions,
budgets and session-specific instructions are not standing grants.

The implemented scope is a Go controller, agent and CLI, one transactional local SQLite
authority, immutable artifacts, native macOS workers and managed finite Kaggle CPU sessions.
Applications retain numerical logic, immutable unit meaning, validation and phase decisions.
Successive finite notebooks are implemented under standing approval; live refill is not.
The bounded task below is the only selected implementation scope.

## Active task

| Field | Scope |
|---|---|
| Objective | Fair opportunities for exact status observation and retained-output collection; durable progress across safe yields without repeated acknowledged-prefix reads; qualified ERROR/COMPLETE terminal visibility |
| Owner and interfaces | Hermes coordinator owns integration, schema/client contracts and docs; bounded collection design and independent correctness review are read-only unless a disjoint write scope is explicitly assigned |
| Affected modules | Standing CPU dispatch, managed collection/checkpoints, qualified provider observation, managed metadata/status and opt-in CLI projection |
| Exclusions | No new retry/escalation/overlap authority, scientific changes, live state/provider/account access, controller control/configuration, activation or dist/local build |
| Verification | Focused affected controller, CLI and provider suites pass with isolated fairness/resume/restart/correlation/legacy-client/error-provenance fixtures; serial bounded local scratch only. Independent read-only correctness/engineering review is clear |
| Gate/window | Await an appropriate separately agreed window for uncached full suite, canonical vet and release build. No activation release; no production study is a fixture |

## Delivered implementation

These are completed implementation areas, not claims of universal deployment readiness.

| Area | Delivered status |
|---|---|
| Core execution and acceptance | Durable contracts/artifacts, connected native execution, independent controller/agent lifetimes, first-valid acceptance, retained candidates, drain and restart recovery; synthetic integration and source review completed |
| Admission and operational recovery | Aggregate host/storage accounting, qualified resource escalation, localized dependency blockers and normal bounded inspection/repair; accepted results and unresolved owners remain preserved |
| Native packaging | Separate Darwin controller/agent packages and lifecycle/quiescence inspectors; bounded Intel-Mac installed-service qualification completed |
| Finite exchange and managed CPU | Same finite agent, incremental verified import/ACK, explicit service/planning configuration, automatic input preparation, pinned source and exact-version collection |
| Standing finite-session recovery | Logical execution-slot turnover/refusal, positive pre-submit-intent expiry, demand-blocked accounted overlap and redundant-attempt cancellation requests; locally synthetic-tested and reviewed |
| Application continuation | Automatic fixed-graph successors, bounded accepted references, catalogue carry and generated successor metadata; local synthetic numerical/protocol qualification completed |
| Retained native recovery and clocks | Exact termination-confirmation/spool recovery, connected-native control-only execution and separately qualified fixed-Kaggle execution-clock omission; legacy bounded rights retained; local synthetic qualification completed |
| Collection and input repairs | Retained download/ACK prefixes, retry scheduling, exact original-input catalogue reuse, narrowly proven unknown-create readiness and compact notebook configuration transport implemented |
| Administration and cleanup | Joined positive-exit/no-start/returned-transfer cleanup, stopped preparation inspection/cancellation/retirement, fenced live inspection and consent renewal, durable closed-and-drained planned handoff implemented |
| Logs and output archives | Bounded operator logs, best-effort native stderr/scheduled Kaggle log relay and explicit exact-original-version archive retrieval/extraction implemented; locally synthetic-tested and reviewed |

Current interfaces and limitations belong in the linked subject guides, not copied task slices.
Source control owns completed instructions, timestamps, agent assignments and ordinary test history.
Historical platform/provider investigations remain in
[distributed-execution discovery](distributed-execution-discovery.md); historical Perry failure
analysis remains in [WP05-D lessons](wp05d-distributed-compute-lessons.md).

## Verification state and retained limitations

The previously approved baseline has assembled build, scoped formatting/repository vet, full
repository test and independent review evidence. The active task above has focused synthetic
gates only so far; those do not qualify a new release or alter deployed behavior. Broad gates
and any activation remain separate releases. Some historical assembled passes reused successful
package caches; source-review clearance is not independent execution unless explicitly recorded
as such.

[Deployment](deployment.md#qualification-at-a-glance) is the authoritative qualification record,
including the retained unexplained intermittent shutdown failures and local-only limits of newer
features. Later passing gates do not diagnose every prior symptom. No unchanged rerun campaign,
production watchdog or operational trial is assigned here.

## Unresolved qualification and deferred work

Nothing below is active work or operational approval. [Design's deferred follow-ups](design.md#deferred-follow-ups-dedicated-execution-and-gpu)
own proposal scope. Deployment qualification requires the operator's actual target/application/
resource release; use [deployment](deployment.md) for its ordered rehearsal and evidence requirements.
Resolve release-critical gaps before relying on them, rather than declaring every deferred
capability a prerequisite for unrelated work.

| Item | Dependency and next decision |
|---|---|
| Physical-host/application qualification | Select exact host, architecture, runtime/validator, credentials and approved resource/operation limits first; per-host foreground checks precede physical LAN/service qualification. Compilation alone is insufficient |
| Real-account managed qualification | Select the specific implemented behavior and approve a bounded synthetic account exercise first; preserve original ownership, pins and rights. No standing cloud trial is implied |
| Supported direct Kaggle cancellation | Exact execution-to-internal-session-ID mapping and supported terminal/lost-reply semantics remain unresolved. Separately scope public SDK/API investigation; never guess IDs or scrape private state. Operator-action requests remain advisory fallback |
| Adaptive dedicated Kaggle execution | Unimplemented/unqualified gap: pre-deployment review must select scope; retry authority/evidence and persistence need design before implementation. Known-heavy upfront placement is distinct from recognizing unexpected failure and retrying alone |
| GPU and Windows/WSL | Deferred outside the first release; require separate platform/runtime/resource/recovery design and target evidence, not merely a cross-build or GPU notebook selection |
| Other explicit exclusions | Live notebook refill is unsupported; notebook-only execution is an unselected alternative. Automatic host/disk failover and artifact garbage collection are not implemented first-release capabilities |

No provider support answer or physical VM-erasure proof is a blanket prerequisite for the
already implemented logical turnover policy. Conversely, a free logical slot or accepted result
never grants reexecution, cancellation or account capacity by itself.

## Coordinator startup

> Read `AGENTS.md`, `docs/README.md`, the relevant operator/application/developer guide,
> this handoff and `docs/COORDINATION.md`; consult design/deployment for contracts and
> qualification limits. Confirm the actual current task and authority before acting.
> Do not revive historical implementation or operational instructions. For selected
> implementation, agree interfaces and disjoint write scopes,
> use documented development workflows and proportional independent review, and update the
> authoritative subject guide with the change. For any live operation, obtain its separate
> exact scope and resource authority. Preserve live/recoverable state, credentials, original
> artifacts and unknown effects; do not reset roots, renew old rights or replay uncertain effects.
