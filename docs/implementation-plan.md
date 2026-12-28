# Hermes implementation handoff

## Purpose and authority

This is the compact current-task handoff, not an operating procedure or history archive.
[Design](design.md) owns behavioral contracts; [operations](operations.md) owns common/native
usage; [Kaggle](kaggle.md) owns managed recovery; [application contracts](application-contracts.md)
own integration; [development](development.md) owns build/test workflows; and
[deployment](deployment.md) owns qualification/lifecycle. Follow [coordination](COORDINATION.md).
Source control owns completed task history.

The reviewed collection/failure/memory/retry baseline has completed source qualification and
its coordinated compatible native build. That is not qualification or activation of a later
admission change. The operational owner controls actual configuration, host turnover, managed
closure/drain, positive owned controller exit, same-root replacement and explicit resume.
Engineering has no live/state/provider/study-data or process-control authority.

## Active task: full-ledger connected admission

| Field | Scope |
|---|---|
| Objective | Retire the obsolete missing-total fresh-registration/connected-admission allowance; prepare a controller-only normal-path replacement without disturbing current agents/client/notebooks |
| Owner/interfaces | Hermes coordinator owns source/contracts/docs/integration; independent read-only correctness/engineering reviewer. R1 operational owner owns all live evidence/actions and build timing |
| Fresh boundary | Registration requires explicit full-ledger `total_spool_bytes`; zero is valid only as an observed total. Historical nil-total observations cannot authorize new connected allocations; actual current registration restores eligibility |
| Protected contracts | Original cached registration/poll outcomes, historical nil-vs-zero decoding, retained original budget/reconcile/results/FINAL/ACKs/checkpoints/owners and lawful original preparation/submission rights remain supported |
| Notebook boundary | Fresh unpinned source uses the current renderer/approved agent. Exact original pinned source is retained; diagnostics0 remains current/default-off. No blanket legacy-free claim or forced diagnostics-v1 |
| Build scope | Documented `just build-controller-local` targets only `dist/local/hermes-controller`; no agent/client/Linux output replacement, frozen copies or parallel release path |
| Checks/review | Focused wire admission/replay/historical-observation/finite controls, recipe dry-run, scoped format/repository vet, independent assembled source review; one final uncached unfiltered canonical suite under serial bounds |
| Current status | Source/test preparation complete: focused controls, scoped formatting/repository vet, independent assembled review and one uncached unfiltered12-package canonical suite pass. Recipe dry-run and actual controller-only normal-path native build passed at the explicitly released closed/drained, positive-owned-exit seam; agent/client/Linux agent digests unchanged. Startup/configuration verification and explicit resume remain exclusively operational |
| Exclusions | No live/provider/control operations, old source rewrites, new identity/root/request/cutoff, new attempts/resources, schema/history deletion, incidental shim/dead-branch cleanup or extra Mac turnover |

### Bounded qualification and activation order

Use one chain at a time: `GOMAXPROCS=1`, `GOMEMLIMIT=1GiB` (soft GC target, not RSS quota),
Go `-p=1 -parallel=1`, and owned scratch for `TMPDIR`, `GOTMPDIR`, outer/inner `just --tempdir`
and the outage-fixture override. No host-quota enforcement claim follows from these bounds.
Do not compete with the study through repeated broad gates.

1. Focused synthetic admission/replay controls; recipe dry-run only, with no normal output writes.
2. Scoped canonical format/repository vet and independent read-only assembled review/fixes.
3. One uncached unfiltered canonical `just test` with `-timeout=20m` under the same serial bounds.
   Synthetic fixture builds do not replace normal outputs or qualify live runtime/provider behavior.
4. Only after explicit operational build release, current-generation managed close/drain and
   positive owned controller exit: `just build-controller-local` in the normal path. Do not invoke
   full `build`, which also replaces the now-current mapped agent/client paths.
5. Operational owner verifies the same-root replacement closed and exact configuration/history,
   then explicitly resumes. Source tests never authorize activation.

## Retained qualification limits and deferred work

[Deployment](deployment.md#qualification-at-a-glance) owns the precise qualification record.
Local synthetic checks, compilation, live image verification and scientific acceptance remain
different evidence. Later passing gates do not diagnose every historical shutdown symptom.
Linux proc/cgroup observations, hard enforcement/final peaks, additional hosts/LAN/service
behavior and actual provider/retry effects retain their stated limits.

GPU/Windows/WSL, live notebook refill, automatic host/disk failover and artifact garbage
collection remain outside this task. Supported direct Kaggle cancellation and adaptive dedicated
execution need their separately selected evidence/design, not ad hoc IDs or policy changes.
See [design's deferred work](design.md#deferred-follow-ups-dedicated-execution-and-gpu).

## Coordinator startup

Read `AGENTS.md`, the docs index, this handoff and coordination before acting. Confirm the
operator's actual current task; do not revive completed permissions. Preserve original identities,
state, artifacts, accepted results and uncertain effects. Use disjoint write scopes and proportional
independent review; update the authoritative subject guide with any implemented contract change.
