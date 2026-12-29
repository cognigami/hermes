# Deployment and qualification

This guide owns package installation/lifecycle and the evidence boundary for target readiness. Use [operations](operations.md) for everyday commands, [Kaggle](kaggle.md) for managed configuration/recovery and [development](development.md) for builds/tests. [Design](design.md) owns architecture and containment contracts. Installation, host access and cloud operations require separate operator authority.

## Qualification at a glance

| Area | Established evidence | Not established by that evidence |
|---|---|---|
| Native Intel macOS | Synthetic processes, loopback mTLS/CLI, finite exchange and bounded installed-service lifecycle trial | Other physical hosts/LAN, arm64 execution, reboot/login, actual agent-service crash, arbitrary applications/descendants, hard quotas |
| Darwin/arm64 | Cross-compilation and package inspection | Target execution or service qualification |
| Linux development checks | Agent/platform-test/synthetic cross-compilation; supplied parser fixtures | General Linux controller/connected-worker admission, persistent services, effective container limits or enforcement |
| Kaggle synthetic Go/Python examples | Generated bootstrap, deployed Linux agent/application, exact-version output and independent native acceptance | Arbitrary applications, universal mounts/version guarantees, installed-controller cloud operation or general containment |
| Automatic-input normal commands | Private input upload/create, Save/correlation/collection and Python numerical acceptance without manual import | General upload resume, real-account successive-session turnover/overlap or physical VM destruction/next-admission guarantees |
| Recent recovery, clock omission, preparation administration/handoff, logging and archive features | Local synthetic regressions and scoped review; assembled repository gates passed for the latest archive/handoff/cleanup slices | Live-account/general installed-application qualification; actual-account upload-cancel or integrated archive/logging trials |

Earlier intermittent command-shutdown failures have not been assigned a proven root cause; later passing gates are not a diagnosis. Cross-compilation, synthetic integration, upstream diagnostics and actual target operation must not be reported interchangeably.

## Full-ledger admission replacement readiness

The obsolete nil-total fresh connected-registration/admission allowance is retired in source.
Focused synthetic wire/replay/historical-observation controls, scoped canonical formatting and
repository vet passed; independent assembled correctness/engineering review is clear. One fresh,
unfiltered, uncached canonical full suite passed all12 tested packages under serial owned-scratch
bounds. These checks preserve original cached requests and retained-owner recovery; they are not
live rollout or general old-client version negotiation. Current diagnostics-off and exact original
Kaggle source/provenance/preparation/result/ACK/checkpoint readers remain supported.

`just --dry-run build-controller-local` verified the parsed recipe's sole binary output is
`dist/local/hermes-controller`, with the canonical toolchain/CGO/trimpath settings. The actual
normal-path controller-only native build has also passed at the operational owner's explicitly
released current-generation managed closed/drained, positive-owned-exit handoff. Post-build digest
checks confirmed agent/client/Linux agent outputs unchanged. This is actual output-build evidence,
not startup/reopen or live qualification; the dry-run alone did not establish it. The operational
owner verifies the same-root replacement remains closed and its exact configuration before explicit
resume. No extra Mac-agent or notebook-worker turnover was performed by engineering.

The operational owner reports activating this build through one standard same-root closed launch,
positively binding the mapped controller to its listener/authority lock, verifying exact policy/config,
original held-owner/source pins, the same current Mac agent worker/session and retained reservations,
then explicitly reopening. That includes preserving two numerical workers under one resident agent,
not two agents. Original owner revisions advancing after reopen show normal managed progression,
not throughput or scientific acceptance. Engineering did not inspect live state, operate the launch
or independently qualify those owner-reported observations; general runtime/provider limits remain.

## Input-PUT diagnostic replacement readiness

The [post-cleanup PUT and managed-finish diagnostic contract](design.md#cpu-protocol-and-immutable-prepared-source)
has source/synthetic qualification: direct source/Do/response/file-close origin controls,
whole-standing fatal/pending/cancellation and stale-finish controls, bounded private-safe output
and unchanged original-checkpoint no-replay behavior passed focused tests. Scoped canonical
formatting/repository vet and independent assembled correctness, proportional engineering and
privacy review passed. One unfiltered uncached canonical full suite passed all12 tested packages
under serial owned project-local scratch bounds (`GOMAXPROCS=1`, `-p=1`, `-parallel=1`, soft
`GOMEMLIMIT=1GiB`). These are not hard host quotas or live failure/causality evidence.

This compiled Go packages/test binaries and existing private synthetic command fixtures only.
All13 existing normal local/check output hashes remained unchanged. The diagnostic replacement
has **not** had its normal-output build or deployment: `just build-controller-local` remains the
next controller-only build at a separately authorized managed closed/drained, positive-owned-exit
handoff. Existing output-build evidence for earlier changes does not qualify these new bytes.
The operational owner retains closed replacement verification and explicit reopen. No historical
masked cause, remote delivery/commit or live diagnostic/shutdown behavior was established.

## Package and execution boundary

Persistent-service packages target `darwin/amd64` (`GOAMD64=v1`) and `darwin/arm64` (`GOARM64=v8.0`), with cgo-free infrastructure binaries. Controller and agent packages are separate. [Explicit build recipes](development.md#explicit-darwin-packages) include the executable, `install.sh`, `uninstall.sh`, `lifecycle.sh`, `service.plist`, `service.sh`, `build-info.txt`, `SHA256SUMS`. Controller builds copy the common `deploy/agent/darwin/service.sh`. The plist is an installer-completed escaped scalar/argv template, not directly loadable.

Target hosts need macOS utilities and `/bin/sh`, not Go, just, a compiler or a checkout. Provision application runtime/validator executables separately at approved absolute paths. `--version` reports build/protocol/target/ISA/CGO facts and explicit capabilities; it performs no resource discovery or admission. Current process proof is owned-handle leaf exit, not restart adoption/general descendant containment/hard tree-memory enforcement. GPU is unsupported. No Linux persistent-service, Windows or WSL package is supplied.

Controller/agent roots and lifetimes are independent. The controller owns validators/adapters, not agent application processes. Launchd default process-group cleanup remains enabled (`AbandonProcessGroup=false`), but is not proof that every child exited. Both uninstallers require positive installed-core quiescence after bootout. PID absence, an absent label, free lock or elapsed time cannot replace it.

Historical packages/staged trials are immutable evidence snapshots; later development builds do not refresh them. Preserve them. A new source/target qualification uses a separately assembled approved package/settings set, never silently overwrites old evidence.

## Native readiness and qualification sequence

After the operator releases the corresponding host/network/lifecycle access:

1. **Local rehearsal:** use documented development and `internal/packaging` fixtures. Their privilege/launchd operations are stubbed; two logical workers on one test host are not two physical budgets or LAN evidence.
2. **Per-host foreground:** establish actual OS/native architecture/ISA, existing non-root account, stable host/worker/session, dedicated paths, matched infrastructure/application binaries, protected mTLS credentials, URL identity and worker allowlist. Approve CPU/RAM/spool/baseline/profile/process and transfer/helper reservations. Use one agent and one physical-host budget, including co-located controller overhead. Observe actual capacity; do not copy a historical trial's limits/account/inventory. Exercise supplied-synthetic concurrent admission, drain, retained publication and restart through [connected](operations.md#configuration-and-transport) or [registered finite](operations.md#registered-host-finite-exchange) commands. Check numerical acceptance separately from ACKs.
3. **LAN:** verify approved address/TLS/connectivity and independently provisioned hosts. Exercise independent work, one-worker outage/drain/recovery and no accepted-prefix replay across two actual budgets. Application compatibility needs its own qualification.
4. **Services:** qualify account/key permissions, launchd behavior, persistent stop/start and quiescence-guarded uninstall with separately authorized packages. Reboot/logout, actual agent-service crash, arbitrary descendants and hard resource limits remain separate exercises.

Unknown required enforcement blocks admission. Compilation or an apparently adequate physical machine does not qualify a backend. Do not add another readiness tracker or daemon; retain bounded evidence and report missing capabilities directly.

## Kaggle qualification boundary

The current path is generated Python bootstrap, Go finite agent and approved runtime, with a native Mac controller. Uploaded executables are deployed to configured writable leaves with verified bytes inside the original baseline budget; there is no error-triggered chmod/copy fallback or copied interpreter requirement.

Historical supplied-synthetic trials established:

- [Go finite computation](distributed-execution-discovery.md#17-first-real-finite-synthetic-kaggle-computation--november-28): exact-version operator retrieval/import and independent native validation accepted one unit.
- [Ordinary Python/NumPy](distributed-execution-discovery.md#18-ordinary-python-study-on-kaggle--november-29): direct and agent-backed zipapp runs produced identical results using the image interpreter/libraries. Supplied-input managed-library execution then passed automatic Save/correlation/collection/acceptance and original-owner recovery.
- [Normal controller/operator commands](distributed-execution-discovery.md#19-normal-controller-and-operator-cli-qualification): foreground publication, submission, approved planning/service restarts, automatic collection/acceptance and local quiescence checks.
- [Automatic input](distributed-execution-discovery.md#23-automatic-input-normal-command-qualification--december-1): existing commands uploaded approved bytes, created private input, submitted/collected and independently accepted the unchanged Python result without manual import. The exercised direct digest/mount layout is not universal attachment/version proof.
- [Upstream live logs](distributed-execution-discovery.md#december-8-isolated-runtime-identity-and-live-log-stream-qualification): one exact private CPU version returned live SSE while RUNNING, replay/new records after reconnect and persisted JSON after COMPLETE. This is upstream transport evidence, not live qualification of Hermes's integrated consumer. No usable cancellation-session ID mapping or hard VM/HTTP guarantee was established.

Cloud trials do not qualify installed-controller cloud operation, arbitrary Python/Perry applications, hard limits, broad failure recovery, successive finite turnover/overlap, direct API cancellation or whole-environment termination. New clock omission, preparation controls/recovery, consent renewal, logging and archive retrieval are locally synthetic-qualified only. Upload-cancel CLI success/uncertainty was checked compositionally, not by an actual-account command trial. Every real archive retrieval needs explicit whole-archive, expanded-byte, entry and time approval; a prior per-file cap is not aggregate authorization.

[Standing configuration](kaggle.md#standing-successive-finite-sessions) distinguishes exact-owned logical execution-slot release, clean non-admission and proven pre-submit release from independent member/result reconciliation. A member final, raw unbound status, EOF, cancel-request marker or logical deletion alone cannot release execution accounting. No physical erasure or guaranteed next admission follows from logical settlement. Direct identifier discovery/API cancellation is a separately scoped follow-up.

A notebook-only Python backend remains unresolved/unimplemented, not a Kaggle requirement or selected replacement. The current agent-backed path has the compatibility limits above. Synthetic qualification does not authorize application data access or study execution.

### Managed observation and collection scheduling

Fair observation/collection opportunities, resumable bounded CPU collection and durable qualified
terminal kinds are source/synthetic changes only until separately qualified and activated. They
reuse existing provider operations, owner/attempt/resource authority and configured cadence/width;
no new retry or resource escalation policy is implied. A collection work quantum is not a hard
stream/metadata deadline or a real-account latency SLO. Exact provider archive/output availability
and missing-final recovery remain independently uncertain. Legacy managed-status JSON is retained;
terminal kind/time use an opt-in projection, and existing terminal bools do not invent a kind.
Safe notebook-failure visibility uses a separate opt-in projection with bounded allowlisted
codes/static wording; it is not measured member OOM or retry/resource authority. Old owners
without a captured code remain unavailable, and legacy status clients retain their existing shape.
Release requires independent review, the full canonical suite/vet/build in a coordinated bounded
resource window, and an explicitly released controlled same-root handoff. An active study does
not itself prohibit an approved handoff, but is never a qualification fixture. The live operational
owner performs exact-generation preparation closure/drain, closed replacement verification and
explicit reopen; source/test authority alone permits none of those controls.

### Optional worker memory diagnostics

The reviewed observation/collection, safe failure visibility, memory diagnostics and standing
ordinary-retry source passed canonical repository vet, the unfiltered uncached full synthetic
suite and Linux-agent/platform compile-only prerequisites. The canonical native in-place build
also passed at the operational owner's closed/drained, exit-confirmed handoff point. Build
success does not perform or qualify startup/reopen, and is not real Linux/Kaggle proc/cgroup qualification. Keep fixed-worker hard tree memory unknown; observations
cannot qualify enforcement or increased resources. Boundary-only leader samples and shared
cgroup counters can be partial/stale and are not per-unit OOM or guaranteed final peaks.

Future v1 production requires a matching approved Linux agent artifact plus the new controller
reader; include normal Linux-agent compile prerequisites in the coordinated build window. New
binary/deployment copies and the two bounded diagnostic spool copies must fit existing approvals;
no larger baseline/profile/budget is implied. Old issued sources/artifacts stay unchanged. Retain
the exact old standing template as recovery-only and use a separately approved future template
identity for v1. No new active-session/attempt/resource limits follow from adding an entry.
Once v1 sources or ordinary-retry receipts have been issued, pre-feature binaries are not a
validated rollback: keep compatible readers/refund guards and all original history even when
optional diagnostic/retry configuration is disabled. The operational owner verifies this
configuration/source scope and performs the closed/drained same-root handoff and explicit reopen.

### Standing interrupted-retry release

Ordinary retry eligibility/transactions, per-unit isolation bounds, no-start/refusal refunds,
restart/idempotency and exact scope/candidate/allowance guards have local synthetic evidence;
this is not a study/provider qualification fixture or a new resource grant. Release config must
name exact original/future source scopes, a restrictive TOTAL-attempt cap and already approved
compatible exclusive profile IDs when isolation is selected. Legacy historical binary uncertainty
is retained, not inferred away from current limits. Missing FINAL, outstanding owners or retained/accepted results, exhausted allowance, and no-fit
remain genuine blockers. Routine eligible units need no per-unit operator approval.

Both old recovery-only and future issuing entries must use the same existing global planning
session ceiling. Slot-held uncertain originals remain counted across identities; the per-unit
isolated-seal count is not another concurrency cap. New artifact/deployment/diagnostic copies must
fit existing approvals. Never replace bytes behind an old issued agent/scientific digest.
Use the normal operator-configured binary paths and canonical in-place build at controlled
handoff timing; do not introduce retained/frozen binary copies or a parallel release process.
Full gates/build require actual released host headroom, not a scheduled drain time or soft GC
memory target as hard resource proof. Engineering does not perform controller/provider controls.

### Managed output download origins

Origins match exactly, including explicit port. The observed output origin was `https://www.kaggleusercontent.com:443`; approving only its no-port spelling did not match. Each retrieval starts from a fresh authenticated exact-version RPC, then an unsigned cookie-free bounded GET. Protect the full redirected capability path/query even when queryless; unexpected origins are not permission to widen an issued attempt.

### Automatic input upload origins and time bounds

Configure API origin `https://api.kaggle.com` separately from observed upload origin `https://www.googleapis.com` and independently approved literal `:443` variants. It is not an inferred storage host/default permission. PUT uses original protected capability without API auth/cookies/redirect/retry/resume. The successful trial's 240-second call timeout was an explicit example setting, not a universal default or a diagnosis of earlier failures. Staging uses original finite rights; never renew old cutoffs to compensate. See [input recovery](kaggle.md#managed-status-and-input-recovery).

## Installation contract

These are privileged **operator-run** operations, not development/test commands. Use an already provisioned non-root account (for example `_hermes`); account creation is outside the installer. Distinct system-domain labels are `org.hermes.controller` and `org.hermes.agent`. The plist uses `UserName`, `RunAtLoad=true`, `KeepAlive=true`, ten-second crash-restart throttle. Selected semantics are login-independent; empirical reboot/logout startup remains unqualified.

From the appropriate extracted package:

```sh
sudo sh ./install.sh USER INSTALL_DIR STATE_ROOT CA_SOURCE CERT_SOURCE KEY_SOURCE [entrypoint arguments...]
```

- Install/state roots must be clean absolute dedicated paths, neither containing the other. Use separate controller/agent directories. Neither root is a symlink; normal macOS `/var` ancestors are permitted for state only.
- Installation directory/ancestors must be root-owned, non-group/world-writable and symlink-free. Writable home ancestors fail even with a root-owned child. Provision the install parent beforehand; the installer never recursively creates/chowns it. State parent must exist and be service-account traversable.
- Only known leaf directories are created under umask077, with ownership/modes rechecked before copy/registration. State is service-owned0700 and retained; installation binary/marker/assets are root:wheel/non-group/world-writable. Installed credentials are service-owned0600 in0700 `credentials/`; plist is root:wheel0644 with paths, not secrets. Source keys are not removed by uninstall.
- Installer supplies `--root`, `--ca`, `--cert`, `--key`; never duplicate them. Other arguments are literal plist strings, no shell/eval; control/newline arguments fail. Do not put private data in argv.

```sh
# Controller package; server-auth certificate and URL-matching identity.
sudo sh ./install.sh _hermes /opt/hermes-controller /var/lib/hermes-controller \
  /secure/controller-ca.pem /secure/controller-cert.pem /secure/controller-key.pem \
  --listen 127.0.0.1:8443 --workers synthetic-local \
  --validator /opt/apps/hermes-synthetic-validator \
  --resource-policy /secure/controller-resource-policy.json

# Agent package; worker:synthetic-local certificate.
sudo sh ./install.sh _hermes /opt/hermes-agent /var/lib/hermes-agent \
  /secure/agent-ca.pem /secure/agent-cert.pem /secure/agent-key.pem \
  --worker synthetic-local --session provisioned-stable-session --host-id provisioned-host \
  --url https://localhost:8443 --runtime /opt/apps/hermes-synthetic
```

These synthetic examples provide neither capacity nor deployment authority. Policy must explicitly approve matching host/worker, limits/baseline/profiles/helper/transfer reservations; observations are not budgets. No synthetic-backend override or runtime discovery exists.

Nonempty unmanaged directories/foreign labels/plists are refused. Identical repeat install preserves registration/disable intent. Changed bytes/credentials/configuration require verified uninstall before replacement; never overwrite a running binary. Partial failures retain known recovery files and do not trigger deletion of unknown content.

## Intentional stop, start and uninstall

Serialize operations against manual starts/installers/managed-file edits; no atomic check/delete or orchestration lock is promised.

```sh
sudo sh ./lifecycle.sh stop INSTALL_DIR STATE_ROOT
sudo sh ./lifecycle.sh start INSTALL_DIR STATE_ROOT
sudo sh ./uninstall.sh INSTALL_DIR STATE_ROOT
```

For a planned managed controller change, first complete [closed-and-drained handoff](kaggle.md#live-managed-preparation-drain-and-exact-owner-recovery). Raw lifecycle stop does not perform it. Replacement remains closed until separately authorized explicit resume. Native application/helper quiescence is separate.

`stop` disables the exact service, issues one bootout and checks absence. After successful bootout it permits at most ten0.1s waits while registration is positively observed; unknown fails immediately, persistent registration fails without deletion. Under `LC_ALL=C`, only successful `launchctl print` is registered, and only exit113 with exact-label two-line `Bad request.` / `Could not find service "<exact-label>" in domain for system` is qualified absence. Other OS/IPC/permission diagnostics are unknown. This bounds polling, not utility execution. Never substitute `launchctl stop` or bare signals for persistent stop. Explicit start enables/registers the same plist; it does not reopen run/worker/workflow controls.

Before agent uninstall, perform authenticated drain and confirmed execution/result reconciliation. Controller uninstall additionally needs positive helper exit, not remote agent quiescence. Unpublished bytes can coexist with proven quiescence and must remain.

Both uninstallers boot out then invoke installed core `check-quiescence --root STATE_ROOT`. Only exit0 licenses removal. `busy`, missing/incomplete metadata, unknown schema, started/unproven children or inaccessible committed WAL are nonzero uncertainty. Inspection holds exclusive authority and never initializes/repairs state or signals discovered PIDs. Checkpointed-main read without sidecar writes is allowed only with absent/empty WAL and no nonempty rollback journal; never ignore committed WAL via `immutable`.

Unknown/busy preserves executable, credentials, plist, marker and state. Success removes only known installed executable/copied credentials/marker/exact plist and possibly empty installation directories. Unknown files, state/spool/results/identities/journals/database always remain; there is no purge. Repeated absence is idempotent only with qualified registration evidence. Never clear metadata to make inspection pass. Lock release before deletion relies on operator serialization against concurrent restart.

## Bounded native service trial

`internal/packaging/testdata/service-trial/{main.go,run.sh}` is test-only tooling, not a product daemon. `just stage-service-trial goos goarch settings` builds/assembles supplied `trial-config.json`, package/checksum metadata, helper/CLI/synthetic binaries and optional config files. It does not invoke sudo or install. Only literal `@ROOT@` substitution is supported; fixture root/TLS/listen/worker/session/runtime flags cannot be overridden. The internal `approved` guard detects incomplete staging, not operator permission.

An operator-run fresh Intel-Mac trial passed repeat installation, controller failure/restart preserving agent work, bounded leaf-validator cleanup, drain/positive inspection, persistent stop/start preserving pause, busy-root uninstall refusal and uninstall/reinstall retaining results/identity. Both temporary services were uninstalled; retained evidence/state must remain. [Discovery §22](distributed-execution-discovery.md#22-native-installed-service-trial-on-the-operators-mac) owns exact paths, settings, failed observations and provenance—not a reusable production recipe.

The fixture refuses existing/unknown fixed Hermes services, creates a fresh isolated protected root, verifies binary checksums and generates private loopback mTLS/synthetic graphs. Limits are explicit supplied trial budgets, not discovered entitlement. Exercise budget is180s with separate30s cleanup; owned utility processes are canceled/reaped within their narrow fixture scope. The leaf cleanup proof must beat its four-second bound, not wait for the five-second natural/validator timeout. This is not detached-descendant containment. Failures retain recovery evidence and report incomplete cleanup.

Actual agent-service crash with an uncertain journal, reboot/logout, foreign hosts/LAN and arbitrary applications are not covered. Privileged execution is operator-only; unavailable agent sudo is never rerouted through another tool. Existing nonprivileged packaging tests stub launchd/privilege and do not alter real services.

## Evidence still required

Before widening a release claim, supply actual target evidence for missing hardware/LAN/service scenarios, application/runtime compatibility, resource enforcement and applicable managed recovery. Use [design verification contracts](design.md#15-verification-contracts), not test counts or historical success as a blanket certificate. Adaptive dedicated execution and GPU are separately deferred design work; their presence in a plan authorizes neither implementation nor live trials.
