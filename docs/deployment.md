# Deployment and qualification

This is the authoritative package/lifecycle and deployment-qualification guide. [design.md](design.md) defines ownership and containment contracts; [development.md](development.md) provides the human operating workflow and command/configuration reference. A bounded native Intel-Mac installed-service trial and the example Kaggle path have passed within the scopes below. Other targets, reboot/login and general application containment remain unqualified. No privileged installation or cloud operation is authorized by this document.

## Package and execution boundary

**Packaging checkpoint:** aggregate resource admission, controller-child inspection and both-kind uninstall guards passed independent review and repository checks before the S5 package/trial snapshot was assembled. All four Darwin packages were rebuilt and their checksums/lifecycle assets verified against the source at that checkpoint. Native amd64 version reporting and both installed-binary missing-state checks ran unprivileged: each check returned schema-version-1 `uncertain`, exit 1, without creating state. Those packages and the original staged Intel trial are historical snapshots; later development builds/tests do not refresh them. A separately assembled current-source Intel-Mac installed-service trial subsequently passed the bounded lifecycle exercise described below. Reboot/logout and hard tree-memory qualification have not been performed.

The persistent-service assets target native macOS `darwin/amd64` and `darwin/arm64`, with `GOAMD64=v1` / `GOARM64=v8.0`, respectively, and `CGO_ENABLED=0` infrastructure binaries. Controller and agent packages are separate. Supported target build recipes are `just build-agent darwin <amd64|arm64>` and `just build-controller darwin <amd64|arm64>`; see the [development workflow](development.md). At the packaging checkpoint, all four builds supplied the binary, lifecycle assets, `build-info.txt` and verified `SHA256SUMS`. Native amd64 agent and controller `--version` reported schema/protocol 1, version `dev`, `darwin/amd64`, ISA `v1`, Go `go1.25.5`, CGO disabled and explicit unknown/unsupported capabilities. Arm64 build settings were inspected, but those binaries were not executed. Separately, the current source snapshot passed `just check-darwin-arm64`: all command entrypoints were cross-compiled without executing them or changing packages/staged assets. Neither result establishes physical-host, runtime or service qualification.

A self-contained package has `hermes-agent` or `hermes-controller`, `install.sh`, `uninstall.sh`, `lifecycle.sh`, `service.plist` and `service.sh`. The common implementation's source home is `deploy/agent/darwin/service.sh`; the controller package build copies that file into its own directory. The `.plist` asset is a fixed-policy template, completed by the installer with escaped scalar/argv values, not an immediately loadable service definition. Preserve package assets for later lifecycle operations. The target needs macOS system utilities and `/bin/sh`, not Go, just, a compiler or a checkout. Application runtime and validator binaries must be provisioned separately at explicit absolute paths; no arbitrary executable is selected by a submitted unit.

`internal/platform.Current()` reports build version (`dev` unless the build sets `hermes/internal/platform.Version`), compiled OS/architecture, ISA/CGO build settings or `unknown`, Go version and protocol version. It performs no host/resource discovery. Its capabilities explicitly say owned-handle leaf-exit observation only, no restart adoption, unknown general descendant containment and hard tree-memory enforcement, and unsupported GPU. This is not qualified host inventory or an admission override. No Linux persistent service, Windows, WSL or GPU package is supplied here.

The supported runtime boundary is synthetic leaf application and controller-helper processes. The controller does not own agent application processes, but does own its isolated validators and continuation adapters. Launchd default process-group cleanup remains enabled (`AbandonProcessGroup=false`); that is not general descendant containment or proof that a controller-owned child exited. Both controller and agent uninstall require the installed core's positive local quiescence check after bootout. An absent label, free authority lock, PID lookup or elapsed deadline alone cannot establish child exit. Unknown cleanup preserves the installation and state for recovery.

## Native readiness and qualification sequence

Local synthetic compute can be rehearsed independently of Kaggle availability. This readiness is not permission to contact or deploy to a physical Mac.

| Target or artifact | Established evidence | Remaining boundary |
|---|---|---|
| Operator's current host, `darwin/amd64` | Native synthetic processes, loopback mTLS/CLI, finite exchange and bounded installed-service install/restart/stop/uninstall trial | No physical two-Mac LAN, reboot/login, agent-crash or arbitrary-application qualification |
| Current source, `darwin/arm64` | Successful all-command cross-compilation via the [compile-only development check](development.md#darwinarm64-compile-only-development-check) | No native arm64 execution; this does not identify or qualify the Mac Mini |
| S5 packages and staged Intel service trial | Historical build/checksum/fixture snapshot preserved; a separate corrected current-source trial passed | Development checks do not refresh historical bundles; success applies only to the exercised host and leaf scope |
| Named iMac and Mac Mini | No physical-machine qualification established here | Actual OS, native architecture/ISA, access, runtime, resources and service behavior remain unverified |

Use the following bounded progression after the operator releases the corresponding access/operations:

1. **Local fixture rehearsal:** reuse the [existing development test workflow](development.md) and `internal/packaging` fixtures for synthetic input/TLS preparation, plist/argv checks, stubbed lifecycle operations and cancellation safety. Existing `internal/agent` and `internal/controller` fixtures cover foreground native compute, one host running multiple assignments and two *logical* workers. These require neither Kaggle nor installed services; logical workers on one test host do not certify two physical machines or independent capacity.
2. **Per-Mac foreground qualification:** first supply the actual OS/native architecture/ISA, role, stable host/worker/session identities, an existing non-root account and dedicated accessible state paths. Provision architecture-matched infrastructure plus separately approved absolute synthetic runtime/validator paths, protected runtime/support bytes, mTLS CA/operator/worker credentials, URL-matching server identity and worker allowlist. Approve explicit CPU/RAM/spool limits, baseline, assignment profiles/process bounds and controller transfer/helper overhead. Use one agent and **one physical-host budget**, including controller overhead when co-located; observations restrict approvals, not replace them. Do not copy the historical Intel trial's account, inventory snapshot or budgets to either machine. Exercise a small fresh-root synthetic batch, concurrent assignment gating, drain and retained-result/restart behavior through the [connected CLI](development.md#connected-local-slice-s2) or [registered finite exchange](development.md#registered-host-finite-exchange-s6); verify actual validator acceptance separately from raw/final acknowledgments. This is a proposed host rehearsal, not one already performed.
3. **Two-Mac LAN qualification:** only after explicit network/host release, verify the chosen controller address, TLS URL identity, connectivity and each independently provisioned agent. Rehearse independent work, one-worker drain/outage/recovery and retained publication without accepted-prefix replay, under the two approved physical-host budgets. Existing loopback/two-logical-worker results are not LAN evidence. A later real application requires its own compatible runtime/validator qualification, not just the synthetic result.
4. **Service qualification:** use separately authorized, architecture-matched packages and the isolated trial below for actual account/key permissions, installation, launchd supervision, persistent intentional stop/start, controller-helper cleanup and quiescence-guarded uninstall preserving state. Its 180-second exercise plus 30-second cleanup does **not** qualify actual agent-service crash, reboot or logout; those remain separate exercises. Hard quotas, generic descendant containment and GPU remain unqualified.

Keep the existing staged bundle and supplied settings immutable. If current-source or another-target packaging/trial evidence is required, propose a **new** assembly using the existing package/trial recipes and separately supplied approved settings; do not overwrite the historical trial or treat compilation as host execution. No new readiness tracker, daemon or deployment command is required.

## Kaggle qualification boundary

A separately authorized [runtime/log diagnostic](distributed-execution-discovery.md#december-8-isolated-runtime-identity-and-live-log-stream-qualification)
qualifies provider-mediated live stdout for one private CPU script: exact owner/slug/version yielded
SSE while RUNNING, client disconnect/reconnect replayed prior records and delivered new ones, and
after COMPLETE the same API returned persisted JSON. Logs do not require the internal cancellation
session ID. Hermes now implements an explicit bounded operator log consumer through frozen
CPU service configuration; [usage and limits](development.md#bounded-exact-owned-kaggle-logs)
are locally synthetic-tested. That integrated controller/CLI path has not been live-qualified;
the diagnostic below establishes the upstream transport, not production Hermes operation.
Structured Go-agent/numerical telemetry remains unimplemented.
`END_OF_LOG`/client close is not execution termination or resource-release evidence; network/rate-limit
recovery, large logs, hard HTTP/VM deadlines and cancellation remain unqualified. No cancellation ID
was found in the tested runtime variables; no positive-integer ID was found in the selected session-ID
headers/JSON fields, and other encodings were not qualified. See the investigation
for exact scope and retained evidence; it grants no additional provider operation.

The current backend runs a generated Python bootstrap, the Go finite agent and an approved
application runtime. The controller stays on the Mac; an issued batch does not require a live
controller connection during execution. Uploaded files are not assumed executable: the bootstrap
creates only configured writable leaves and deploys verified executable copies within the original
sealed-baseline allowance, not an error-triggered chmod/copy fallback.

One [real synthetic CPU computation](distributed-execution-discovery.md#17-first-real-finite-synthetic-kaggle-computation--november-28)
exercised that generated bootstrap, Linux agent and Go application, including deployed executable
copies and compact saved output. Operator-mediated exact-version submission/retrieval followed by
ordinary finite import and native application validation produced one accepted, quiescent unit.
Its notebook and dataset were positively delete-acknowledged; disposable local trial material was
removed. Earlier probes and their limitations remain in the historical investigation, not deployment
prerequisites to repeat.

A [follow-up Python qualification](distributed-execution-discovery.md#18-ordinary-python-study-on-kaggle--november-29)
ran the ordinary NumPy example both directly and through the existing finite agent. Its approved
executable was a small Python zipapp selecting Kaggle's existing interpreter by absolute shebang;
no interpreter or numerical dependency was copied. Both produced identical correct results, and
ordinary import/native domain validation accepted the finite result.

The supplied-input managed library service subsequently passed one clean Python session with
automatic submission, exact-version correlation, collection and independent numerical acceptance.
Recovery tests also collected existing jobs from their original pinned source and execution after
reopening the controller, without resubmission or renewed assignment bounds.
The [normal compiled controller/operator path](distributed-execution-discovery.md#19-normal-controller-and-operator-cli-qualification)
also passed: artifact upload and submission, restart with planning approval, CLI sealing with fresh
original deadlines, then restart with service configuration only. Automatic Python acceptance,
three graceful controller exits and offline local-quiescence inspection succeeded. This was
foreground command operation, not installation or launchd execution.

The [automatic-input normal-command qualification](distributed-execution-discovery.md#23-automatic-input-normal-command-qualification--december-1)
also passed: existing compiled commands uploaded the approved agent/code/CSV, created the private
input dataset, submitted and correlated the notebook, downloaded output and obtained independent
native numerical acceptance without manual import or salvage. The unchanged example uses image
Python/NumPy and the Go finite agent. This exercises direct `blobs/<digest>` paths for this bootstrap,
not a universal mount-layout or immutable mounted-version guarantee.

The cloud trials do **not** qualify cloud execution from an installed controller service,
arbitrary Python/Perry applications, hard resource limits, broad failure recovery, successive
finite-session turnover or whole-notebook termination. The implementation now separates exact-owned
logical execution accounting from collection/member reconciliation and supports standing finite
approval with narrowly qualified refusal/cooldown recovery. Its synthetic evidence is not live
account next-admission or physical VM-destruction proof. A member final, unbound raw status,
cancel-request acknowledgment, EOF or logical deletion alone does not release execution accounting.
See [the logical execution-release contract, including proven pre-submit-intent expiry](design.md#managed-finite-sessions) and
[standing configuration](development.md#standing-successive-finite-sessions).
The separate native Intel-Mac service trial qualifies only its bounded local leaf scope.

A separate Go agent is not required by Kaggle. Notebook-only execution of Python work with result/
completion files is an unresolved, unimplemented alternative; see [design §12](design.md#managed-finite-sessions).
No arbitrary Kaggle-language compatibility or Perry integration is claimed. The qualified path
retains the Go agent; no replacement backend is selected or implemented. See the implementation
plan for the current release scope; supplied-synthetic qualification does not authorize Perry/data
access, physical-host deployment or scientific study workloads.

### Managed output download origins

The CPU HTTP client compares approved download origins exactly, including any explicit port.
The observed output redirect origin for the November 29 test was
`https://www.kaggleusercontent.com:443`; approving only the spelling without `:443` did not
match. Configure the exact qualified origin rather than broadening the production allowlist
or changing immutable notebook source/assignment rights. Each download still starts with a
fresh authenticated exact-version RPC, then an unauthenticated, cookie-free bounded GET.
Never record or share the full redirect path/query: it contains a temporary file-access
capability even when there are no query parameters.

### Automatic input upload origins and time bounds

Configure the authenticated API separately as `https://api.kaggle.com`. The observed upload
origin is `https://www.googleapis.com`; an exact allowlist may explicitly include its `:443`
spelling when approved. It is not `storage.googleapis.com`, and neither spelling is a default
upload permission. PUT uses the protected returned target without API credentials, cookies,
redirects, retries or resume. Never copy the capability path/query into instructions or logs.
The observed saved-output origin remains the separate one documented above.

The successful example declared a 240-second request timeout before issuing its new request.
That is a qualification setting, not a recommended universal default or evidence that a prior
failure was a timeout. Staging consumes the original finite execution window; choose explicit
budgets for the deployment before sealing. Never extend old windows to compensate for upload time.
Read-only `managed-status` and safe failed-PUT diagnostics are described in the operating guide.
Use the same controller root and frozen request on restart; do not discard held accounting or
unknown effects by creating new state. Trial cleanup is not a production recovery procedure.

## Installation contract

All lifecycle commands below are explicit **privileged operator operations**, not commands run during ordinary development/tests. Use an already provisioned non-root account (for example `_hermes`). Account creation is outside the installer. Controller and agent use distinct fixed system-domain labels:

- `org.hermes.controller`
- `org.hermes.agent`

The generated plist sets `UserName` to that existing account, `RunAtLoad=true`, automatic `KeepAlive=true`, and a ten-second crash-restart throttle. It runs in the privileged `system` domain, independently of GUI login. The executable itself runs as the non-root service account. A launchd restart does not clear persisted controls or authorize replay of a started assignment.

From the **appropriate extracted package**, the argument contract is:

```sh
sudo sh ./install.sh USER INSTALL_DIR STATE_ROOT CA_SOURCE CERT_SOURCE KEY_SOURCE [entrypoint arguments...]
```

`INSTALL_DIR` and `STATE_ROOT` must be clean, absolute, dedicated paths, neither containing the other. The installation directory and every existing ancestor must be root-owned, not group/world writable, and contain no symlink components; writable home-directory ancestors are rejected even if the child directory is root-owned. The same checks cover installed binary, marker and plist before privileged lifecycle operations. Provision the installation parent explicitly before invoking the installer; it must already exist and pass that protection check. The state parent must also already exist and be traversable by the service account. The installer creates only the known leaf directories under a safe umask (077), explicitly sets their ownership/modes, then rechecks the privileged installation path before copying executable bytes and before registration. It never recursively creates or takes ownership of installation parents; a permissive caller umask does not weaken this contract. State/install roots must not themselves be symlinks (normal macOS `/var` ancestors are allowed for state only). Newlines/control characters in arguments are rejected. Use separate install/state directories for controller and agent. Do not use a shared/system directory as either root. The state directory is preserved, set to mode 0700 and owned by the service account; keep its ancestors traversable. The install directory, binary and installation metadata receive explicit root:wheel ownership and non-group/world-writable modes. Credentials are copied to `INSTALL_DIR/credentials/{ca,cert,key}.pem`, mode 0600, in a service-account-owned mode-0700 directory. The system plist is root:wheel mode 0644 and contains credential paths, never credential bytes. Protect source private keys separately; uninstall never removes those source files.

The installer supplies `--root`, `--ca`, `--cert`, `--key`; do not repeat those flags in entrypoint arguments. Each remaining argument is an individual plist `ProgramArguments` string, with no shell/eval. Current entrypoint-specific examples:

```sh
# Controller package; credentials need server-auth use and URL-matching identity.
sudo sh ./install.sh _hermes /opt/hermes-controller /var/lib/hermes-controller \
  /secure/controller-ca.pem /secure/controller-cert.pem /secure/controller-key.pem \
  --listen 127.0.0.1:8443 --workers synthetic-local --validator /opt/apps/hermes-synthetic-validator \
  --resource-policy /secure/controller-resource-policy.json

# Agent package; certificate identity must be worker:synthetic-local.
sudo sh ./install.sh _hermes /opt/hermes-agent /var/lib/hermes-agent \
  /secure/agent-ca.pem /secure/agent-cert.pem /secure/agent-key.pem \
  --worker synthetic-local --session provisioned-stable-session --host-id provisioned-host \
  --url https://localhost:8443 --runtime /opt/apps/hermes-synthetic
```

Examples describe current synthetic flags, not permission to deploy or expose LAN service. Supply an explicit controller resource-policy JSON file and an agent host identity matching that policy's host/worker approval. The policy separately approves host limits/baseline, assignment profiles and transfer/controller-helper reservations; observed host resources are not admission limits. Unknown hard tree-memory capability cannot satisfy a profile that requires it. No synthetic-backend override is supplied by these service examples. Provision correct CA chains, certificate purposes, URL identity and stable worker/session identities before installation. Do not include private data in argv. Installer scripts do not discover or invent resource policy/runtime interfaces.

Installation refuses a nonempty unmanaged directory or existing foreign plist/label. An identical repeated install leaves registration/disable intent unchanged, so reinstall does not silently undo intentional stop. Changed binaries, credentials or configuration require a verified uninstall before replacement; never overwrite a running binary. A partial failed installation is reported as failure and may require operator recovery of its known files; no automatic deletion of unknown content occurs.

## Intentional stop, start and uninstall

Operations must be operator-serialized: no concurrent manual starts, installers, uninstallers or edits of their managed files. This is a lifecycle assumption, not an interprocess orchestration lock.

```sh
sudo sh ./lifecycle.sh stop INSTALL_DIR STATE_ROOT
sudo sh ./lifecycle.sh start INSTALL_DIR STATE_ROOT
sudo sh ./uninstall.sh INSTALL_DIR STATE_ROOT
```

`stop` first disables the exact service, then boots out its registration once and checks it is absent.
A successful bootout may still be followed by a registered observation: the script immediately
checks, then waits at most ten 0.1-second intervals while the exact service remains positively
registered. Unknown status fails immediately; persistent registration fails without deletion.
This bounds polling count/delay, not `launchctl` execution time. The service-trial helper retains
its independent execution and leaf-cleanup deadlines. Registration queries run under `LC_ALL=C`: only successful `launchctl print` means registered, and only exit 113 with the exercised exact-label two-line diagnostic (`Bad request.` followed by `Could not find service "<exact-label>" in domain for system`) means absent. Permission/IPC failures, another label, another exit code or unqualified OS diagnostics mean **unknown** and abort the operation. This classification also applies to fresh/repeated installation, explicit start and repeated uninstall; unknown status never licenses file removal or reports idempotent success. The diagnostic was first observed in a read-only native query; the corrected lifecycle now also
has the bounded native installed-service evidence described below. It does not use `launchctl stop`, which can immediately restart a KeepAlive job. Disable intent persists until explicit `start` enables and registers that same managed plist. A bare process signal is not intentional persistent stop. `start` does not reopen controller/agent run-control barriers; operational `resume` remains a separate authenticated control operation.

For a planned controller change/reload, first use the normal operator
[closed-and-drained managed handoff](development.md#live-managed-preparation-drain-and-exact-owner-recovery).
That command establishes the managed-action seam and retains closed admission across same-root
replacement; the raw package `stop` operation does not perform it. Activation and explicit resume
remain separately authorized. Ordinary open unattended recovery is unchanged.

A service stop is **not** a completed application drain. Before normal agent uninstall, use authenticated worker/run drain and wait for confirmed execution quiescence and result/remainder reconciliation. Controller uninstall must also establish exit of its own validators/continuation children; it does not establish quiescence of remote agents. Retained unpublished bytes may coexist with positively proven quiescence and must be preserved.

Uninstall disables/boots out first, then invokes the appropriate installed binary's read-only `check-quiescence --root STATE_ROOT` for **both** service kinds. Only exit zero licenses file removal. The version-1 JSON result reports `state` and an optional `reason`; the controller also reports `unresolved_children`. An active authority/root lock reports `busy`; missing/incomplete metadata or unproven started-child exit reports `uncertain`, nonzero. The controller inspects its committed child-claim metadata under exclusive authority without opening normal controller authority, initializing/repairing metadata or inferring exit from parent disappearance. The agent retains its journal-specific positive leaf-quiescence rules. Unknown/busy results leave binary, credentials, plist, marker and state available for recovery; scripts do not clear markers, signal discovered PIDs or manufacture terminal evidence. Do not create an empty journal, checkpoint/repair metadata manually or change identities to bypass this gate. Original assignment ownership is unchanged by uninstall.

After successful verification, only the known installed binary, three copied credential files, installation marker and exact service plist are removed. Empty installation directories may be removed; unknown files are left intact. The spool/state root, unpublished and accepted result bytes, identities, journals, SQLite database and recovery records are never deleted. There is no purge operation. Repeated uninstall succeeds once the managed installation and registration are absent. Errors stopping services or checking quiescence are failures, not cleanup success.

Controller inspection reads a nonempty WAL through read-only SQLite access; it never uses `immutable` to ignore committed WAL records. With exclusive authority held, an absent/empty WAL and no nonempty rollback journal permit a checkpointed-main-database read without sidecar writes. Recovery-needed journals, unavailable WAL-index access, unknown schema/proof records or unreadable metadata remain uncertainty, not permission to initialize or repair the database.

The quiescence result is a snapshot: core lock is released before script deletion. The supported serialization rule excludes a concurrent manual restart in that interval. It does not claim an atomic check/delete primitive or safe operation against an adversarial concurrent launcher.

## Bounded native service trial

The test-only fixture sources are `internal/packaging/testdata/service-trial/{main.go,run.sh}`. They add no product command or daemon. The fixture, resource-admission and controller-child inspector/lifecycle reviews were clear, and the full controller suite passed before the S5 packaging freeze. After its explicit staging release and four-target rebuilds, the preserved native snapshot contains:

- `run.sh` and native `trial-helper`;
- `agent/` and `controller/` containing that checkpoint's complete packages, `build-info.txt` and `SHA256SUMS`;
- native `bin/hermes` and `bin/hermes-synthetic`;
- coordinator-supplied `trial-config.json` with complete `controller_extra_args`/`agent_extra_args` arrays and optional bounded regular JSON files under `config/`.

Only literal `@ROOT@` substitution is performed in staged configuration. Fixture root/TLS/listen/worker/session/runtime flags cannot be overridden. The configuration's internal `approved` field is an incomplete-staging guard: the coordinator sets it when existing gates/configuration are complete, not a new operator policy or JSON-editing approval workflow. `just stage-service-trial goos goarch settings` builds and assembles the bundle without executing it or invoking sudo. It staged the recorded native `darwin/amd64` snapshot with ready settings; its agent/controller binary checksums, assets, build records and copied settings were verified against that checkpoint's rebuilt packages and supplied configuration. The local execution target is Intel macOS 13.7.8; arm64 remains compile-only. Staging and actual operator execution are separate evidence boundaries.

The preserved historical staging-only bundle is `/Users/ricardo/Documents/hermes/dist/service-trial/darwin-amd64.obPTkw`.
It is not the current qualification bundle. Its original proposed operator invocation was:

```sh
sudo /bin/sh /Users/ricardo/Documents/hermes/dist/service-trial/darwin-amd64.obPTkw/run.sh ricardo
```

That historical bundle was not executed during staging. A fresh current-source `darwin/amd64`
bundle was subsequently run by the operator on this Mac. After correcting premature post-bootout
registration checking, the fresh `darwin-amd64.EmMYqL` trial **passed** all its bounded phases and
verified final uninstall of both temporary services. Its retained state is
`/Library/HermesServiceTrial-421562bd98589576c124f6f2`. The preceding failed trial and exact scope
are recorded in [discovery §22](distributed-execution-discovery.md#22-native-installed-service-trial-on-the-operators-mac).
This qualifies only the tested native leaf-service lifecycle, not reboot/logout, agent crash,
other hardware, LAN hosts or arbitrary descendants. The script refuses existing/unknown fixed Hermes registrations or plists, creates a fresh protected `/Library/HermesServiceTrial-<nonce>` root, copies known binaries/assets and verifies packaged binary checksums. It generates private short-lived loopback mTLS identities and synthetic graphs, without account creation or host-data discovery. The supplied trial policy uses the implemented `--resource-policy` controller interface and the agent's matching `--host-id`; no synthetic-backend flag is used. Trial limits are explicit test admission choices, not observed inventory or a promise of free host resources.

The supplied Intel trial settings identify controller/host `service-trial-host` and worker `service-trial`. They approve a 4000-millicpu, 512-MiB RAM, 64-MiB spool host budget: a 500-millicpu/96-MiB/16-MiB baseline; one 100-millicpu/4-MiB/1-MiB transfer slot; and two 500-millicpu/64-MiB/4-MiB controller-helper slots. The small assignment profile is 1000 millicpu/64 MiB/8 MiB; the larger exclusive profile is 2000 millicpu/256 MiB/16 MiB. Neither requires hard tree-memory enforcement. These explicit trial limits fit the supplied snapshot of 8000 millicpu and 16 GiB RAM with about 23.6 GB filesystem space available; that snapshot is not a quota guarantee, resource reservation or hard-limit qualification. The chosen existing non-root trial account is `ricardo` (UID 501). The helper still validates the account and isolated trial scope when the operator invokes it.

Bounded phases cover identical repeat installation; controller-only failure/restart while the agent retains issued computation; exact leaf-validator cleanup via a lifetime-held fixture lock; drain and positive packaged inspection; persistent stop over a bounded observation interval, explicit start retaining pause and separate authenticated resume; a non-destructive fixture child holding the existing root lock to prove busy uninstall preserves files; then release, positive inspection, repeated uninstall and reinstall preserving identity/results/accepted prefix. The validator is a leaf mode of the same fixture executable, verifies pinned synthetic identities and exact result bytes, and spawns no validator child. No journals or markers are altered by the lock test. Busy refusal requires an actual schema-version-1 inspector `busy` JSON record plus the expected core/script gate diagnostics, with the exact fixture lock held before and after the invocation. State/results and installed recovery-file byte digests are compared immediately before/after that refused uninstall; an IPC, permission or plist error before inspection cannot pass as busy evidence. The leaf-validator cleanup proof starts its entire submission/lock/stop/release deadline before submission and must finish within four seconds, shorter than both the fixture's five-second natural delay and the controller's five-second validator timeout; a late or no-op stop is inconclusive/failing, never cleanup success. Timeout/failure cleanup stops only trial-installed matching labels, preserves all recovery files and reports incomplete; successful trials retain state and a bounded evidence marker. The helper uses a 180-second exercise budget and a separate 30-second cleanup budget. Its own synchronous shell/foreground-utility commands run in newly owned process groups: cancellation kills that narrow group, waits/reaps the direct command and bounds inherited-output pipe waiting to 250 ms. INT/TERM cancel orchestration; the script forwards interruption to and waits for its exact helper child before cleanup. This is not generic process-tree containment or a claim about detached/setsid descendants; validator leaf signal behavior remains ordinary termination.

Actual agent-service crash with intact uncertain-journal uninstall is intentionally omitted, rather than stranding an installation with no supported reconciliation path. Separate process tests are not actual service-crash evidence. System-domain/UserName configuration and live service behavior do not establish empirical reboot/logout startup: no reboot, logout, foreign-job control, research access or remote operations are included. Privileged execution remains operator-run: the agent cannot invoke `sudo`. The successful trial
was executed by the operator, not a privilege workaround through agent tools. No reboot/logout,
other-machine or study-data operation was performed.

## Evidence still required

Repository tests parse generated XML/argv, validate shell syntax and rejected input, and exercise installation/idempotent stop/start/uninstall logic in private directories with **all privilege and launchd operations replaced by local test functions**. They include failed quiescence and unknown registration checks preserving installed recovery files and retained state, exact-label absence/incorrect diagnostic classification, and a permissive-umask missing-parent rejection before any directories are created. No actual `launchctl`, account provisioning, privileged install/uninstall or host service change is performed by these tests. Additional nonprivileged trial regressions cancel/interrupt an owned synthetic shell with a foreground child, require bounded return and release of the child's lifetime lock without continued computation, reject slow/no-op stop attribution after the evidence deadline, and reject unrelated uninstall errors or missing/wrong-version busy records.

The operator-run Intel-Mac trial now verifies the exercised package/account/key path, repeated
install/uninstall, controller failure/restart without accepted-prefix replay, persistent stop and
explicit start preserving pause, bounded controller leaf-validator cleanup, busy-root uninstall
refusal, positive cleanup and retained state/results. System startup without interactive login,
reboot/logout, actual agent crash with uncertain journal, physical LAN/other targets and arbitrary
application behavior still require separate qualification. Generic descendants, hard RAM enforcement, service recovery under arbitrary applications and other targets remain unqualified. Absent that evidence, report assets and synthetic test results, not a deployment-qualified release.
