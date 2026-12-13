# Local development and executable contracts

This is the authoritative development workflow and wire-usage guide. Architectural guarantees remain in [design.md](design.md). All fixture inputs are synthetic; these commands authorize no deployment or research-data access.

## Supported workflows

The module is `hermes`. The exercised native toolchain is Go **1.25.5**, macOS amd64; `go.mod` requires that version and `Justfile` pins `GOTOOLCHAIN=go1.25.5`. Go and `just` must be available on the development machine. This is not a target-host installation requirement.

Use Pi's provided tools:

- `build`: discovers `Justfile` recipe `build`; compiles the current `cmd` entrypoints with `CGO_ENABLED=0` into `dist/local/`. These are native development binaries, not qualified deployment packages. Library packages are compiled as entrypoint dependencies and exercised by `test`.
- `lint`: recipe `lint [paths...]`; formats supplied files/directories with gofmt and runs `go vet ./...`. Without paths it formats `cmd` and `internal`. When coordinating concurrent writers, supply only owned paths. Vet is read-only and repository-wide.
- `test`: recipe `test [paths...]`; runs `go test ./...` or the supplied repository-relative package directories. Focused example: `internal/contracts`.
- `just test-controller REGEX`: runs uncached selected controller regressions using Go's test-name
  filter. For example, `just test-controller '^TestRunValidatorsCancellationCommitContract$'`.
  This keeps small regression feedback separate from the expensive full controller suite; it is
  not a substitute for the full `test` release gate.
- `deps`: discovers `go.mod`; use it for dependency add/remove/update rather than editing dependencies manually.

These recipes are also available directly as `just build`, `just lint [paths...]`, `just test [paths...]`. Run build, lint, then test after changes. The contracts tests compile and launch the two real fixture executables in test-private directories. They exercise stdin/stdout, preparation once for two units, incremental output, explicit local-publication acknowledgments, finish, domain rejection, validator operational failure and controlled preparation/unit process failure.

SQLite selection is **modernc.org/sqlite v1.44.3**, pinned through `deps` in `go.mod`/`go.sum` with its transitive dependencies. The driver is pure Go; the agent remains cgo-free and does not import controller storage. `internal/controller` owns its authority database, SQL and durability settings; the agent separately owns its local spool ledger. The connected local integration tests below exercise SQLite behavior; a fixture build alone is not durability evidence. No copied Dagu source or dependency is used.

### Operator start, status, stop and recovery

This is an ordered usage path, not permission to access an account, deploy a service or select
new budgets. Use approved artifacts, application contracts, resource policy, target qualification
and independently provisioned credentials. Start with the [Python example](#ordinary-python-study-example)
for its application/validator interface, or supply your own approved application. Packaging guidance
belongs in that example and [deployment.md](deployment.md), not a copied study or interpreter.
The source recipes above produce the normal `dist/local/` commands; there is no `run-all` facade.

1. **Choose the mode and explicit limits.** For connected native work, follow
   [configuration and transport](#configuration-and-transport). For Kaggle, read
   [planning approval](#local-upfront-configuration) and [service configuration](#opt-in-cpu-service-activation).
   CPU count alone supplies no RAM, storage, session/time allowance or permission. Check actual
   artifact sizes against both `--max-artifact-bytes` and approved ingress/storage reservations.
2. **Bootstrap the catalog before enabling new planning.** Start the normal controller below
   **without** its two Kaggle configuration flags. Publish the approved application executable,
   agent and input files with `artifact-put`; retain the returned SHA256/size records. Submit a
   fixed `contracts.Submission` with stable request/run/unit/package identities. Publication is
   not runtime approval, and submission is not a scientific result.
3. **Stop/join that controller; configure managed execution if approved.** Supply the verified
   Linux runtime references in the planning file and one explicit service file per existing owner
   or finite preapproved request, or an explicit standing successive-batch approval. Restart the same root with the two flags shown below. New plans
   require `input_staging`; an existing owner may instead use qualified supplied `input`.
   Files are startup snapshots, not a hot-reload interface. Repeat `--kaggle-cpu-service-config`
   for additional independently approved files. Use standing approval, not an external plan generator, for successive finite batches.
4. **Observe application and owner separately.** Use `status RUN_ID` for acceptance/quiescence
   and `managed-status MANAGED_OWNER_ID` for staging/submission/collection/uncertainty. A raw ACK,
   notebook status, phase name or source pin is not acceptance. Read the
   [status and recovery rules](#managed-status-and-input-recovery) before intervening.
5. **Stop only your owned controller, join it, then inspect offline.** Stop new work through
   existing controls when needed; SIGTERM of the controller is not remote cancellation. Do not
   inspect a live root as if its local lock or cloud children had been released.
6. **Recover the same originals.** Restart the same root/configuration/request IDs with original
   absolute cutoffs. Preserve source pins, exact hints, candidates, ACKs and private checkpoints.
   An unknown upload/create/submit does not permit repeating its effect, changing bindings,
   extending windows, widening upload origins or allocating substitute IDs. A fresh approved plan
   is for genuinely new eligible work, not an escape from unresolved ownership or a held-slot cap.

All uppercase shell variables below are **operator-supplied placeholders**, not defaults.
`SERVER_*` identifies the controller's server certificate/key; `OPERATOR_*` identifies the separate
operator mTLS certificate/key. Protect the root, logs and configuration files. The validator path,
IDs and literal arguments must match the application; for the Python example use its persistent
approved Python executable and separate `--validator-arg=-B` and
`--validator-arg=/absolute/path/agent_validator.py`. Never copy the interpreter into a zipapp.

```sh
umask 077
# Managed restart form. For first catalog bootstrap, omit BOTH Kaggle flags.
dist/local/hermes-controller --root "$STATE_ROOT" --listen "$LISTEN_ADDRESS" \
  --ca "$CONTROLLER_CA_PEM" --cert "$SERVER_CERT_PEM" --key "$SERVER_KEY_PEM" \
  --workers "$APPROVED_WORKER_IDS" --resource-policy "$RESOURCE_POLICY_JSON" \
  --runtime-id "$RUNTIME_ID" --validator-id "$VALIDATOR_ID" --profile-id "$PROFILE_ID" \
  --validator "$VALIDATOR_EXECUTABLE" --max-artifact-bytes "$APPROVED_ARTIFACT_LIMIT_BYTES" \
  --kaggle-cpu-planning-config "$CPU_PLANNING_JSON" \
  --kaggle-cpu-service-config "$CPU_SERVICE_JSON" >"$PRIVATE_CONTROLLER_LOG" 2>&1 &
CONTROLLER_PID=$!

# During catalog bootstrap, omit both Kaggle flags above. Publish each required file.
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" artifact-put "$APPROVED_ARTIFACT_FILE"
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" submit "$SUBMISSION_JSON"
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" status "$RUN_ID"
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" managed-status "$MANAGED_OWNER_ID"

# In the shell that owns this child; never discover/kill somebody else's process.
kill -TERM "$CONTROLLER_PID"
wait "$CONTROLLER_PID"
dist/local/hermes-controller check-quiescence --root "$STATE_ROOT"
```

Global operator TLS flags go **before** the subcommand. For `plan_request` entries, the owner ID
is `managed-` plus the lowercase SHA256 of the exact bundle-ID bytes (the rule in
`KaggleCPUPlanRequest.Identity`); it is not the notebook or dataset slug. Preserve the original
bundle/request identifiers rather than inventing another owner when a lookup fails. The offline
inspector's `quiescent` result concerns local controller authority/owned children only, not Kaggle
termination, output completeness or reusable external capacity.

### Inspecting and repairing scheduling without code or database edits

Use the same operator mTLS flags before each command. These are localized metadata operations;
none downloads cloud files, cancels a provider session or changes a scientific result.

```sh
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" unit-status "$RUN_ID" "$UNIT_ID"
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" resource-status "$HOST_ID"
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" resource-policy
```

New policy revisions must reserve positive `validator_reservation.cpu_milli`; validators and
continuation adapters use this same helper reservation to construct their native thread hints.
Zero is not a valid way to disable validators. Exact historical zero-CPU policy/claim metadata
remains readable on restart, but cannot admit/start a new child. Install a corrected revision
through the normal policy operation; do not edit historical proofs or the database. Other
resource ceilings and already issued assignments remain unchanged.

`unit-status` supplies original spec identity, accepted candidate, ownership/uncertainty, charged
attempts and effective allowance, retained validation state, missing dependencies, qualified
resource floors, approved profile candidates and localized blockers. Profile fit is not admission:
current observations, other reservations, capabilities and actual limits still apply. Displayed
candidate history is bounded; its inspection token includes the target's full candidate metadata,
not historical payload bytes. Workflow waiting explanations reuse these current-stage facts;
state remains active and independent valid work continues. A blocker is not a study stop.

For an exceptional scheduling repair, copy the exact `spec_digest` and `inspection_token` from a
fresh inspection into a private request file. The following is a template, not executable approval:

```json
{
  "schema_version": 1,
  "request_id": "<stable-new-repair-request-id>",
  "run_id": "<original-run-id>",
  "unit_id": "<original-unit-id>",
  "spec_digest": "<exact-original-spec-digest>",
  "expected_inspection_token": "<exact-current-inspection-token>",
  "grant_attempts": 1,
  "require_exclusive": false,
  "reason": "<why this operational retry is authorized>"
}
```

Run `hermes [TLS flags] unit-repair REQUEST.json`. `grant_attempts` is explicitly 0 or 1: an
additional bounded future attempt, not a reset of attempts already charged. Optional `minimum`
is a resource vector (`cpu_milli`, `memory_bytes`, `spool_bytes`) that cannot lower the existing
minimum; `require_exclusive=true` monotonically requires a fitting approved exclusive profile.
Neither grants new host capacity, removes immutable placement/capability restrictions nor rewrites
issued allocations. If a needed profile is not approved, update policy first through
`hermes [TLS flags] resource-policy POLICY_REQUEST.json` using the existing revision-checked
`PolicyRequest`; normal admission still decides when it can run. Qualified resource recovery
happens automatically when policy already supplies a valid path—this command is not a routine gate.

The S12 ownership extension reports every outstanding assignment in `owners`; legacy `owner` is only a deterministic representative, not the complete ownership set. Inspection tokens include all owner evidence, and repair must reject any outstanding owner. Never use a selected representative or an advisory cancellation marker to conclude another attempt disappeared.

A repair preserves counters, candidates, acceptances and data-loss history, clears only recognized
operational scheduling reasons and re-enqueues the original eligible work. Ordinary repair rejects accepted
work, any unresolved owner, retained candidates or domain rejection: do not recompute to bypass
validation. The separately approved terminal-finite overlap form below preserves original owners
rather than declaring them resolved. Stale inspection fails atomically; inspect again, understand the change and use a new
request ID. If a reply is lost, replay the **same request body and ID**; it cannot grant twice.
No SQL, root deletion, new scientific unit IDs or cleared journals are needed or permitted.

Use `hermes [TLS flags] validation-retry REQUEST.json` for an **exhausted operationally failed**
retained candidate, not a scientific rejection. Its request has the same identity/token/reason,
`candidate_digest` naming that exact candidate and a bounded `grant_attempts`. Positive cleanup of
all relevant owned validator claims is required; live/uncertain validation cannot be cleared.
Attempts and result history remain intact. A candidate with automatic attempts remaining needs no
manual nudge; let ordinary validation recover. Successful publication/validation is still distinct
from numerical acceptance and external execution bookkeeping.

For a `started_exit_not_observed` controller-child claim, only the live owner can record its actual
`Wait`; its positive exit write now survives ordinary metadata-connection contention without an
artificial helper deadline. A capacity blocker does not identify whether the child is still alive
or an earlier owner lost its proof. No normal operator operation reconstructs a discarded `Wait`
result or clears an uncertain started controller-child claim. Neither controller restart, a missing
PID nor an expired validator runtime bound establishes exit. Preserve the claim and original
candidate/attempt history when positive proof is unavailable; `validation-retry` is not a bypass.
If separately approved, an ordinary revision-checked policy update can add helper slots within
existing host limits while every uncertain claim remains charged. This permits additional admitted
validation, not release of the old claim. The normal validation loop remains serial, and continuation
adapters share the helper slots. Restarting with an unchanged exact historical bootstrap policy
honors a newer persisted policy head; historical revision contents must not be edited.

A `reserved_never_launched` claim is different: the live owner can finish its real pre-start
cleanup, and a normal same-root restart after stopping/joining the previous controller clears
only previous-instance `started=false` claims and their proven scratch. Already-started unproven
claims stay charged. Do not edit counters or infer exit from a cleanup timeout. Positive no-start,
actual failed-Start and returned-IO cleanup now survives ordinary metadata contention on the
existing controller-owned lifetime; canceled callers return boundedly while pending cleanup stays
owned. Authority shutdown cancels/joins that work and leaves interrupted charges for normal safe
startup handling. This is not permission to clear a started unknown child or to retry a candidate
whose ordinary validation attempts remain. See [artifact cleanup](#artifact-store-integration).

### Explicit terminal-finite missing-only overlap

After explicit operator approval of possible duplicate computation, use the existing
`unit-repair` command with the usual fresh unit/spec/inspection-token bindings, a stable new
request ID, `grant_attempts: 0`, no `minimum`, `require_exclusive: false`, and:

```json
"terminal_finite_overlap": {
  "accept_duplicate_execution": true,
  "owners": [
    {"assignment_id": "<original-owner-from-unit-status>", "assignment_digest": "<exact-original-digest>"}
  ]
}
```

This fragment supplements the normal complete repair request; it is not an executable approval.
List **every** currently inspected owner. The controller derives and pins the exact original
fixed-CPU managed owner/bundle/execution/input/source binding. Every original must already have
known exact execution/source/input pins and no genuine SDK final. This conditional permission may
be recorded for those exact already-running originals: it is **not** an assertion of termination.
Only later already-qualified persisted logical terminal evidence with released execution-slot
accounting permits a replacement seal. No active owner is duplicated by this terminal-only
approval, even if another automatic HTTP429 fact exists; ordinary automatic behavior for units
without such an approval is unchanged. Both authentic uncertain SDK inventory and no received
lifecycle inventory are supported; neither becomes positive process-exit/no-start proof. Every
retained candidate, rejected science, acceptance, unknown/nonfinite owner or exhausted original
allowance refuses the request. Validate/import existing authentic results/finals first.

The explicit request is current-unit demand for an active ready nonpaused independent run; no
invented workflow/dependency graph is needed. A workflow run must still be its active current
stage. Approval does not issue immediately: the ordinary scheduler rechecks the complete binding,
owner set, qualified logical terminal state, candidate absence, readiness and current approved resources before consuming it for
one additional assignment within the **existing** attempt allowance. Old owners/allocations/charges
remain recorded. `unit-status` exposes `terminal_finite_overlap_request` and, after consumption,
`terminal_finite_overlap_assignment`. Replaying the same request is idempotent; a new request ID
cannot re-arm an already recorded approval. A generic SDK replacement no-start refund does not
re-arm it or restore automatic429 fallback. Only an existing qualified clean CPU capacity refusal
may release consumption by that **exact never-admitted reservation**, inside the same atomic
refusal/refund transaction. The same nonce/pins and original/refused/replacement history remain;
no new permission or numerical attempt is granted. Ordinary absolute refusal cooldown and all
fresh-seal checks still apply. An old refusal replay cannot release a newer reservation's
consumption. Other finals/refunds/expiry/termination cannot re-arm it. No blanket bypass of
automatic HTTP429/demand gates is added.

Configure the prospective CPU assignment unit cap **before** enabling recovery seals. First-valid
validation remains the acceptance boundary. Only after every original notebook unit is accepted
can the existing `provider_logical_terminal_all_accepted` closure reconcile redundant old members;
that does not create SDK finals, claim complete collection, refund attempts or prove VM erasure.
No controller restart or original clock extension is part of the approval.

### Explicit Darwin packages

The supported target recipes are now `just build-agent <goos> <goarch>` and
`just build-controller <goos> <goarch>`. Both arguments are mandatory; currently only
`darwin/amd64` and `darwin/arm64` are accepted. They write self-contained directories under
`dist/agent/<goos>-<goarch>/` or `dist/controller/<goos>-<goarch>/`, containing the executable,
install/uninstall/lifecycle scripts, plist/shared service assets, `build-info.txt` and `SHA256SUMS`.
The build pins `CGO_ENABLED=0`, `GOAMD64=v1` and `GOARM64=v8.0`. `HERMES_VERSION` optionally sets
the linker version (default `dev`; only letters/digits/`.`/`_`/`+`/`-`); build metadata retains the
Go/VCS revision and dirty state rather than pretending a development build is a release.

All four target recipes and generated binary checksums were exercised at the packaging checkpoint.
Native amd64 controller/agent `--version` reported Darwin/amd64, v1, Go 1.25.5, cgo disabled,
protocol 1 and explicit unknown/unsupported containment/enforcement capabilities. Arm64 packages
were cross-compiled and inspected only, not executed. No Linux finite package exists yet. See
[deployment.md](deployment.md) for lifecycle/credentials and target evidence still required;
compilation and script presence never qualify service supervision or process-tree containment.

### Darwin/arm64 compile-only development check

`just check-darwin-arm64` cross-compiles all `./cmd/...` with the existing pinned toolchain,
`GOOS=darwin`, `GOARCH=arm64`, `CGO_ENABLED=0` and `GOARM64=v8.0`. It writes only
`dist/local/checks/darwin-arm64`; it does not execute foreign binaries or modify packages or
staged service-trial files. The current snapshot passes compilation only—not physical Mac Mini,
runtime or service qualification. Target/lifecycle evidence stays in [deployment.md](deployment.md).

### Linux compile-only development check

`just check-linux-agent` cross-compiles `./cmd/hermes-agent` and the
`internal/platform` test binary for **linux/amd64**, using the existing pinned Go
1.25.5 toolchain, `CGO_ENABLED=0` and `GOAMD64=v1`. It writes only
`dist/checks/linux-amd64/hermes-agent` and `dist/checks/linux-amd64/platform.test`;
`go test -c` compiles tests without executing them. Both targets have passed this
compile check; neither foreign binary is run.

`just check-linux-synthetic` separately cross-compiles the application-neutral
`./cmd/hermes-synthetic` fixture with the same target/toolchain settings to
`dist/checks/linux-amd64/hermes-synthetic`. It does not replace the already verified
agent or execute either foreign binary. This prepares a runtime artifact for later
explicit approval and qualification; compilation grants neither runtime nor cloud authority.

The native build/lint/test defaults and Darwin package recipes are unchanged; this
check does not modify packaged agent/controller or staged service-trial directories.

These are development compile artifacts, not a Linux package or evidence of Linux
execution, container/effective-resource correctness, a qualified backend, hard
quotas or Kaggle admission. SDK/controller native-Darwin admission gates remain
closed to Linux; a successful compile does not authorize deployment or execution.

## Ordinary Python study example

`just check-python-study` checks the small application-neutral example in
[`examples/python-study`](../examples/python-study/README.md). The recipe uses an isolated
`uv run --no-project` environment with NumPy 2.3.5 and Python's standard `unittest` runner;
it does not add Python dependencies to the Go project or install into a study environment.
The first check tests ordinary Python calculation and CLI output against supplied synthetic
CSV data. The recipe then passes that environment's `sys.executable` through the explicit
`HERMES_TEST_PYTHON_STUDY_INTERPRETER` test setting and runs only `TestPythonStudy` in the
controller package. The uv parent waits for that Go-test child so its temporary Python
environment survives for the entire check. That local integration uses the existing native
connected agent with a small example application adapter and independent analytic validator. It does not copy the
interpreter or reconstruct a Python environment. Default Go tests skip this opt-in check
when the interpreter setting is absent; a configured but broken environment fails rather
than silently skipping. The ordinary study function has no Hermes imports or worker protocol.
The six Python checks and explicit native integration have passed: the controller accepted
one numerical result and recorded the assignment quiescent. The full Go suite has also
passed, with the opt-in Python case skipped there and executed separately by this recipe.

These recipe checks are local; they do not themselves qualify Kaggle execution, interpreter
relocation, dependency deployment, Perry compatibility or a physical multi-Mac setup.
A separate [live trial](distributed-execution-discovery.md#18-ordinary-python-study-on-kaggle--november-29)
has run the same study directly and through the finite agent on Kaggle. Its approved executable
was a standard zipapp containing `study.py` and `agent_adapter.py`, with an absolute shebang
selecting the observed in-place Python and an entrypoint checking the qualified Python/NumPy
versions. Only that code archive was deployed; NumPy/native libraries remained with Kaggle's
interpreter. The path and versions from that trial are not universal defaults. This packaging
option needs no new runtime-reference field, copied interpreter or Go launcher shim. Using the existing
native adapter does not choose a different backend: the current Kaggle path retains the Go
finite agent, as described in [design §12](design.md#managed-finite-sessions). Native build/lint/test defaults remain
unchanged; run this separate recipe when checking the Python example.

## Metadata and immutable identity

`internal/contracts` is the single Go definition of the implemented wire structs. JSON uses `schema_version: 1`. `Decode` accepts at most 1 MiB, rejects unknown fields, duplicate keys (including case aliases), nesting beyond 64 levels and trailing values. Call the concrete record's `Validate` **after** `Decode`: concrete codecs enforce required-field presence and clock shapes, but decoding does not establish full semantic or execution-context authority. `ValidateGraph` validates the bounded sealed unit list, duplicate IDs, missing dependencies and cycles before issuance. Graphs/packages/assignments have at most 1024 units; results have at most 1024 declared files. Large data is never embedded in these records.

- `Artifact`: lowercase SHA256 digest, byte size and media type; no mutable location.
- `Unit`: application unit ID and supplied scientific spec digest; input artifacts, operation, runtime compatibility, validator revision, dependencies and capabilities. `CompatibleUnit` compares the entire immutable definition and rejects mutation even when a caller reuses the supplied digest. Exact repeated registration is idempotent. Arrays are ordered and are not normalized (including nil versus empty); producers should retain one representation.
- `Package`: immutable ordered unit references and preparation artifacts. A package is not an acceptance unit.
- `Assignment`: run/assignment/worker/execution-session identity, package digest, unit references, runtime/profile/policy revision and finite deadline ordering. It contains placement, unlike `Unit`. An application spec or full unit digest does not change when placement/profile changes. Contextual checks (assignment subset of package, runtime compatibility, artifact existence and references to registered immutable units) belong to the consuming controller/agent.
- `Candidate`: unit/spec and assignment/attempt identities, outcome and declared relative file/artifact references. Paths must be clean, relative, non-traversing, at most 4096 bytes, with no backslash or NUL. Candidate validation is envelope validation, not scientific acceptance. Consumers must bind it to the issued assignment/pinned unit and verify bytes.
- `Digest` hashes Go JSON encoding of the supplied value; `Hash` hashes bytes. `Digest` is deterministic for these concrete structs, not a general cross-language canonical-JSON standard. Scientific `SpecDigest` is supplied by the application over its own immutable spec, not computed from host/profile metadata.

The foundation exposes immutable *record contracts*, not an immutable Go object abstraction; consumers must not mutate retained records and must persist/reject incompatible re-registration transactionally. There is no generic registry or controller scaffold here.

## Application stdin/stdout

Use `MessageReader`, `ReadMessage` and `WriteMessage` for newline-terminated protocol JSON (maximum 64 KiB per line). Stdout contains only protocol; stderr contains customer diagnostics/progress, relayed with bounded best-effort buffering by the agent. See [customer-job logs](#customer-job-logs-and-progress).

1. Agent launches the application with an explicit executable/argv, local manifest and private output directory.
2. Application prepares once, then emits `ready`.
3. Agent durably records a start grant and sends `execute_unit` with `unit_id`. Only one unit is outstanding.
4. Application closes its result files and candidate manifest, then emits `unit_result` with `unit_id` and relative `manifest_path`.
5. Agent verifies and durably publishes locally, then sends `published` for the same unit. This is **local durable publication**, not controller receipt or domain acceptance; controller outages do not prevent continuing issued finite work.
6. Only after that acknowledgment may the next grant be sent. `finish` after any outstanding result is locally published elicits `finished` and successful exit.

After successful enforced stop, the agent keeps ownership of its single `Cmd.Wait` through the
original handoff deadline or earlier caller cancellation. It closes new grants and records true
observed leaf exit before its first lifecycle/final publication; the old short post-Kill delay is
not the successful-stop observation limit. Failed signal delivery remains prompt/fail-closed.
Only synchronized Wait plus positive process state proves leaf exit, not Kill, EOF, disappearance
or `ECHILD`. If the entire finite handoff expires first, the local uncertain journal and already
published prefix remain; a canceled output context need not export a new uncertain inventory.
The real-child barrier regressions in `internal/agent/late_wait_test.go` exercise these native
leaf contracts, not arbitrary descendants or live Kaggle operation.

Application exit, unexpected messages and missing bytes are operational failures. `finished` is a protocol report, not proof of successful process exit; the agent still owns quiescence and result/remainder inventory. A later nonzero exit or the assignment's own original deadline can be isolated only after joined positive exit, complete delivery/reconciliation, FINAL acknowledgment and durable `FinalSent`. Original caller cancellation and independent cleanup/storage/signal failures remain host-level. The fixture does not implement agent gates, deadline enforcement, journaling, durable artifact publication or controller acceptance.

### Trusted validation assignment context

Normal controller validation stages `assignment.json` beside the existing `unit.json` in the
private validation directory, **outside** the result root. A validator derives the trusted path
as `Path(unit_path).parent / "assignment.json"`. There is no new argv option, environment variable,
result mode flag or private database lookup. Existing `--manifest`, `--root`, `--unit`, their
candidate/unit bytes, verdict protocol and five-second validator limit are unchanged. Existing
validators may ignore the extra file.

The controller snapshots the original assignment from its indexed candidate assignment binding
in the same short metadata transaction as the candidate, pinned unit and child reservation. It
checks assignment/attempt/run/runtime and original unit/spec membership, then stages those exact
bytes and accounts for them in both child admission and scratch reservation. Result content named
`assignment.json` remains under the result root and cannot replace this trusted sibling file.
Missing/corrupt/mismatched controller context is an operational failure, not scientific rejection.

A consumer validator using this context must match candidate assignment/attempt and pinned
unit/spec before selecting an application-owned predicate. The original assignment's complete
clock triplet selects legacy bound-dependent checks; complete omission selects only the explicitly
supported new form. Never infer this from result text, a global mode or absent sidecar. Standalone
legacy validator fixtures without context may retain their bounded-only behavior; missing context
must not license omitted-clock results. This metadata addition does not alter scientific guards.

## Customer-job logs and progress

**No customer logging API is required.** Write ordinary progress/diagnostics to stderr and flush
promptly (for Python, `print(..., file=sys.stderr, flush=True)` or an appropriately configured
logger). Keep stdout exclusively for Hermes protocol messages. Do not print secrets. Hermes does
not parse percentages, infer unit completion from text or require a structured customer format.

### Consumer checklist

1. **Emit useful application status.** Write coarse preparation/phase/unit start, completion and
   failure messages to stderr, with application/unit identifiers where useful. Flush promptly;
   avoid per-record noise and secrets. Hermes relays this text: it does **not** generate its own
   preparation/ready/unit-start/publication/success progress events or mirror stdout protocol
   messages. An application that logs only fatal exceptions will still be quiet while healthy.
2. **Use updated controller and agent binaries.** The normal [build workflow](#supported-workflows)
   includes this feature; no separate release or customer API is required. Native workers need
   the updated agent. For future Kaggle notebooks, build the Linux agent with the documented
   `just check-linux-agent` recipe (`dist/checks/linux-amd64/hermes-agent`) and publish/pin that
   artifact through the existing approved bootstrap/input workflow. This is compile-only output,
   not deployment qualification; do not upload the Darwin `dist/local/hermes-agent` to Kaggle.
3. **Enable ordinary observation.** Start the updated controller with the existing approved
   configuration and protected log destination. Native forwarding needs no extra logging flag.
   Existing CPU service configurations enable automatic exact-owned Kaggle retrieval with
   `--kaggle-log-interval=1h` by default; `15m` selects a shorter interval and `0` disables it.
   Logging does not require enabling planning or a standing issuer. Retain any issuance hold.
4. **Read the controller log.** Its normal service log or redirected stderr contains both Hermes
   messages and attributed `job_log`/observation/gap records. Existing log viewing/retention is
   sufficient: no operator intervention, manual relay or log-history API is needed for automatic
   collection. `managed-logs` is an optional **fresh upstream read**, not a reader of retained
   controller records; Hermes exposes no API/CLI for reading that retained log history.
5. **Keep upgrades separate from live work.** Stop/join and replace an owned controller through
   the existing authorized lifecycle, retaining the same root and original owner/configuration
   identities. An updated controller can harvest notebook output already exposed by old agents,
   but cannot recover their private application stderr buffers. Pin updated agents for future
   work; do not modify/reissue running notebooks, reset history or extend deadlines for logging.

For example, an application can report a preparation phase without changing its existing protocol:

```python
import sys

print("phase=prepare state=start", file=sys.stderr, flush=True)
# Perform the application's existing preparation here.
print("phase=prepare state=complete", file=sys.stderr, flush=True)
# Continue the existing stdout ready/execute/result/publication protocol unchanged.
```

These are illustrative human-readable messages, not required field names or a new protocol.
They report application observations, not controller acceptance. Qualify the application's actual
emitted text together with the relay before promising progress visibility: synthetic Hermes
transport tests alone do not prove a particular customer application emits useful status.

### Delivery, scheduling and limits

The normal protected **controller log** is the combined observation stream. Native `job_log` JSON
records carry controller-derived `run_id`, `assignment_id` (also the attempt identity), `worker_id`,
`session_id`, `package_digest`, `stream:stderr`, agent capture `time`, controller `received_at`, and
quoted `data`. Newlines/control characters cannot forge separate infrastructure records. Shared
preparation/process output is assignment-scoped; Hermes does not guess a unit identity from text.
The existing status APIs/SQLite catalogue remain authoritative for execution and validated results.

Connected agents forward asynchronously via worker-mTLS `POST /v1/job-logs`. The bounded
`contracts.JobLogBatch` is an internal agent/controller envelope, not a customer interface. Each
batch has at most16 entries of4096 UTF-8 text bytes, original assignment/worker/session identity,
and optional nonnegative `dropped` **byte** count. The controller validates certificate and stored
binding, including late exact-bound output, then emits to its ordinary logger. Its explicit received
ACK is not durable result receipt, fsync or request-id replay. No log tables or durable delivery
journal are introduced. Transport failures never become application errors. Each agent queue holds
at most64 text entries plus one4096-byte partial buffer. A250ms tick flushes partial text; delivery
can lag under backpressure. Sends/final flushing use a2-second network budget. Overflow/unavailable output is dropped rather than retried; a loss marker is sent
with fresh text or a final best-effort flush when delivery is possible. An unreachable endpoint or
canceled agent cannot guarantee delivery even of that marker.

Finite agents emit one-entry attributed JSON batches to inherited stderr instead of contacting a
controller, keeping individual frames within the provider's record bound even after escaping. A
process-local context-aware token protects shared stderr deadline/write/reset ownership across
concurrent finite assignments. The managed notebook inherits this stream; scheduled retrieval brings it to the
controller log. Standalone offline finite exchange has only that local stderr sink, not automatic
controller forwarding. Application stdout remains untouched. New agent binaries are required for
this relay: changing the controller does not update already-pinned native/finite executables or a
running notebook's source.

When CPU service transports are configured, the controller observes exact-owned notebook logs
immediately, then waits **one hour after each pass** by default. Override at controller startup:
`--kaggle-log-interval=15m`; use `--kaggle-log-interval=0` to disable automatic retrieval (on-demand
`managed-logs` still works). Negative/overflow/invalid durations fail startup. This flag grants no
CPU planning/submission rights and does not create transports or discover credentials. Without
CPU services no observer runs. Kaggle records carry managed `owner_id`, exact notebook owner/slug/
version, provider `stream`, opaque `provider_time`, controller `received_at`, and quoted `data`.
Finite application batches retain their original assignment/worker/session attribution in the
provider text; notebook-wide output does not invent a single run or unit identity.

Automatic observation is an independent joined loop, not part of execution/collection advancement.
It reuses exact verified ownership, frozen credentials, transfer admission and existing60-second
provider/network limits. Both automatic harvest and on-demand `managed-logs` use the same upstream
`GetKernelSessionLogsStream` read (30-second wait for a log location), accepting live SSE or
persisted JSON arrays; there is no separate instant-snapshot mode. The on-demand route streams to
its caller, whereas automatic harvest buffers one bounded observation until end/error/limit and
then suppresses an unchanged previous prefix and emits remaining records to the controller log.
Immediate first observation does not mean immediate first received progress. Sequential reads and
admission can delay log observations; the interval is not a receipt SLA. Metadata is keyset-paged for nonclosed owners plus the64 most recently sealed
closed owners; a successful bounded final closed observation is not retried. Terminal executions
still collecting/unresolved continue hourly observation. No candidate hint/latest-version lookup
or pre-submit owner authorizes a request.

Each provider snapshot is bounded by1MiB raw input, at most4096 entries and1MiB encoded observation
budget (including reserved terminal space); oversized64KiB records are not partially printed.
Only the unchanged previous prefix is suppressed, preserving repeated identical messages within a
snapshot. A changed/shorter history produces `history_reset_replay`; startup or an evicted owner
may replay its snapshot. At most128 owner prefix/count/final states are retained in memory; eviction
is reported. These are not durable provider cursors. Byte/time limits explicitly mark gaps, not
'up to date': a provider returning only a capped prefix can permanently hide later output. More
than64 closed owners between passes can miss the bounded terminal tail. There is no historical
backfill, gap-free/exactly-once guarantee or log-payload database.

`job_log_gap`/observation markers expose retrieval failures, truncation and replay boundaries with
static reasons/numeric HTTP statuses, never raw provider errors/headers/credential-bearing URLs.
Agent queue/transport loss is similarly counted when delivery is possible. Retention/rotation of
the combined log follows the existing service/operator log destination; protect it as customer
content. A controller log ACK does not promise that an arbitrary failed log sink retained bytes.
Normal OS log writes have no hard wall-clock guarantee for blocked devices/filesystems. Logs are
advisory: logging loss must not affect calculation, ownership, retry allowances or acceptance.

## Synthetic executables

`cmd/hermes-synthetic` accepts `--manifest <fixture.json> --output <private-dir>`, optional
`--delay-millis` (per-unit delay override) and `--prepare-delay-millis` (before ready), each at most
60000 ms. These application-owned timing controls exercise outages and interruption, not production
resource policy. `testdata/synthetic/manifest.json` is a one-unit sample; its distant deadlines are fixture values, not deployment policy. The fixture manifest contains an assignment, full unit definitions, `failure` and `delay_millis` (0–60000). Failure values:

| Value | Behavior |
| --- | --- |
| empty | Correct deterministic per-unit result |
| `exit_prepare` | Nonzero exit before ready |
| `exit_unit` | Nonzero exit on first grant |
| `reject` | Complete, well-formed but domain-incorrect result |
| `validator_error` | Complete result requesting controlled validator operational failure |

`cmd/hermes-synthetic-validator` accepts `--manifest <candidate.json> --root <result-dir> --unit <pinned-unit.json>`. The pinned unit is required: self-consistency with arbitrary claimed result keys is not enough. An assignment-local fixture manifest validates its units and exact assignment correspondence; dependencies may refer to accepted units outside that assignment. The controller, not the fixture, validates the complete sealed graph and prerequisite acceptance. It verifies declared bytes and deterministic result identity/value. Success emits `Verdict{schema_version,valid,reason}` as JSON and exits zero, including `valid:false` for explicit domain rejection. Verdict decoding requires an explicit, non-null boolean `valid`; missing/null is a protocol error, not implicit rejection. Missing/corrupt files, malformed input or controlled operational failure produce stderr and nonzero exit **without a domain verdict**. A real controller must bound validator time, memory and output; a crashed validator is not a scientific negative.

The fixture accepts only its small synthetic files (at most 1 MiB). It writes closed files but does not itself promise crash-durable publication. A production agent must ingest them through durable publication before acknowledging `published`.

## Artifact-store integration

The local store in `internal/artifacts` exposes `New(root,maxSize)`, `Publish(ctx,digest,size,reader)`, `Contains(digest,size)` and `Open(digest)`. The parent directory of the store root must already exist on a trusted local filesystem. Only successful publication (verified bytes, no-replace publication and sync) permits committing metadata references. Construct the store under its controller/agent root authority before any publisher starts: reopening then discards only reserved regular ingress scratch from the previous, stopped publisher process. Cleanup enumerates names in batches once at open, never reads/hashes canonical payloads or scans on each admission. Unexpected objects in that private temporary namespace fail closed. `Publish` returning `artifacts.ErrIngressCleanup` means private scratch could not be removed: keep its affected transfer/storage reservation until successful exclusive reopen, even if a canonical blob exists. Canonical blobs, including unreferenced ones, remain retained; this is not garbage collection or proof that application children stopped. `Contains` is a metadata-only lookup, not a full rehash or proof that a concurrent publication has completed its directory sync. The controller must persist successful `Publish` outcomes before allowing new metadata references; mere path visibility is insufficient. The store has concurrency, invalid-input and ordinary reader-failure tests and a focused correctness review. Additional tests inject file/directory-sync errors and terminate a child process after file sync, after no-replace linking, and after directory sync before return; retry must preserve complete bytes and succeed without replacement. These exercise process-loss boundaries, not power loss or filesystem failure certification. The controller transaction/acknowledgment boundary is exercised separately by the connected integration tests below. See tests beside that package.

Transfer admission first checks cancellation and waits for its database connection with the
original caller/IO context. Only after owning that connection does the short local metadata
transaction use the existing controller lifetime/WG: caller cancellation cannot auto-rollback an
entered admission into `sql.ErrTxDone`, while authority Close can still cancel/join it. A canceled
caller waiting for the sole connection still returns without a claim; there is no uncancelable
connection wait. Original IO and release contexts are unchanged. If cancellation wins during an
admitted commit, release that local transfer hold before returning cancellation and never start
provider IO or read publication source bytes. Permanent publication intents remain normal retained
metadata, not proof of bytes received. No SQL/provider error is globally reclassified as cancellation.

Returned transfer IO and successful temporary-scratch cleanup are required before releasing a
transfer hold. Its metadata release now shares the existing joined controller lifetime rather
than a one-shot five-second helper deadline: ordinary connection contention can delay release,
not discard it. Caller cancellation remains bounded; active IO and any queued cleanup are still
canceled/joined before authority release. Actual cleanup/metadata errors leave conservative holds.
Normal exclusive-owner startup removes old Go-transfer rows only after previous-controller stop
and artifact-store scratch recovery; permanent output intents are not cleared into invented data.
The same lifetime governs positive never-started/failed-Start controller-child cleanup. There is
no retry queue, watchdog, owner override or new cleanup command.

## Controller efficiency acceptance

`just test-controller '^TestController(RepresentativeMetadataHasNoPayloadOpens|MetadataResponsiveDuringTransferValidationAndScan)$'`
runs the uncached R9 workload and prints its measurements. It uses 128 independently native-validated
small results with one shared, boundary-verified 16-MiB preparation artifact, not 128 large outputs.
After positive successful/failed open controls, ordinary status, cached candidate/final acknowledgments,
idle validation, fresh empty polls and normal controller reopen/recovery must make zero canonical
payload-open attempts and must not repeat validation. The per-store test observer is installed before
metadata recovery; constructor directory/scratch enumeration is not a payload-open measurement.

The separate responsiveness case holds an admitted transfer and a real native validator outside SQL.
While both remain held, status, drain/control-status and a candidate replay must complete under the
existing two-second test context while 257 bounded polls pass 256 resource-ineligible packages and
reach eligible work. The native child retains its original five-second timeout. Measurements include
launch gates; the test bound is not a production latency SLO. Legitimate payload I/O in this phase is
not included in the metadata-only zero-open phase. All owned operations join before root closure.
These supplied-synthetic local checks do not establish arbitrary workload throughput, physical-host
or LAN performance, hard resource limits or Kaggle scheduling capacity.

## Connected local slice (S2)

The implemented entrypoints are `dist/local/hermes-controller`, `dist/local/hermes-agent` and
`dist/local/hermes`, alongside the synthetic application/validator binaries. This is an engineering
slice for the configured **synthetic-local leaf-process profile**, not a qualified host service or
arbitrary application-process containment backend. S2 correctness and engineering reviews, including focused re-reviews of corrections, passed within
this scope. The plan owns subsequent slice gates and implementation status.

### Configuration and transport

- Controller flags: `--root`, `--listen` (default `127.0.0.1:8443`), `--ca`, `--cert`, `--key`,
  `--workers` (comma-separated authorized worker identities), `--validator` (absolute executable path),
  `--runtime-id`, `--validator-id` and `--profile-id` (application identities and the approved policy
  profile). Their defaults remain `synthetic-v1`, `synthetic-v1` and `synthetic-local`.
  Repeat `--validator-arg` for literal ordered arguments placed before Hermes's manifest/root/unit
  arguments; there is no shell evaluation. Use `--validator-arg=-B` for a leading dash. For the
  Python example, choose the persistent Python executable with `--validator`, then pass `-B` and
  the absolute `agent_validator.py` path as separate validator arguments. Empty application
  identities fail through normal controller configuration validation before root creation.
- Agent flags: `--root`, `--worker`, `--host-id` (defaults to worker), `--session`,
  `--runtime` (absolute executable path), `--url`, `--ca`, `--cert`, `--key`, plus repeatable
  literal ordered `--runtime-arg`. Use `--runtime-arg=-B` for a leading dash; there is no shell
  evaluation. `--runtime-id` defaults to `synthetic-v1`; `--profile-id` defaults to `synthetic-local`.
  The IDs must match the submitted application and independently approved resource policy;
  executable argv remains local deployment configuration. `--max-artifact-bytes` defaults to
  1 MiB and must be positive and below MaxInt64, like finite execution. A larger artifact limit
  does not enlarge any spool reservation or resource allowance. Worker and execution-session
  identities persist in its spool; do not mint replacements to bypass unfinished ownership.
- CLI: `hermes [--url ... --ca ... --cert ... --key ...] artifact-put <file>`,
  `submit <manifest>`, `status <run>`, `managed-status <managed-owner-id>`, `control <json>`,
  `control-status <run:id|worker:id>`, or `lost-spool <json>`. Put flags before the subcommand. A submitted manifest is
  `contracts.Submission`, not the application fixture manifest. Retain its request ID and repeat
  exactly the same submission to recover a lost response.
- Transport requires TLS 1.3 and CA-verified mutual certificates. Provisioned certificate common
  names are `operator` and `worker:<configured-worker-ID>`; the server certificate must match the
  configured URL. No plaintext mode or remote shell exists. Test certificates are created in private
  test directories; production credential provisioning/rotation and service permissions are not yet
  qualified. Keep this slice on the local synthetic endpoint.
- The entrypoints configure runtime/validator revision `synthetic-v1`, profile `synthetic-local`,
  an explicit worker allowlist and a default1-MiB artifact limit (controller-configurable).
  Future ordinary connected native work has no implicit framework execution expiry; original
  explicitly bounded work retains its original clocks. Synthetic resource defaults are not
  approved production workload budgets.

### Future native assignment lifetimes

**The normal connected native path supplies no implicit assignment/execution expiry.** Future native
assignments omit all three keys `stop_new_units_at`, `terminate_at`, `handoff_deadline`; there is no
synthetic5/6/7-minute fallback, `now+0`, arbitrary long horizon, replacement watchdog or customer mode
flag. The temporary `--native-stop-after`, `--native-terminate-after`, `--native-handoff-after` knobs
were removed rather than used as a workaround. Do not pass them or invent budgets to replace the
operator's actual control policy.

Structural omission is not permission. Before starting omitted native work, the SDK synchronously
uses existing authenticated `/v1/reconcile` with the original assignment/session/digest. Only the
controller's original omitted-clock **non-finite** assignment plus its matching approved native
host/worker/session registration yields `native_clock_omission:true`. The exact digest is persisted
as `native_clock_assignment_digest` in the existing journal. Actual registered native admission,
original issued budget/profile/allocation, worker/session/runtime/host and spool must also match
at execution/grant. A missing/false reply from an older controller, a stale digest, budgetless work
or a finite/Kaggle receive-crash prefix fails closed. Client presence or zero timestamps alone
supply no authority; the fixed-Kaggle approval is not native permission.

Native execution then uses the caller's lifetime, ordinary explicit worker/run drain, owned
signals/Wait, real resource/storage failure and unchanged scientific per-product/primary guards.
Input/preparation/grants/supervision/exit observation acquire no assignment-relative timer. Independent
HTTP/metadata bounds, the validator's5s limit and the existing short failed-enforcement observation
remain operation-specific, not workload-expiry substitutes. In particular, an operator's scheduled
drain must actually be delivered: there is no invented fallback expiry if the controller/control
path is unavailable. Missing exit proof still retains uncertainty and blocks new starts.

Use the **otherwise unchanged normal controller and agent commands**, with no new clock flag. An
explicitly authorized same-root controller/agent upgrade is needed for the native attestation;
old controller replies cannot authorize the new SDK. Old bounded native manifests, digests,
receipts/replay and controls keep their exact nonzero clocks, even when expired. An explicit bounded
library caller can still supply a complete positive ordered Config triplet; partial/invalid triples
are rejected. Registered native `FiniteExportRequest` remains explicitly bounded and keeps its
selected request clocks when library Config is omitted. Fixed-Kaggle forms/approvals remain separate.
No historical execution is renewed, no retry/resource budget changes, and no scientific payload or
producer/validator argv changes are implied. The application envelope remains
`{schema_version,assignment,units}` with absent keys, not null/year1/sentinel clocks. Trusted original
`assignment.json` accompanies validation as before; application guards must handle coherent omission
without weakening their independent scientific rules.

### Ownership, bytes and acceptance

`internal/contracts/connected.go` owns the shared submission, poll/work, receipt, candidate/final
report, acknowledgment and aggregate status wire records. The complete package is carried with its
assignment; the agent checks its digest and assigned unit definitions before journal/start.
Inputs and preparation references are authorized for that assignment, downloaded and verified into
the local immutable store, then staged as `inputs/<sha256>` under the application's working directory.
That directory also contains `manifest.json`, `package.json` and private `output/`. Output manifests
and declared files are opened nonblocking and must be regular files before reading; a FIFO cannot
strand the agent outside the application's execution deadline. Idle poll replies must be an explicit
version-1 empty work envelope, not missing/versionless or dangling assignment data.

The controller holds an OS lock on its state root before opening authority. SQLite uses
`modernc.org/sqlite v1.44.3` (exercised SQLite **3.51.2**) with verified WAL, synchronous FULL and
foreign keys enabled. Definitions pin complete unit meaning globally; sealed run membership,
dependencies, unresolved owners and canonical acceptances have relational constraints. Assignment
reservation and request outcome commit before a reply. Empty polls reserve nothing and do not
create durable request rows; a later retry of that ID may reserve newly available work. Once a
reservation commits, reusing its request ID with a different body fails. A fresh poll cannot replay
an unresolved assignment after spool loss.

The agent journals receipt and process-start intent before execution, journals each unit grant,
and durably spools result bytes/manifests before acknowledging local publication to the application.
Receipt and result delivery retry independently of already-issued local grant progress. Controller
raw-publication acknowledgment follows durable blob registration and candidate commit, not domain
acceptance. The current agent retains even acknowledged local bytes; garbage collection is deferred.
Final execution/result inventory and canonical acceptance are separate.

A single asynchronous validator executes outside database transactions with a five-second process
timeout and 64 KiB stdout/stderr bounds. At most three completed attempts are allowed; operational
failures never become domain rejection. Controller-interrupted validation is requeued without
consuming the completed-attempt budget, including interruption during the third attempt. Exhausted
operational failures remain visible rather than becoming unschedulable pending work. A changed configured runtime/validator revision cannot validate a pending
unit under different meaning. First valid acceptance commits uniquely with dependent readiness;
differing candidates remain visible as conflicts without changing the canonical result. Status reads
aggregate metadata only; execution quiescence does not imply all units have been accepted.

### Evidence and current limits

The controller tests use a real loopback mTLS listener, a CLI subprocess, an independent agent loop,
and real synthetic application/validator processes. They exercise two prepared-once independent
units followed by a dependent package, input/preparation staging, delivery outages, lost replies,
identity/role/malformed-input checks, canonical acceptance and metadata-only status. Test-only
subprocess fault seams exit immediately before/after actual assignment, candidate and acceptance
commits; recovery checks rollback/persistence and atomic dependent readiness. A separate production
controller-binary kill test establishes post-acknowledgment persistence. None is power-loss or
service/host deployment certification.

Aggregate run status also reports uncertain/exhausted/data-loss/waiting-retained-validation counts.
Readiness uses indexed package metadata. Aggregate admission enforces approved logical reservations
with fresh native-capacity checks; this is not a hard CPU/RAM quota or generic descendant containment.
Registered native-Darwin finite exchange is implemented and reviewed; see [finite exchange](#registered-host-finite-exchange-s6) for its local approval, ownership and evidence limits. The separate [fixed-profile CPU planning](#fixed-profile-kaggle-cpu-planning) and
[opt-in managed service](#opt-in-cpu-service-activation) have a bounded ordinary-Python Kaggle
qualification; that does not enlarge this native slice's platform guarantees. The
[local fake managed-session library](#local-fake-managed-session-library-s7-prerequisite) remains
a separate integration fixture. Workflow continuation is an optional service
configured by an explicit local adapter approval. Ordinary domain rejection is not
retry authorization; resource escalation separately requires qualified same-attempt evidence,
quiescence and retained-result reconciliation. S3's leaf-only controls and
recovery additions are described below; correctness and engineering review gates passed within the
explicit leaf-only scope.

## Leaf execution control and recovery (S3)

Controller and agent are separate production executables. Killing the controller does not kill
issued agent computation; local publication continues through network outages. The supported
execution boundary is still **one synthetic leaf process with no descendants**. A live owned child
handle plus observed exit (`Wait` success or an exit-status error) can establish that leaf's quiescence.
Unknown wait errors do not. No numeric PID/PGID discovery, signaling or process adoption is used on
restart; generic process-tree containment and service deployment remain unqualified.

### Durable drain barrier

`control` consumes `contracts.ControlRequest`: stable request ID, target kind (`run` or `worker`),
target ID, expected current revision, action (`drain` or `resume`) and finite drain termination time.
It commits issuance pause plus affected assignment controls before returning `intent_persisted`.
That response is not a completed drain. Poll `control-status` for persisted revision, pending
barriers, live assignments, uncertainty and drain state. Unknown run/worker targets fail rather than
appearing eligible; a known target with no controls is eligible at revision zero. Resume permits future issuance only; it does
not reverse a drain already applied to issued work. Run and worker barriers survive restarts.

Each agent grant and drain application serialize on the same journal mutex. Drain persists its
revision and last granted unit before acknowledgment; no later grant can cross that boundary.
Already granted work may finish. A leaf monitor requests cooperative termination early enough for
the configured grace and forced termination at the earlier of the original or operator cutoff.
All signals/cancellation use one checked owned-handle path. Signal failure closes the gate, unblocks
local protocol reads and reports the bounded operational cause as enforcement uncertainty, never a
successful final. Exactly one asynchronous wait observes exit; failure/termination cleanup waits at
most 100 ms for that observation, then remains uncertain if actual exit has not been proved. A later
file or signal result alone does not clear uncertainty. The synthetic grace defaults to 100 ms;
original finite deadlines are never extended for delayed control or restart. Clock rollback against
the retained receipt closes starts conservatively.

Execution quiescence, raw-result delivery and final inventory remain distinct. Finals partition the
assignment into completed, interrupted and never-started units. A lost control acknowledgment retries
the same request/revision; stale reconciliation cannot regress recorded grant progress or clear
uncertainty. Unreachable agents and expired deadlines alone do not release ownership.

### Restart and irrecoverable spool loss

A retained marker-free receipt must reconcile before first start. A preparation/unit-start marker
without persisted quiescence remains uncertain after agent restart: retain the journal, publish any
retained candidates and refuse new starts. Do not change the worker/session identity or delete its
journal to bypass this state. Retained quiescent work republishes pending results/final inventory
without replaying accepted computation.

`lost-spool` consumes `contracts.LostSpoolResolution` through authenticated operator access. It is
only for **both** positively established exact-execution termination (or confirmed machine shutdown)
**and** irrecoverable spool loss, bound to the original assignment/worker/session with an evidence kind
and explanation. It is not a duplicate-risk override for uncertain running work. Reconcile all
controller-retained candidates/validation first; then record operational data loss and retry only
missing units within the configured attempt budget (synthetic default two attempts). Retained
acceptances are reused; pending or unresolved operational validation prevents recomputation.
Never demand an impossible final inventory from a confirmed lost disk. Newly applied final reports
for such terminal-resolved assignments are rejected: delayed old inventory must not refund attempts,
overwrite reasons or alter a newer owner's accounting. Previously committed request outcomes remain
idempotent, and late candidates still use ordinary publication/validation.

### Retained-spool native termination recovery

Use this path only for original **connected native** work with a retained spool (bounded, or already
attested omitted-clock native work), after an
authorized operator has **independently established genuine exact execution termination**, or a
completed machine shutdown covering that execution. A planned reboot, signal request, expired
cutoff, missing PID/name, released lock, zero candidates or zero pending delivery is not that proof.
The command does not discover, signal or stop a process. If proof is unavailable, report the actual
need for an intervention; do not invent it to enable admission. Never use `lost-spool` while the
spool is retained or delete/rebind a journal/root/session to bypass uncertainty.

This interface requires compatible updated controller **and agent** binaries from the normal
`dist/local/` build. The controller extension accepts the optional original-bound confirmation on
ordinary `/v1/reconcile`; older proofless reports retain their existing sticky-uncertainty behavior.
An older controller rejects this new request; upgrade/restart it only under its separate lifecycle
authority. No Kaggle job/notebook/agent-payload update is needed for this native recovery. The
application producer/stdin/stdout and bounded native assignment contracts remain unchanged.

1. Keep agent starts disabled/stopped and preserve its **original root and identity**. Obtain real
   termination evidence first. Following a separately authorized completed host reboot, inspect
   **postboot**, not using an old raw-journal hash:

```sh
dist/local/hermes-agent check-quiescence --root "$ORIGINAL_AGENT_ROOT"
```

The command is read-only under the existing host lock and returns nonzero while uncertain; retain
its stdout even then. It now enumerates **all** indexed owners (maximum64), not only the first
uncertain owner. Top-level fields are `schema_version`, `worker_id`, `session_id`, `state`, optional
`reason`, `pending_delivery`, and `assignments`. Each assignment has `assignment_id`,
`assignment_digest`, raw-byte `journal_digest`, `process_started`, `quiescent`, `uncertain`,
`started`, `candidates`, `delivered`, `final_sent`, `state`, optional `reason`. No work/spec/candidate
payload is opened or emitted. `pending_delivery` counts undelivered recorded candidates **plus one
outstanding FINAL ACK per unfinished journal**, including uncertain journals; it is neither an exit
proof nor a count of lost results. Invalid metadata remains a blocker, not a partial proof.

2. Prepare one strict confirmation JSON file per original owner. All uppercase values below are
   placeholders copied from the postboot/current inspection; they are not guessed bindings:

```json
{
  "schema_version": 1,
  "request_id": "stable-approved-original-owner-recovery",
  "worker_id": "ORIGINAL_INSPECTED_WORKER",
  "session_id": "ORIGINAL_INSPECTED_SESSION",
  "assignment_id": "ORIGINAL_INSPECTED_ASSIGNMENT",
  "assignment_digest": "EXACT_INSPECTED_64_HEX_ASSIGNMENT_DIGEST",
  "expected_journal_digest": "EXACT_INSPECTED_64_HEX_RAW_JOURNAL_DIGEST",
  "execution_terminated": true,
  "evidence_kind": "operator_confirmed_machine_shutdown",
  "reason": "Truthful completed shutdown/reboot evidence covering this original execution"
}
```

For **one already-computed but unjournaled result**, the same confirmation may additionally contain
both optional fields (otherwise omit both):

```json
{
  "closed_manifest_path": "EXACT_RELATIVE_PATH_WITHIN_ORIGINAL_WORK_OUTPUT",
  "closed_candidate_digest": "EXACT_CANONICAL_CANDIDATE_METADATA_DIGEST"
}
```

These fields are part of the full confirmation above, not a second request or a new command.
The digest is `contracts.Digest` of the decoded `contracts.Candidate`, **not** a raw manifest-file
hash. Select the exact known original closed manifest; never scan outputs or synthesize a result.
The selected unit must be the single next already-started/unrecorded original grant, with matching
assignment/attempt/spec. The original allocation must already be admitted and still held by the
controller. Symlink/hardlink aliases, nonregular/outside-root paths, altered metadata or failed
artifact length/digest checks reject recovery. Original recorded candidates and all rights remain
unchanged. Selection does not itself establish termination or authorize stopping the live SDK.

The selection is durably consumed with the termination proof before ingestion. On every unfinished
ingestion attempt/replay, the command first reconciles that original pending-delivery owner and
reads its current own-host `HostBudget` through worker-mTLS
`GET /v1/worker-budget?session=ORIGINAL_SESSION&assignment=ORIGINAL_ASSIGNMENT`.
The read requires the exact persisted native worker/session/host and matching still-held original
reservation; operator/foreign/stale/finite/terminal requests cannot use it. It derives the current
host/policy, accepts no host/worker/revision selector, and performs no registration, poll, admission
or authority write. Older controllers without this route cannot perform selected-result ingestion.
There is no operator-supplied budget or storage exception. Storage-only prewrite checks count every
indexed owner/retained byte and pending/future reservation, enforce the unchanged original owner
quota plus coherent original/current host-spool bounds and actual total/free disk, then reuse
ordinary collection/publication before delivery/FINAL. CPU/RAM execution is not readmitted.

If interrupted after consuming selection but before candidate persistence, replay the **same full
confirmation**, including the path/digest, to finish ingestion before FINAL. Ordinary agent restart
fails closed on an unfinished selected result; it cannot finalize that unit as interrupted. Once the
matching candidate is durably recorded, replay needs no source reopening or ingestion, only normal
delivery/FINAL/archive. Do not use the legacy delivery-only form to discard an unrecorded result.

Allowed evidence kinds are `operator_exact_execution_terminated` and
`operator_confirmed_machine_shutdown`; both require actual positive external evidence and the
explicit true assertion. `reason` is required human text of at most4096 bytes. A regular non-symlink
request file must contain one strict JSON object, at most1MiB; unknown force, renewal or spool-loss
fields are rejected. Preserve the request file and ID unchanged for that owner.

3. Against the compatible existing controller, use the **original worker mTLS credentials** and
   original approved artifact-size bound. Flags belong after this agent subcommand:

```sh
dist/local/hermes-agent recover-terminated --root "$ORIGINAL_AGENT_ROOT" \
  --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$ORIGINAL_WORKER_CERT_PEM" --key "$ORIGINAL_WORKER_KEY_PEM" \
  --max-artifact-bytes "$ORIGINAL_ARTIFACT_LIMIT_BYTES" "$CONFIRMATION_JSON"
```

The existing root, lock, modern inventory, initialized supported spool index, all indexed journal
bindings and selected retained candidate metadata are checked. Missing/corrupt/legacy/finite or
unattested omitted state, stale hash, conflicting proof, wrong identity or active host fails closed. There
is no root/store initialization, ledger migration/bootstrap, abandoned-ingress cleanup, runtime
launch, poll, registration, resource admission or resume. Only that owner's journal gets the durable
confirmation, closed gate and externally confirmed quiescence. Original Work/clocks/grants/candidate
and delivery prefixes remain intact. Candidate payloads are opened solely for ordinary selected
retained-result delivery, or for the explicit closed-manifest ingestion described above.

The command first resolves that owner's controller uncertainty with its exact confirmation, then
uses ordinary receipt/candidate publication, independent validation, FINAL partition/ACK and whole
journal/work-directory archive. Confirmation itself releases nothing and creates no terminal or
data-loss evidence. Only ordinary never-started reservations refund; started units remain charged.
Accepted results are not reset/replayed. The command never computes old work or extends old bounds.

The JSON receipt has `schema_version`, `request_id`, `worker_id`, `session_id`, `assignment_id`,
`assignment_digest`, `evidence_kind`, `final_acknowledged`, `archived`, `candidates`, `delivered`,
`completed`, `interrupted`, `never_started`. Counts describe worker/FINAL inventory, **not scientific
acceptance**. On an error after durable confirmation it emits its truthful partial receipt and exits
nonzero. Default administrative timeout is1m; optional positive `--timeout DURATION` bounds this
recovery/delivery command, not the historical execution. Interrupt/timeout preserves progress.

Exact same-file replay resumes the consumed proof/delivery/FINAL/archive even after progress changes
the raw journal hash; a changed ID/body cannot replace that proof. Lost FINAL ACK or interrupted
archive is recoverable without another execution or duplicate refund. An already acknowledged
archived owner replays without network effects. Do not regenerate a different confirmation to
circumvent an error.

4. Repeat independently for every original uncertain owner. One success is not proof for a sibling.
   Re-inspect the root after all intended recoveries; remaining uncertainty still prevents normal
   admission. The controller's normal `control-status`/unit-status remain the operational views;
   recovery does not resume paused issuance. Only the operational owner may then start the normal
   agent with the same root/session/runtime and qualified future-native control-only execution,
   explicitly resume control, and enforce the separately approved drain/cutoff. No deployment,
   restart, registration bypass, new resources or new scientific work is authorized by this example.

### Current evidence boundary

Local synthetic tests exercise separate production controller/agent processes during controller
SIGKILL and restart, surviving issued computation without accepted-prefix replay, two logical-worker
drain/run barriers, persisted pause, grant/drain races, sync failure, finite leaf cutoffs including a
SIGTERM-ignoring leaf, uncertain agent-process restart with retained candidate publication, offline
stop-new-unit expiry, late old-candidate acceptance while retry ownership remains live, and
terminal-proven missing-only recovery. Two roots on one test host model separate logical workers;
they do not qualify multiple agents on a physical host or aggregate admission. Full S3 checks and
independent correctness/engineering re-reviews passed within this scope; subsequent slice gates
remain tracked in the plan. These tests certify neither arbitrary descendants
nor launchd/service-account behavior.

## Host admission and resource observations (S4)

The reviewed host-manager migration uses one agent root lock, stable worker/session identity and
shared immutable blob store for a bounded set of assignment-local runners. Each assignment retains
its own journal, start/control gate, deadlines, process handle and delivery inventory. Two synthetic
package processes have been exercised concurrently under that one host authority. Aggregate admission
and retained-byte accounting have passed scoped reviews and supplied-input native-Darwin leaf tests;
this does not qualify real multi-host/service behavior, hard quotas or arbitrary descendants.

`platform.ObserveResources(path)` supplies resource facts, not execution qualification. Darwin uses
available processor count, `hw.memsize`, and filesystem total **and separately available** bytes.
Linux can report `linux_cgroup_v2` only for a narrowly supported, fully visible unified hierarchy:
actual cgroup2 filesystem/controller facts and root-only interface distinctions must establish the
real hierarchy root; a namespace path of `/` alone is insufficient. The observer reads all visible
ancestors, intersects CPU quota/cpuset/affinity constraints, and requires a finite memory ceiling
below the real root, capped by physical RAM. Unsupported v1/hybrid/subtree/hidden or ambiguous
hierarchies, threaded groups, changed observations, missing/malformed/permission-denied facts and
arithmetic overflow return unknown/zero capacities with an error. Physical RAM is never a fallback
for an unknown container limit. Hard tree-memory enforcement remains unknown.

A zero available-byte value means a full filesystem, not permission to substitute total capacity.
Facts can restrict but never enlarge approved budgets or qualify an execution backend. Controller
startup remains explicitly Darwin-only; connected registration rejects `linux_cgroup_v2`, and registered-host finite
execution/export retain their Darwin qualification gates. Supplied native parser fixtures and the
compile-only Linux check above are not actual Linux/container execution, containment or quota evidence.

`platform.NativeThreadEnvironment(cpuMilli)` derives Go and common OpenMP/BLAS thread hints from
the ceiling of a positive approved CPU allocation, without inheriting the caller's environment.
Callers must admit the allocation against actual capacity and explicitly construct the remaining
execution environment. These cooperative hints are not OS CPU quotas, universal library enforcement
or descendant containment; coupled caller/native qualification remains part of the S4 gate.

`active.json` holds the bounded active receipt/admission inventory and one durable pending poll.
Assignment journals/work directories live under `active/<assignment-hash>/`; acknowledged terminal
archives live under `completed/<assignment-hash>/`; `blobs/` is shared. A final acknowledgment is
persisted before archival and active-index removal. Recovery loads only indexed active metadata,
with exact-ID lookup for an interrupted archive move, not historical result payloads. Missing,
unindexed or mismatched active records block starts. Ambiguous mixed legacy/active metadata also
blocks inspection/recovery; migration accepts only the exact single indexed legacy receipt and an
absent/empty target directory, never guessed lifecycle facts.

Poll requests carry retained assignment identities/digests. All unresolved work must be represented
and reconciled before another assignment can be issued; extra entries are allowed only for exact
known terminal assignments, accommodating final-acknowledgment races. The pending request/body is
durable before sending, and an empty read-only response reuses that ID rather than fsyncing a new
idle request each poll. Missing old journals never become permission to recover execution rights
from a controller response alone.

Persisted journals are private metadata bounded at **16 MiB**, separately from the 1 MiB wire bound.
Both serialization before replacement and recovery decoding enforce the same limit. Start,
quiescence, uncertainty and final-acknowledgment facts require explicit non-null booleans. Candidate
append and journal commit share delivery's mutex; a failed save rolls back unpublished candidate
visibility and closes grants. The application receives no local-publication acknowledgment for a
candidate whose durable record cannot be recovered.

`hermes-agent check-quiescence --root <absolute-path>` needs no TLS or runtime arguments. It reads
under the existing exclusive host lock and emits version-1 JSON: `quiescent`, `uncertain` or `busy`,
with bounded reasons/assignment details and pending-delivery count. Only `quiescent` exits zero.
It creates no files, contacts no controller and signals no process. A missing/incomplete/ambiguous
root is uncertain, not an idle root to initialize. Proven leaf exit may coexist with unpublished
results; those bytes and identity/recovery metadata must be preserved. The lock is released before
return, so lifecycle callers must first disable/unregister managed starts and exclude concurrent
manual starts. The inspector does not clear intact uncertain execution or authorize reassignment.

The retained-byte/cache index in private `spool.sqlite` is separate local bookkeeping, not a second
controller authority. Its cached totals/revision and indexed owner rows keep ordinary snapshots free
of historical filesystem/payload scans. A one-time bootstrap uses confined regular-file metadata;
root service/index files belong to the explicit baseline, while similarly named assignment files
still count. Actual archive rename preserves stable keys, but simultaneous active/completed copies
are an accounting error that blocks admission, not an excuse to merge their bytes. The host must
track all retained worktree/debris before releasing an allocation and must not use stale totals after
tracking errors.

Blob publication reserves a durable declared-byte intent before streaming, without holding SQL or
host/admission locks across hashing. On host-budget revision, spool admission checks the original
issued spool ceiling with original controller-spool overhead separately from the current same-host
approved spool ceiling with conservative original/current overhead. It never combines an older
ceiling with newer overhead, nor chooses the maximum approved ceiling. A lower current storage
ceiling can block a new write. Original per-assignment quotas, identities, allocations and CPU/RAM
rights do not increase; retained/pending bytes and actual total/free-disk checks still apply. Cache verification becomes true only after successful durable
artifact publication and index commit; incoming bytes are still verified on publication. Failed
ambiguous intents remain charged, and retained files remain charged after raw acknowledgment. This
is bounded admission accounting, not a hard filesystem quota or a garbage collector.

## Registered-host finite exchange (S6)

**Scope:** this implementation has passed scoped correctness and assembled engineering review plus local synthetic checks. The usage below is not a record of a dispatched workload, a native service trial, a fresh numerical multi-stage demonstration or a cloud-ready deployment. The registered-host mode requires native Darwin observations and matching `darwin/amd64` `v1` or `darwin/arm64` `v8.0` runtime identity. Linux/unknown effective capacity fails closed; a compiled Linux binary or a notebook label is not qualification. Managed Kaggle lifecycle/rollover is not supplied by this slice.

Local synthetic real-mTLS SDK/controller tests exercise registered native-Darwin owned-leaf RAW/FINAL exchange. That combined exercise deliberately runs no domain validator: it is not evidence of scientific acceptance, a numerical workflow, target-service behavior, provider cold start or hard resource quotas.

### Upfront runtime approval and artifact ingress

Controller `--finite-runtime-config <local-file>` consumes bounded strict JSON:

```json
{"schema_version":1,"approved_runtimes":[]}
```

The empty array explicitly disables future exports. Each nonempty entry is the existing `contracts.FiniteRuntimeRef`: `runtime`, `goos`, `goarch`, `isa_baseline`, `executable` (`Artifact`) and optional `support` (`[]Artifact`). There are at most 64 entries. `ConfigureFiniteRuntimes` is the sole descriptor validator: exact runtime contract, permitted target/ISA, unique compatible binding, and executable/support digest **and size already present in the controller's verified artifact catalog**. The file cannot supply argv, upload source files or approve remote execution through an export request. This reuses existing artifacts, not a second binary registry. Approval is local deployment configuration, not per-job forwarding or an approval endpoint.

A new controller instance with no file does **not** restore its predecessor's export permission. Existing sealed bundles, import and status remain usable. The configuration is applied once after opening controller metadata and before serving HTTP; there is no live reload. To bootstrap missing runtime bytes, start without finite approval, publish them through the existing operator `artifact-put`, then restart with the explicit catalog references. No automatic upload or approval occurs.

Controller `--max-artifact-bytes` defaults to **1 MiB**. A real compiled Go runtime can exceed this: choose an explicit positive limit, at most `MaxInt64-1`, and independently sufficient approved transfer/host storage reservations before publication. The option does not increase those budgets or change the default. The finite agent has the matching per-artifact option/default; its local cache/staging allocations must also fit. Increasing the byte limit alone is not capacity approval.

The agent's `--approved-runtimes` file is a bounded strict JSON **array** of local `agent.FiniteRuntimeBinding` records: an exact `FiniteRuntimeRef` under `reference`, independently approved absolute executable `argv`, and optional `support_paths` mapping declared support digests to absolute locally provisioned paths. Each declared support artifact needs its matching local path; a self-contained Go runtime declares none. This is distinct from the controller's versioned `approved_runtimes` envelope. The bundle supplies references, never arbitrary argv or paths. Deployment executable/support bytes, target/ISA, sizes and digests must match; interpretation/calculation meaning remains application-owned.

### Registered native CLI sequence

The following is **source usage**, not a record of commands run or a self-provisioning demo. Supply existing synthetic graph/request files, verified runtime/support files, approved host/resource policy and mTLS credentials. Use independently provisioned worker/session/host identities matching that policy; never derive replacement identities from a received bundle. In this example the supplied export request's bundle ID is `synthetic-bundle`. Paths are illustrative absolute private paths. The explicit 32-MiB artifact limit is an example, not a default or a reservation: choose it from actual verified artifact sizes and separately sufficient approved capacity.

1. Register the actual native host under its root lock. Registration refreshes retained-byte totals and observed capacity and performs the real authenticated registration mutation; it never polls or executes work. New sealing requires the latest actual registration/total pointer and no unresolved prior owned work. A stale snapshot requires real re-registration, not a fake inventory, synthetic receipt or a guessed TTL.
2. Supply upfront controller-local runtime approval before export. If the catalog is not yet populated, use the existing operator `artifact-put` against a controller started without finite approval, then restart with `--finite-runtime-config` after all referenced bytes are durable. Publication alone does not approve runtime descriptors; refresh real host registration if its snapshot has become stale. Skip this bootstrap when the catalog/configuration already exists.
3. Export the request into its dedicated transfer directory, execute only the sealed bundle with fixed `RunFinite`, import available output incrementally, then apply the genuine controller acknowledgment to that same host root. The commands below show the registered exchange; catalog/configuration bootstrap is a separate deployment preparation step.

```sh
dist/local/hermes-agent register --root /absolute/synthetic-host-state \
  --worker synthetic-local --session finite-session --host-id synthetic-host \
  --url https://localhost:8443 --ca /absolute/tls/ca.pem \
  --cert /absolute/tls/worker-cert.pem --key /absolute/tls/worker-key.pem \
  --max-artifact-bytes 33554432

dist/local/hermes --url https://localhost:8443 --ca /absolute/tls/ca.pem \
  --cert /absolute/tls/operator-cert.pem --key /absolute/tls/operator-key.pem \
  finite-export /absolute/synthetic/export-request.json /absolute/synthetic-transfer/input

dist/local/hermes-agent finite-run --root /absolute/synthetic-host-state \
  --bundle /absolute/synthetic-transfer/input \
  --worker synthetic-local --session finite-session --host-id synthetic-host \
  --approved-runtimes /absolute/synthetic/agent-runtimes.json \
  --max-artifact-bytes 33554432

dist/local/hermes --url https://localhost:8443 --ca /absolute/tls/ca.pem \
  --cert /absolute/tls/operator-cert.pem --key /absolute/tls/operator-key.pem \
  finite-import /absolute/synthetic-host-state/exchange/synthetic-bundle

dist/local/hermes-agent finite-ack --root /absolute/synthetic-host-state \
  --ack /absolute/synthetic-host-state/exchange/synthetic-bundle/ack.json
```

All global operator mTLS flags precede its subcommand. Agent finite subcommands accept named flags only: `register` uses TLS solely for real registration; `finite-run` has no connected client/TLS/network dependency; `finite-ack` consumes only root and genuine acknowledgment metadata. `--host-id` defaults to the supplied worker identity; `--max-concurrent` defaults to 64 and cannot expand approved capacity. No synthetic-backend override is needed or implied. A nonzero execution/import result is not a license to repeat computation: preserve journals, partial output and the importer's durable acknowledgment, then reconcile what actually committed.

### Sealed exchange and incremental acknowledgment

`contracts.FiniteExportRequest` contains schema version 1, stable `request_id`, safe `bundle_id`, registered `worker_id`/`session_id`/`host_id`, bounded `member_limit` (1–64), and absolute `stop_new_units_at`, `terminate_at`, `handoff_deadline`. It contains no runtime/argv choice. Before any destination writes, the client checks the returned bundle/worker/session/host identity, member limit and original deadline bounds against the request. Export reserves original assignments before returning a `FiniteBundleEnvelope`; repeating the same request recovers the same authority rather than issuing a second execution. A bundle is single-use under its provisioned execution identity, not permission to copy and run it twice.

The input directory contains `bundle.json` (the sealed envelope) and `blobs/<sha256>`. Operator `finite-export ... DESTINATION` is local **input/transport staging**, possibly on a different CLI host; it is not SDK-managed output. The controller does not charge that directory to its host budget, and the CLI supplies no local filesystem quota/admission guarantee. The destination must be a dedicated, exclusively owned operator transport cache: no concurrent publishers or manual/foreign replacement while the CLI uses it. The existing artifact-store open may clean only its reserved unacknowledged ingress scratch under that exclusive ownership; an arbitrary mixed-use directory is not safe. The bounded metadata inventory and regular artifact files are verified; files are made complete atomically and the manifest is written last. A reused destination must contain that same sealed bundle and verified bytes, not an unrelated export or silently overwritten foreign bytes. A copy/ENOSPC failure must retry the **same sealed bundle and request IDs**; it never releases its owners or authorizes a duplicate export. Preserve original deadlines through retry and transfer; delayed receipt never grants fresh time.

By default the agent's private output is `<hostRoot>/exchange/<bundle_id>/`, distinct from its provisioned input directory. The fixed-profile-only bound compact publication root described below is an explicit exception; registered native-Darwin defaults are unchanged. It contains `bundle.json`, incremental `candidates/<candidateDigest>.json` (`CandidateReport`), referenced `blobs/<sha256>` and, when available, `finals/<assignmentDigest>.json` (`FiniteFinalInventory`). There is no all-or-nothing global completion marker. Import may retain already published candidates while another member, transfer or final inventory remains incomplete.

The operator importer uploads result bytes through the finite-specific bound ingress `PUT /v1/finite/artifacts/<sha256>?bundle=<bundleDigest>&member=<assignmentDigest>&assignment=<originalAssignmentID>`. The server validates durable sealed membership before delegating ordinary artifact publication, retaining the original assignment output credit and approved transport minimum. This is not a generic operator artifact-PUT assignment-credit override; ordinary `artifact-put` behavior is unchanged.

The operator importer durably updates output `ack.json` after each successful publication or recovered controller acknowledgment. This is `FiniteImportAck`: schema version, bundle ID/digest and member acknowledgments containing `assignment_digest`, `raw_published`, `reconciliation_revision`, `final_digest`, `resource_stop_acknowledged`. Partial progress is preserved if a later file fails. A raw candidate acknowledgment proves controller publication, **not scientific acceptance or final execution reconciliation**. Final acknowledgment is also not scientific acceptance. Canonical validation/acceptance remains the ordinary controller path.

Apply only a **genuine controller import acknowledgment** to the original host root. Never construct an acknowledgment from local output, an exit code, an empty candidate list, elapsed time or hoped-for acceptance. Only explicitly acknowledged facts advance local delivery/final state; retained bytes remain charged, not garbage-collected by acknowledgment.

### Ownership and current limits

Registration is real, authenticated inventory registration under the provisioned host authority, not a fabricated budget/receipt or a cold-start exception. A fresh total inventory mutation must reflect retained bytes before export decisions; disconnected execution cannot expand operator-approved capacity. Pending connected polls or unresolved unrelated host work must be reconciled rather than hidden by a new root, identity or fake acknowledgment.

`RunFinite` executes one sealed graph with its original issued clock form and no connected client: registered-host work remains bounded; only [qualified fixed-Kaggle work](#fixed-kaggle-execution-clock-forms) may omit execution clocks. There is no live remote refill or drain channel. A retained started execution without positively observed leaf exit remains uncertain and blocks new starts; it may still publish retained candidates. Restart does not replay a completed/accepted prefix. Deadline expiry, missing PID, process-parent death or controller silence is not proof of termination and never releases ownership by itself. Later retry/rollover requires ordinary terminal evidence and retained-result reconciliation, not another run of the copied bundle.

The current SDK accepts a read-only input `--bundle` directory outside the host root, and independently approved absolute executable/support paths may also be external. Those external, operator-provisioned read-only source/deployment files are **outside the SDK spool quota**, under deployment/source-storage responsibility. Exact approved bindings, targets, sizes and digests are still verified, and the operator must protect runtime/support immutability throughout issued work. This is not a whole-machine or external-source quota guarantee. A source already inside the host root remains subject to normal owned-file accounting; copying an external source into SDK-private storage creates a separately charged managed copy. No arbitrary SDK-owned external output location is supported: only the fixed-profile, explicitly bound compact publication root described below is available. Fresh filesystem free-space observations restrict SDK writes, but are not an approved entitlement or accounting reservation for external directories.

Every SDK-created/retained cache, staging, work, blob and exchange copy/intent inside the host root—or its fixed-profile bound compact publication root—is charged before writing its bytes, including transient-copy reservations; digest equality is not permission to hide a second physical copy. Output originals and the copies under `exchange/<bundle_id>/` remain charged after acknowledgment. The operator-local input staging directory described above has no CLI quota promise and is not a second SDK output store. Deployment must provide room for source/input bytes as well as the managed copies; an explicit artifact-size option never approves that space by itself. Ordinary recovery/status uses indexed metadata, not a scan or rehash of historical accepted payloads.

## Fixed-profile Kaggle CPU planning

**Reviewed local planning controls:** local configuration and operator planning/materialization
pass scoped correctness and assembled engineering reviews plus real mTLS/CLI retry/restart tests.
These controls plan and copy a finite bundle only. They do not launch a Kaggle job or authorize cloud/API execution.

The separate fixed-profile path uses known upfront CPU capacity, not a newly registered notebook or
live capacity/refill service. `contracts.KaggleCPUProfile` fixes CPU at **4000 milliCPU**; memory,
provisioned storage, target/ISA and maximum session lifetime are explicit upfront configuration,
not values inferred from core count. GPU is deferred. The existing issued `HostBudget` remains the
sole owner of approved limits, baseline and assignment/process bounds; all members share that
budget snapshot, and aggregate reservations must fit both approval and environment capacity.

The local controller-library API is
`ConfigureKaggleCPUPlanning(ctx, profile, policyHostTemplateID, approvedLinuxRuntimeRefs)` followed by
`CreateKaggleCPUSession(ctx, ManagedConfig, KaggleCPUPlanRequest)`. The policy template has no worker
identity: it supplies an upfront approved budget, not an observation or registered machine. Runtime
references must already exist in the verified catalog and match the explicit Linux target. The plan
request is the shared `contracts.KaggleCPUPlanRequest` (the controller keeps a compatibility alias).
Its fields are `schema_version`, `request_id`, `bundle_id`, `member_limit`, and either the complete
legacy `stop_new_units_at`/`terminate_at`/`handoff_deadline` triplet or its complete absence under
[qualified fixed-Kaggle omission](#fixed-kaggle-execution-clock-forms). It cannot choose a profile, runtime,
argv, worker/session/host identity, policy or managed capacity limits. Group worker/session/host identities derive from its
single owner. No registration, poll or receipt is fabricated. Each group is an independent capacity
domain; current configuration does not rewrite an earlier sealed profile, budget or deadline.
The request has no run/workflow filter: planning uses the existing global eligible-work selector.
Accepted work, owned/uncertain work and retained pending candidates are not new remainder. After
valid final reconciliation, positively never-started work may be selected by another explicit
request into a distinct still-available approved slot; interruption does not invent retry policy.
Request replay can recover a committed owner after restart without current new-planning approval,
but cannot renew its original rights. Ordinary finals, raw provider completion and listing EOF do
not release held external slots. The fixed-owner service does not issue future planning requests;
applications/operators may compose these existing APIs without another scheduler or remainder store.

A sealed bundle's optional `kaggle_cpu` snapshot binds profile, owner and original issuance time.
With it, SDK `finite-run` also requires `--approved-kaggle-cpu-profile <file>` containing the exact
independently provisioned profile object, plus the existing independent runtime bindings. This mode
requires Linux; the flag cannot convert a native bundle and is rejected by `register`. Startup uses
lightweight runtime/input/build and obvious CPU-mismatch checks plus actual writable filesystem
space—not a global cgroup proof, resource-reporting handshake or controller approval round trip.
Provisioned capacity is explicit authority, never a `HostObservation`. Existing admission, grants,
issued rights and retained-copy accounting remain shared, including real disk-space checks. A charged
local session-to-bundle/profile/owner binding survives archival and prevents refill with another
batch under the same execution identity. Original issued time bounds never restart at notebook
launch; qualified omission creates no replacement launch-time deadline.

### Fixed-Kaggle execution clock forms

Choose a coherent form for **new work**; do not edit a previously issued plan/profile/bundle to
change its rights. Registered-host `FiniteExportRequest` remains bounded. Ordinary connected native
omission has its own [registered native authority](#future-native-assignment-lifetimes), not the
fixed-Kaggle authority described here.

| Field group | Legacy bounded form | Qualified fixed-Kaggle omission form |
|---|---|---|
| CPU plan / each issued assignment | All `stop_new_units_at`, `terminate_at`, `handoff_deadline`, nonzero and ordered | All three keys absent |
| Approved CPU profile | Positive `max_session_seconds` | Key absent in a new approved profile |
| Standing approval | Ordered positive `stop_after_millis`, `terminate_after_millis`, `handoff_after_millis` | All three keys absent |
| Provider SaveKernel request | Original positive `sessionTimeoutSeconds` | Key absent |

For example, the CPU request's omission form is:

```json
{"schema_version":1,"request_id":"future-request","bundle_id":"future-batch","member_limit":1}
```

This is not execution authority by itself. The configured new profile must also omit its lifetime
and match independent SDK local approval; all members must use the same form. Other capacity,
resource, runtime and artifact approvals remain explicit. The controller's standing template must
use the matching relative-clock form. Explicit `null`, numeric zero, exact zero timestamps,
partial triplets and mixed forms are rejected, including the private service DTO. Old nonzero
canonical JSON/digests, request replay and source pins retain their exact meaning. Old agents
reject the new form: use an updated future SDK, not a patched running notebook or rewritten root.

Omission removes framework clocks, not scientific guards: no derived fetch/stage/grant/execution/
supervisor/handoff expiry or replacement inactivity watchdog is installed. The application
manifest is still `{schema_version,assignment,units}`; its assignment omits the three keys after
Hermes proves exact finite Kaggle bundle/profile/local approval and original journal binding.
No new customer mode flag is supplied. A connected native receiver requires its own original
native attestation and registered admission; it still rejects an unqualified fixed-Kaggle/finite
prefix even when that prefix has `Finite=nil`. Applications must remove their own hidden
assignment-derived deadline/remaining-budget checks for the new form while preserving legacy
behavior and independent scientific limits; the new wire shape alone does not qualify them.

`issued_at` stays original identity metadata. Without an original start cutoff there is no timed
pre-submit-expiry retirement/refund; unknown input/submission effects remain held under existing
reconciliation. Optional standing `dispatch_until` restricts only new seals, not running work.
Ordinary bounded provider/network operations and the validator's five-second limit stay unchanged.
Explicit stop/cancellation and real failures retain owned exit proof or uncertainty; no absent
handoff is turned into a zero deadline or new cleanup timer. Real platform expiry may still lose
an atomic unit/output without SDK finals. There is no unlimited-cloud, checkpoint/resume or
successful-flush guarantee. No already-issued computation rights are extended by an upgrade.
See [trusted validation context](#trusted-validation-assignment-context) for per-candidate original
assignment metadata without changing validator argv or trusting a result-provided clock mode.

### Local upfront configuration

Controller `--kaggle-cpu-planning-config FILE` reads bounded strict version-1 local JSON with:

- `schema_version: 1`;
- `profile`: the explicit `contracts.KaggleCPUProfile` object;
- `policy_host_template_id`: the existing approved, worker-free policy budget template;
- `approved_runtimes`: verified-catalog `FiniteRuntimeRef` records for the approved Linux target;
- `managed`: explicit `max_sessions` and `workers_per_session`, both server-owned upfront limits;
- optional top-level `max_units_per_assignment`: integer **1–64**, bounding units in each **new
  fixed-CPU assignment**; absence preserves the historical 64-unit selector bound. Zero, null,
  fractions and out-of-range values are rejected.

For example, add `"max_units_per_assignment": 1` to this planning envelope before issuing
new finite batches, without changing the frozen service configuration. `member_limit` counts
assignment/process members, **not units**; four members can therefore each receive one unit.
The original package/unit graph remains unchanged and unselected tails stay eligible for other
new assignments. The cap does not affect connected-native packets or registered-native finite
exports, add a deadline/watchdog, or guarantee that an atomic unit fits the provider lifetime.
It is server-local prospective planning approval, not a request/SDK/profile field or a standing
configuration digest component. Tightening it preserves exact old request/ordinal replay and
allows the unchanged standing service's next fresh seal to use the new cap. Existing members
are never split/reissued by changing this field.

Only CPU capacity (4000 milliCPU) is known from the fixed-profile contract. This configuration
has **no inferred memory, storage, process-count or session-lifetime defaults**. The local loader
validates the strict envelope; `ConfigureKaggleCPUPlanning` remains the single semantic
profile/template/catalog/target validator, and `ManagedConfig.Validate` owns the managed-limit
bounds. Requests cannot change this approval. There are no source uploads, runtime argv, remote
configuration endpoint or live reload. The server uses an owned managed-limit snapshot, not a
reference to mutable request/file objects.

Configuration is applied once after opening controller authority and before HTTP serving. To
bootstrap missing runtime artifacts, start without planning configuration, publish the existing
bytes through ordinary `artifact-put` under sufficient explicit artifact/transfer/host budgets,
then restart with the verified catalog references. Publication alone is not runtime approval.
Without the local file, the planning POST returns 503 and a new instance does not restore its
predecessor's planning permission. Existing sealed-bundle GET, finite import/ACK and status remain
usable; old profile/budget/deadline authority is not renewed or discarded.

`HandlerWithApprovals(workflows, cpuPlanning)` explicitly composes the two server-local approvals.
It preserves existing `Handler()` / `HandlerWithWorkflows()` behavior, central mTLS/operator
checks, workflow metadata and joined validator/continuation shutdown. The new flag does not change
`--version` or no-TLS `check-quiescence` fast paths and starts no new cadence, provider loop or launcher.

### Operator plan and manual input transport

The operator-only route is `POST /v1/finite/kaggle-cpu-plan`; the CLI uses its existing operator
mTLS flags before the command. With supplied synthetic request/credential files, source usage is:

```sh
dist/local/hermes --url https://localhost:8443 --ca /absolute/tls/ca.pem \
  --cert /absolute/tls/operator-cert.pem --key /absolute/tls/operator-key.pem \
  kaggle-cpu-plan /absolute/synthetic/kaggle-cpu-request.json /absolute/synthetic-transfer/kaggle-input
```

This invokes the existing fixed-session factory and materializes its sealed `FiniteBundleEnvelope`
through existing verified artifact GET/emission. It performs no registration, inventory report,
provider submission or live refill. The stable request ID is an idempotent planning action, not a
per-notebook capacity approval ritual. One upfront provisioned profile supplies the capacity
contract; the lightweight SDK startup check does not request new controller permission.

Before **any artifact GET or destination write**, the client validates the canonical envelope,
non-null `kaggle_cpu`, exact requested bundle ID and owner-derived worker/session/host identities,
profile/issued-budget/runtime binding, and returned member count no greater than `member_limit`.
Each returned start/termination/handoff bound must be no later than its requested absolute bound;
it need not equal the requested time, but must never extend or rebase it.

`DEST` is the same dedicated, exclusively operator-owned **input transport cache** described in
S6, not SDK-managed output or a quota guarantee. Existing complete blobs are verified and retained;
`bundle.json` is exposed last with atomic no-replace publication. No concurrent publishers,
foreign/manual replacement or arbitrary mixed-use destination is supported. A later GET/copy
failure preserves prior verified copies and the sealed reservation: retry the **same planning
request and identities**, never create substitute work to recover a transfer. Existing
`finite-import`, bound result ingress and genuine `finite-ack` semantics are unchanged.

These planning and SDK source interfaces do not themselves dispatch work. Planned owners remain
partitioned from the local fake provider and cannot be dispatched by its advancement loop. The
separate opt-in CPU service below can advance explicit fixed-owner entries or finite preapproved
planning-request entries, with automatic staging for new plans. It does not provision arbitrary
future owners or establish actual provider qualification.
Scoped contract/pure SDK, native regression, migration/resource and operator import/status tests
over inert Linux artifacts, plus Linux compile-only checks, have passed. Planning HTTP/CLI integration has passed its scoped local gates. Planning/materialization alone
establishes neither execution nor permission for a cloud run; separate managed qualification is
summarized below. General process enforcement and platform/service guarantees remain bounded. The registered native-Darwin S6 path
and fake-provider prerequisite remain separate and unchanged.

### Compact publication and separate bundle metadata

**Explicit source interfaces, with qualification limited to the exercised layout/application:**
in the explicit Kaggle CPU profile mode only, `finite-run --publication-root ABS_DIR` (`FiniteConfig.PublicationRoot`) publishes
directly into one dedicated compact directory. It must already exist, be real and canonical,
physically disjoint from the private SDK root in both directions, and initially empty except for
a recoverable empty guard-only startup prefix. No mirror or arbitrary additional output root is
created. Leaving the flag empty preserves `<hostRoot>/exchange/<bundle_id>/`.

The root directly contains `bundle.json`, `blobs/`, `candidates/`, `finals/`, reserved `pending/`
and the guard `.hermes-publication.lock`; `ack.json` may subsequently be present. There is no
cache/log dump or global completion marker. The zero-size, non-followed regular guard is held
exclusively without truncation. The fixed-session marker binds the canonical root path, root
device/inode and guard device/inode; the guard's ledger row precedes the marker, and the marker
precedes publication payload bytes. Resume must explicitly supply that same bound root and never
recreates a missing guard. Operator serialization excludes concurrent manual rename/replacement;
this is not a cryptographic copied-root or distributed fencing mechanism.

The existing private SQLite ledger charges publication paths in the
`publication/<bundleDigest>/<relative>` domain. Original verified blobs and publication copies
count separately. Before writing, each path reserves the maximum of its old charge, exact actual
bytes and new intent; only durable replacement proves shrinkage. Charges survive ACK and archive.
Existing aggregate/private-filesystem checks and real destination-filesystem free-space checks
both apply. This is one ledger/budget, not a second store, mirror or filesystem quota.

`finite-run --bundle-metadata FILE` (`FiniteConfig.BundleMetadataPath`) is also profile-only.
The default remains `<--bundle>/bundle.json`; `--bundle` continues to select the read-only
`blobs/<digest>` source root. The override changes only the sealed-envelope file. It is read with
bounded strict decoding, nonblocking/no-follow open and same-handle regular-file checking.
Original bundle/profile/runtime/identity/deadline validation still applies: a metadata file adds
no authority. An actual metadata source inside the private or bound publication root is charged;
protected read-only deployment configuration outside both remains deployment-storage responsibility.
There is no input-mount write, payload copying or symlink fallback.

`finite-ack --root PRIVATE --ack FILE` resolves the original bundle and canonical ACK path from
the persisted publication binding; it needs no publication-root flag. Whole-ACK/member validation
precedes new tracking, journal or index mutation. Canonical publication `ack.json` and managed
source copies are charged; read-only sources outside both owned roots are not SDK copies.

Missing/nonregular ledger, a fresh/reinitialized ledger without its bound publication domain or
guard row, a missing/moved/replaced bound root, or a changed named/held guard fails closed while
preserving ownership and charges. Deliberate restoration/replacement of an older **coherent,
populated SQLite backup**, or in-place rollback, is outside the trusted exclusive SQLite
transaction/authority contract. There is no generic rollback detection or inode-forensics claim.

### Pure notebook source and explicit HTTP protocol components

These source/protocol components have a bounded local managed-library composition and the
opt-in finite-entry service below. Source fixtures and correctness/engineering reviews pass;
separate real normal-command evidence is scoped under service activation. Calling a component
or copying these examples grants no cloud-dispatch permission. The pure Go
`GenerateNotebook(StagePlan, TrustedBootstrapSpec)` returns the shared `PreparedSource` through
`CPUInputBinding` and `BindCPUPreparedSource`. The single source stamp/SHA binds the submission
key, exact private input reference, bundle/profile and permitted input-manifest identities.
The **entire rendered UTF-8 source**, including stamp and all JSON/base64 layers, is limited to
1 MiB; over-bound input is unsupported, never silently truncated or uploaded elsewhere.

One nonempty canonical `PublicationPrefix` is derived from the validated SavedWorking/publication
root pair and included in that immutable binding/stamp/full-source SHA. HTTP has no independently
chosen mapping configuration. Under the configured saved-root-relative naming contract, listing
strips **only** that exact prefix plus `/`, ignoring adjacent/outside names; opening accepts logical
finite-relative names and prepends the prefix exactly once. For prefix `blobs`, logical
`blobs/<sha>` correctly maps to raw `blobs/blobs/<sha>`—leading-substring guessing is not used.
Normalized bundle/candidate/final/blob names reach the ordinary collector, including on-demand
final dependencies. Only the exact `.hermes-publication.lock` and
`pending/<64 lowercase SHA256 hex>` paths are skipped as SDK housekeeping without opening them.
A supplied lock length must be zero; an absent length remains unknown, not proof of an empty
file. Retained pending files may contain bounded interrupted bytes. Unknown/log/foreign paths inside
the prefix still fail, preserving prior usable entries/cursor; outside-prefix files are ignored.
Literal compact/nested/`blobs` and housekeeping mappings pass pure/loopback fixtures. Separate
live normal-command qualification exercised one configured compact prefix and the managed HTTP
collector. This does not qualify every mapping/layout.
See the [deployment boundary](deployment.md#kaggle-qualification-boundary).

The source uses explicit approved mounted agent/runtime/support source paths and verifies their
named bytes and sizes. Mounted executable permission is not assumed: the agent and runtime
executables are always deployed upfront to deterministic `exec-<digest>` targets in the existing
`MetadataDirectory`. The agent command and cloned approved runtime argv[0] use those targets;
reference identities, other argv elements and read-only support/input paths remain unchanged.
The approved runtime must support that deployment location; relative-loaded libraries or support
are not inferred relocatable or copied automatically. No caller argv slice is mutated. This is
explicit deployment, not a mode/error-triggered fallback.

That dedicated directory remains outside SDK private/publication roots, input mounts and
SavedWorking. It also contains exactly four bounded metadata files: `sealed-bundle.json`,
`approved-profile.json`, `approved-runtimes.json` and `input-manifest.json`. Their final serialized
bytes **after argv rewriting**, plus every distinct physical executable target, must fit
`DeploymentBudgetBytes`, one explicit **portion of the original sealed baseline spool budget**.
It adds no capacity and does not imply other baseline uses are free. The complete checked sum is
validated before writes; readonly mounted bytes do not pay for new copies. SDK cache/work/output
copies retain their independent reservations.

Deployment streams from held nonblocking `O_NOFOLLOW` regular source descriptors, checks exact
size/SHA, creates exclusive mode-0500 targets and syncs them before execution. Exact original
existing targets may be reused; wrong bytes, size, mode, symlinks, partial targets or foreign
names fail without overwrite, chmod, alternate names or additional pending/mirror copies. Partial
deployment remains within its full allocated portion until positively removed. Support/data files
are not copied without an explicit executable role. All copies and four metadata files must verify
before the agent's build/target/protocol check and the existing `finite-run` **once**, retaining
original bounds and `WorkersPerSession`. Private state stays outside SavedWorking and compact
publication inside it. There is no controller client, registration, refill, network installer,
credential forwarding or cached-output dump. The child environment is allowlisted. One real synthetic
trial exercised the configured writable layout and deployed agent/Go-runtime execution; this is not
general application, layout, mounted-version or enforcement qualification. The ordinary Python example has separate live qualification; arbitrary Python/Perry application
compatibility remains unqualified. The Go agent is the current implementation, not a Kaggle requirement;
the notebook-only alternative remains unresolved and unimplemented (see design §12).

The CPU HTTP submission regression includes the observed Save response pairing
`ref: /code/owner/slug` with its exact canonical Kaggle URL, and exact-version metadata
with CPU `machineShape: None`. Only these exact values supplement the existing legacy
forms; positive version/kernel ID and full source/private/input correlation remain required.
The regression rejects missing/foreign/conflicting identity, URL variations and other shape
strings, and retains an unverified exact candidate across a failed correlation without repushing.

The local config field `metadata_budget_bytes` is replaced by `deployment_budget_bytes`; old or
simultaneous aliases are rejected rather than silently selecting an authority. Existing local
configurations must explicitly rename the field. If the original sealed baseline is insufficient,
new deployment requires a fresh approved plan, not an enlarged allowance on an issued owner.
Existing pinned source remains byte-identical and is never rerendered or retrofitted
with executable deployment; this change cannot renew an issued owner or its allowances.

`NewCPUHTTP(CPUHTTPConfig)` requires an explicit HTTPS origin, client, in-memory authorizer
and source/output bounds. Additional signed-download origins must be explicitly allowlisted. There is no default endpoint, credential
lookup, installed CLI/account discovery or automatic invocation in this constructor; service
activation requires the separate explicit configuration below.
`QualifiedInput` is a typed **upfront local qualification**, not an API readiness observation:
when neither it nor explicit `InputStaging` is configured, readiness stays false with
`ErrAttachmentUnverified`. A configured exact
private reference/profile/bundle/inventory binding may satisfy local readiness; it still proves
neither an atomic provider-ready version nor the notebook's mounted attachment.

The protocol issues one `SaveKernel`, then checks an exact positive returned version/source/key/
profile/input/private CPU correlation. The configured raw-source bound is validated before Save.
The renderer zlib-compresses its opaque embedded configuration before outer base64 encoding;
Python's standard library decodes it before deployment. Each of the four deployment metadata
files is reconstructed byte-for-byte, retaining its existing size/SHA and deployment-budget
checks. The complete stamped script still has the same1MiB bound; compression neither changes
input datasets nor renews sealed identities/deadlines. Retained prepared source is reused as
opaque original bytes, never rerendered merely to adopt this transport representation.
Private exact `GetKernel` correlation has one narrow encoded-envelope allowance: at most checked
`6 * MaxSourceBytes + 1 MiB`, while decoded raw source independently remains at most
`MaxSourceBytes`. Only its source string literal is blanked in the **original JSON** before ordinary
strict decoding, preserving the existing 1-MiB source-free metadata, duplicate/unknown-field,
depth and EOF limits. Other RPC metadata limits are unchanged; this does not enlarge source or
resource budgets. Focused source/JSON-boundary fixtures, scoped review and the corrected combined
controller/provider validation pass; this is not a real-service response guarantee.

Missing optional version or correlation metadata, dropped
inputs, ambiguous responses and rate limiting remain `Unknown`. Unsupported omitted false-valued
or numeric-string metadata also remains unknown; this does not claim those response forms are
impossible. Recovery requires a durable exact `KnownExecution` candidate for versioned
correlation; the managed wrapper below supplies it only from the original owner's retained hint
or verified execution, not a new caller guess. There is no latest lookup, blind repush or provider idempotency-key guarantee. The exact-owned terminal, opt-in narrow capacity-refusal and proven pre-submit-intent expiry policies below concern logical execution accounting, not terminal SDK inventory or whole-environment exit.

Exact-version `ListKernelSessionOutput` supplies the full saved-relative path inventory, not the
basename/size UI listing. `OutputEntry.Size` is optional: nil stays unknown, known zero stays zero,
and any supplied metadata length must match the actual bounded read. The existing metadata cap
and canonical candidate blob digest/size verification still apply; no guessed length, HEAD lookup
or basename join is used. Listing is bounded; usable prefixes survive 429/corrupt later metadata.
Cursor expiry is explicitly recoverable without discarding verified ACK/data, but durable remote
snapshot/token stability is unproven. Even pagination EOF does not assert a complete output
snapshot. Every output open requests a fresh exact-version signed download location; only the
implemented 301/302 handoff and approved HTTPS download origins are accepted. Normal redirects
are denied, and API authorization/cookies are not forwarded to signed downloads. The implemented
301/302 handoff has scoped source/loopback checks plus one separately authorized exact-version
real-provider 302/unsigned-GET canary observation. Streams remain bounded and cancellation
closes/joins them. No provider SHA guarantee or private payload store is assumed; ordinary
ingress still verifies bytes.

Evidence includes pure rendering, local native SDK/fault and HTTPS fixtures, Linux **compile-only**
checks, and the bounded [real filesystem/input/output probes](distributed-execution-discovery.md#16-first-authorized-private-kaggle-environment-probe--november-27).
Those probes do not qualify generated finite execution or a live managed provider. The exact
uploaded agent bytes were verified but lacked executable mode bits and were never started.
One supplied Python/NumPy application has passed live executable deployment and automatic
managed-library submission/collection/validation; recovery also retained original source and
execution. General Linux/application compatibility, mounted-version guarantees, whole-cloud
termination, hard quotas, descendants and installed target services remain unqualified. No
credential discovery or account provisioning is supplied here. The normal-command templates
above and explicit configuration below require operator-provisioned authority and credentials.
The separate fake-provider guarantees below must not be transferred to this protocol.

### Local CPU-managed composition (library only)

`ManagedCPUSetup` is trusted local deployment configuration with the exact callback signature
`func(context.Context, ManagedSession, kaggle.StagePlan, *kaggle.PreparedSource)
(kaggle.CPUHTTPConfig, error)`. `AdvanceKaggleCPUSession(ctx, setup, collect)` performs **one**
existing due CPU-family operation. It installs no cadence, main/CLI path, account discovery,
future-owner provisioning or provider registry. The original owner kind stays `kaggle_cpu4_planned`, preserving
its existing session-cap counting. Only the explicit static planned-owner/`CPUHTTPProtocol` pair
is admitted; the native-Darwin fake-provider entry point and defaults are unchanged.

Before submission, the checked complete source text is published through ordinary artifact ingress
with an empty assignment identity—**no assignment output credit**—and pinned in the existing
verified, charged catalog. `ManagedSession.PreparedSource` is an optional `*contracts.Artifact`
pointing to that raw text (at most 1 MiB), not a second source store or the mutable current setup.
The outer managed lifetime protects preparation/publication and the pin's operation-CAS commit;
publication precedes the provider transfer-slot claim, so one transfer slot cannot self-deadlock.
An orphan after publication but before pinning remains an ordinary charged verified artifact.
The source pin precedes durable `submit_intent`, which precedes `Submit` IO.

Setup receives a read-only **copy** of the original checked pinned `PreparedSource` on recovery;
its source is not regenerated from changed bootstrap paths/configuration. The wrapper overrides
setup's source with the pinned artifact and derives `KnownExecution` only from durable owner
state. Existing source stamp, SHA, profile/input inventory and publication-prefix validation still
apply. Endpoint/client/auth/qualified-input configuration remains trusted and explicit, not a
request-controlled way to change sealed authority.

For explicit automatic input preparation, trusted setup instead returns
`CPUHTTPConfig.InputStaging` with approved `Agent`, `Dataset` and exact HTTPS `UploadOrigins`.
`Dataset` is a `CPUInputDatasetSpec` (owner, slug, title, license name), distinct from the notebook
destination. The agent and original bundle blobs must already be in the approved controller
catalog. `QualifiedInput` and `InputStaging` are mutually exclusive.

The controller replaces staging `Manifest`, `Checkpoint`, `SaveCheckpoint` and `OpenArtifact`
fields with its protected original owner/catalog bindings before constructing the protocol client.
Setup cannot use those fields to choose files or replace persistence. During `ManagedStaging`,
return zero source even if `owner.Input` is already present: an observed identity is not readiness.
Only after the phase becomes `ManagedStaged` may setup render using the observed original input.
Keep the static automatic configuration on later setup results so the wrapper can reject mode,
agent or dataset drift; it derives qualification internally before the normal source-pin path.
Pinned recovery still uses the supplied opaque original source, never a regenerated replacement.

An automatic protocol provider snapshot accepts only one `Stage`; each owned claim builds a fresh
one from protected current state. Ambiguous prior starts and incomplete uploads remain unresolved
without probes/retry/resume. An original create intent after every upload durably completed may
resume exact-namespace read-only readiness inspection even without a create acknowledgment;
that observation never replays or acknowledges the create. See [managed finite sessions](design.md#managed-finite-sessions) for
checkpoint, original-bound and readiness limits. These Go-library fixtures exercise local HTTPS
and restart/fault behavior; the separate scoped live evidence does not establish universal
server or mounted-version guarantees.
The normal command configuration below exposes this mode only when explicitly selected.

`ManagedSession.CandidateExecution` is a separate optional `*kaggle.Ref`: a durable **unverified
exact-version hint**, not `Execution`. An observed positive Save version may be retained even
when later source/privacy/input correlation fails or the outcome remains ambiguous. `Unknown`
still has no verified execution and retains the external slot. A hint's `Private` shape reflects
the requested private execution, **not observed privacy**. It enables only exact-version resolve
against the original pinned source; it is never promoted into observe/collection authority until
normal correlation succeeds. Missing versions remain unknown: no latest discovery, blind repush
or noncreation proof is invented. Only the exact clean decoded capacity refusal and fresh exact-owned terminal correlation described below may settle CPU execution-slot accounting; generic `NotDispatched`/raw terminal claims are rejected.

For this exact static CPU pair, typed `ErrCursorExpired` durably checkpoints an empty cursor before
returning an empty-page error. Ordinary raw/final ACKs and verified blobs are untouched. Restarting
the listing replays bounded metadata and skips already raw-ACKed payloads; the old error result
cannot overwrite the saved reset. Generic empty pages, 429s or unrelated errors are not authority
to discard a verified prefix. This reuses the existing owner cursor and operation token, not a
new per-entry ledger or durable remote snapshot guarantee.

Genuine finite SDK finals can release the corresponding ordinary member ownership/live resource
reservation, while immutable issued history and retained-byte charges remain. They do **not**
release the external notebook session slot. Raw complete/error status and pagination EOF still
supply no whole-environment exit or complete-output proof; even all member-final ACKs cannot
manufacture external terminal evidence. The CPU source/profile planning model is already explicit
upfront authority, not a per-notebook inventory or approval handshake. Attachment guarantees beyond
the exercised case, provider termination and broader execution qualification remain separate
technical boundaries, not permissions granted by calling this compiled library API.

This composition passes local TLS/restart/source-pin/candidate/cursor fixtures, scoped correctness
and assembled engineering review, and repository checks. No actual account/API, notebook source, Python, Linux or Kaggle
job is executed by this documentation or inferred from the source-level integration.

### Opt-in CPU service activation

`--kaggle-cpu-service-config FILE` enables one controller-local entry, selecting either an already
sealed owner or one explicit preapproved planning request. Repeat the same flag for up to **64 files**;
this bounds configuration/runner count, not account quota. Existing-owner mode is independent of
planning configuration. New-plan mode requires the existing explicit planning configuration and
uses only its owned managed-limit snapshot. Neither discovers credentials, generates future
identities/windows nor establishes external-capacity reuse. Existing `input` mode uses already
supplied input; explicit `input_staging` mode can upload original catalog files and create its
specified private dataset. Automatic staging has local HTTPS/restart/fault evidence,
plus a separately authorized end-to-end normal-command qualification of the unchanged Python
example: automatic private input staging, notebook submission/collection and independent native
validation yielded `Accepted=1`, `Quiescent=true`, and the same **347-byte** result with SHA256
`5f62c9e322994438833ba26af487f53eaf5f4823816d27454ad214e79f44193b`.
This establishes that bounded application/path, not universal mounted-version, account-capacity,
process-tree or platform guarantees. Historical evidence belongs in
[distributed-execution-discovery.md](distributed-execution-discovery.md); this guide is not a trial journal.
Successive finite sessions use the explicit standing mode below. Fresh plans must fit actual available approvals; acceptance or logical deletion does not release a held slot. Real-account successive-session turnover is not yet qualified.
An empty flag constructs no CPU client/setup/cadence and reads no CPU configuration, authorization
or CA file. Version and no-TLS inspection fast paths retain their existing behavior.

The file is strict version-1 JSON, at most 1 MiB, read once from a non-followed, nonblocking regular
file through the same opened descriptor. Unknown/duplicate fields and trailing JSON fail. Fields:

- `schema_version: 1` and exactly one of `owner_id` (an existing managed owner), `plan_request` (a `KaggleCPUPlanRequest` with explicit request/bundle identities, member limit and absolute cutoffs), or `standing` (the explicit successive-finite approval below). New-plan/standing mode requires `input_staging`, not a supplied declaration tied to an unselected bundle;
- `interval_millis`: explicit positive, duration-representable service cadence;
- `http`: required `origin` (HTTPS origin only), `owner` and `slug` (the notebook destination),
  `ca_file`, `authorization_file`, positive duration-representable `timeout_millis`,
  `max_source_bytes`, `max_output_bytes` and an explicitly present non-null `internet` boolean.
  Optional `download_origins` adds only explicit signed-download origins. Optional positive `capacity_refusal_cooldown_millis` enables the narrow decoded non-admission policy; zero/omitted disables it for legacy modes. Standing mode requires this explicit positive value. The CPU HTTP constructor validates transport bounds/destination;
- `input`: `ref` (exact private dataset owner/slug/version/private tuple), `bundle_digest`,
  `profile_digest`, `inventory` (existing artifact descriptors). This is the single supplied
  `ProvisionedCPUInput` declaration, checked by the shared `CPUInputBinding` validator;
- alternatively `input_staging`: `dataset` with required `owner`, `slug`, `title`, `license_name`,
  and nonempty `upload_origins` containing explicitly approved exact HTTPS origins. Exactly one
  of `input` and `input_staging` is required. Agent identity comes only from
  `bootstrap.agent_artifact`; there are no JSON manifest/checkpoint/callback, version, privacy or
  credential overrides. Actual dataset creation always requests private input. Upload capability
  requests use no API authorization, cookies or redirects;
- `bootstrap`: `input_root`, `agent_path`, `agent_artifact`, `agent_version`, `runtimes` (existing
  `FiniteRuntimeBinding` objects: `reference`, trusted upfront `argv`, exact `support_paths`),
  `private_root`, `saved_working_root`, `publication_root`, `metadata_directory`,
  `deployment_budget_bytes`, `max_artifact_bytes`. These are the existing `TrustedBootstrapSpec`
  deployment fields, **not** source text or request-selected commands. Renderer input comes from
  the supplied declaration or, after automatic staging readiness, the retained original input and
  sealed plan. `SubmissionKey` comes only from durable owner metadata.

Controller owner identity (explicit `owner_id` or derived from `plan_request`), notebook
`http.owner`/`http.slug`, and dataset `input.ref.owner` are distinct
identities; automatic dataset identity instead comes from `input_staging.dataset`. None is inferred
from another or from credentials. Supplied mode requires prequalified exact private input. Automatic
mode requires the original approved agent and bundle artifacts in the controller catalog; their
bytes are published through ordinary charged ingress before staging. Both modes require explicit
agent build, application runtime/support inventory and mounted paths; the loader does not invent
mount locations or establish universal readiness/attachment guarantees. `bootstrap.agent_version`
is the actual version reported by the exact approved binary, not an operator label: the qualified
development agent reports `dev`. Do not replace that with a descriptive string. Verify any
replacement build/version/target/SHA as a new explicit approval; do not execute a Linux binary on
macOS to guess its version.
A finite bundle's application runtime is **not**
an implicit agent binary. Existing sealed profile/resource policy remains the sole capacity,
process/storage/lifetime and admission authority; this file adds no such defaults or policy.

For automatic input, the following is a **mode/transport fragment, not a complete service file**:
add the required `bootstrap` object defined above, using actual published artifact records and
approved paths/argv. Replace every angle-bracket placeholder. Do not add `owner_id` or `input`
to this new-plan form. Its absolute cutoffs are fixed once, before first issuance; use separate
service files with distinct preapproved request/bundle/notebook/dataset identities for additional
finite plans, or select the standing mode below for automatic successive batches. Neither mode supplies live refill or a default account allowance.

Automatic manifest paths are fixed: `hermes-agent` and `blobs/<artifact-digest>`. Under the approved
mounted `bootstrap.input_root`, bind `agent_path` to the former and runtime `argv[0]` to its
original digest path, with exact `reference`/artifact records. The observed dataset mount shape
`/kaggle/input/datasets/OWNER/SLUG` is qualified for the exercised setup, not a universal mount
promise. Choose private/deployment/publication directories only under separately verified writable
parents, with the disjointness and baseline-copy rules in
[the renderer contract](#pure-notebook-source-and-explicit-http-protocol-components). No guessed
`/tmp`/temporary-directory fallback, interpreter relocation or hidden source download is supplied.

```json
{
  "schema_version": 1,
  "plan_request": {
    "schema_version": 1,
    "request_id": "<stable-approved-request-id>",
    "bundle_id": "<stable-approved-bundle-id>",
    "member_limit": 1,
    "stop_new_units_at": "<original-absolute-RFC3339-stop>",
    "terminate_at": "<original-absolute-RFC3339-terminate>",
    "handoff_deadline": "<original-absolute-RFC3339-handoff>"
  },
  "interval_millis": 1000,
  "http": {
    "origin": "https://api.kaggle.com",
    "owner": "<approved-notebook-owner>",
    "slug": "<unique-approved-notebook-slug>",
    "ca_file": "/absolute/public/provider-ca-bundle.pem",
    "authorization_file": "/absolute/private/provider-authorization.json",
    "timeout_millis": 240000,
    "download_origins": ["https://www.kaggleusercontent.com:443"],
    "max_source_bytes": 1048576,
    "max_output_bytes": 20971520,
    "internet": false
  },
  "input_staging": {
    "dataset": {
      "owner": "<approved-dataset-owner>",
      "slug": "<distinct-unique-approved-input-slug>",
      "title": "<approved-private-input-title>",
      "license_name": "other"
    },
    "upload_origins": ["https://www.googleapis.com", "https://www.googleapis.com:443"]
  }
}
```

The numeric cadence/byte limits and **240-second per-HTTP-call timeout** above are explicit choices
from a bounded qualification, **not defaults, entitlement or a throughput guarantee**. Size them
from actual approved artifacts/resources and allow time for all staging, execution and collection
inside the original finite window. A longer client timeout never extends issued cutoffs or permits
another upload. Both `input_staging` and supplied `input` simultaneously—or neither—are invalid.
For an existing-owner supplied-input configuration, use `owner_id` and the full exact `input`
declaration instead of `plan_request` and `input_staging`; do not invent a supplied ref for an
uncreated dataset or unsealed future bundle.

Keep these three origins distinct: the API is `https://api.kaggle.com`; the observed upload origin
is **`https://www.googleapis.com`**, not an inferred storage host; the qualified output download
origin includes **`https://www.kaggleusercontent.com:443`**. Literal `:443` variants are independent
allowlist entries and must be explicitly approved when used. No wildcard, suffix matching, scheme
relaxation or automatic origin fallback is supported. An origin is not a signed upload/download
URL: never paste capability-bearing paths, query values or credentials into examples, logs or
messages. An unexpected returned origin is unresolved—not permission to widen an issued attempt.

The explicit authorization file is strict JSON
`{"schema_version":1,"authorization":"<complete Authorization header value>"}`,
at most 16 KiB. It must be non-followed, same-descriptor regular, owned by the current service UID
or root, with exactly `0400` or `0600` permissions (no special bits). Empty/edge-whitespace,
control/NUL/CRLF values fail with fixed diagnostics that do not expose the contents. The value is
read once into an in-memory authorizer confined to the exact configured HTTPS API origin, never
source, bootstrap metadata, logs, environment, cookies or signed-download headers. The explicit
CA file is a bounded regular public-certificate file, without secret-file permission requirements;
its roots and hostname verification are used with TLS 1.3, no insecure fallback or default roots.
There is no reload, configuration upload/HTTP route, installed-CLI/account discovery or per-notebook
approval/report handshake. All configured files, authorization/CA/client snapshots, static checks
and duplicate request/bundle/owner checks complete before any entry starts. Server certificate/key
are also parsed before controller opening; serving uses that frozen TLS certificate, not a later
file reread. A bad later configuration or credential cannot race earlier planning into creation.

Fresh source uses the existing pure `GenerateNotebook` validator. Automatic startup never fabricates
an input reference or dry-renders source: setup returns zero source during `ManagedStaging`, even
with a retained positive-but-unready input. Only the current ready/staged or later claim may derive
renderer input from its retained original private-v1 reference and sealed inventory. If an owner
already has `PreparedSource`, neither startup validation nor recovery renders it again: the existing managed
wrapper loads/hash-checks the original catalog artifact before setup receives its read-only copy.
The selected original input/profile/publication binding must match that source before provider IO.
Changed bootstrap settings cannot rewrite old source, issued bounds or history. Retained verified
or unverified exact execution refs also constrain the destination through the existing constructor;
ambiguous old submit intents resolve exactly or remain unknown, never re-Save to a new destination.
No local configuration turns supplied-input qualification or proposed automatic readiness checks
into mounted-version proof. Ambiguous upload/create effects remain unresolved, never repeated
because of restart, expiry, absence or a changed configuration.

#### Finite preapproved plan callers

Each new-plan command entry guards its original context and calls `CreateKaggleCPUSession` with
its unchanged explicit request and planning approval. Metadata-only
`ValidateKaggleCPUPlanSetup(ctx, managed, request, agent, deploymentBudgetBytes)` checks known
catalog/budget/identity constraints before entry startup; it does not select work, read payloads,
reserve capacity or adopt an existing owner. Existing issued owners use their original sealed
budget for those checks. Actual request-cache/body verification remains the sole replay authority.

Fresh planning diagnoses hard approval/member/process/horizon and existing identity conflicts
before reporting held capacity. The caller waits only for the three **exact bare** existing
no-work/held-cap/controller-admission error values. Wrapped, joined, SQL, idempotency and postcommit
errors remain fatal; broad `errors.Is` family membership is not permission to wait. A direct
`*KaggleCPUPlanExpiredError` identifies only actual start-cutoff expiry, preserving the former
invalid/unavailable family through `Unwrap`. An unissued expired entry logs once and idles until
shutdown, without stopping other entries. An invalid future horizon is not a scheduling delay.
Request-cache replay comes first, so an already issued request still resumes after its cutoff
without resealing or changing dates. The caller reloads **current** owner/phase/source-pin state
rather than using the old sealed owner snapshot returned by request replay.

Prepared entries run independently under the existing joined controller lifetime, then use the
unchanged exact-owner runner below. A fatal result cancels and joins every entry and retains
independent fatal causes. Transports close only after all callers/owner loops have joined, before
controller close releases root authority. There is no additional planning journal, remainder
queue, selector, quota allocator or slot-release inference. Global eligibility and original
held-session limits remain existing planner authority; all member finals still cannot replenish
an unresolved external slot.

`RunKaggleCPUSessions(ctx, ownerID, setup, interval)` uses the existing indexed due/recovery claim
with that **exact owner ID**. It never claims/refuses/mutates other owners as a filtering mechanism.
Unknown/wrong-kind selected owners fail before setup/provider IO. Each tick uses existing bounded
advance and ordinary collection; it introduces no scheduler, provider registry or transfer claim
held while idle. Only positively committed expected per-owner operational failures are isolated;
unknown SQL/authority/invariant failures, including an outer join with cancellation, remain loud.
Main starts the optional runner alongside validators/workflows/listener, cancels and joins every
started loop before controller close releases root authority. Its shared cancellation helper accepts
wrapped or joined errors only when **every leaf** is cancellation; any fatal branch remains an error.
SDK finals still release only ordinary members, not the unresolved external notebook slot.

The loader/main entry is compiled and focused production-loader/start/stop fixtures pass using
loopback TLS, fake authorization and inert supplied Linux artifact metadata. Corrected assembled
controller/command/provider validation, scoped correctness/engineering reviews and repository
checks pass. These local fixtures execute no actual cloud job. The separately authorized live
qualification above used normal service activation; configuring this interface itself grants no
account, application/data-access, deployment or privileged-service permission.

#### Standing successive finite sessions

Select `standing` instead of `owner_id`/`plan_request` in the same service file. Keep the required transport, automatic-input and bootstrap configuration. This fragment is **not** a complete file:

```json
"standing": {
  "service_id": "approved-synthetic-service",
  "member_limit": 1,
  "stop_after_millis": 300000,
  "terminate_after_millis": 360000,
  "handoff_after_millis": 420000,
  "max_sealed_batches": 2
}
```

The values are illustrative, not approved resources or provider entitlements. In this bounded
example, durations must fit the actual positive-lifetime CPU profile. For the omission form, remove
all three duration keys together and use the newly approved omitted-lifetime profile; do not put
zero/null durations into this fragment or mutate a historical template. `dispatch_until` is an optional absolute UTC cutoff for **new seals**. Optional positive `max_sealed_batches` counts every committed seal, even a later refused or unsubmitted-expired one; omission means no lifetime seal cap, not unlimited execution retries. Neither limit revokes old execution/collection rights. Standing mode requires the explicit planning configuration and positive `http.capacity_refusal_cooldown_millis`; no cooldown is guessed.

Use exactly one `{sequence}` in each notebook `http.slug` and `input_staging.dataset.slug`, for example `synthetic-run-{sequence}` and `synthetic-input-{sequence}`. Use `{dataset_slug}` in `bootstrap.input_root`, for example `/kaggle/input/datasets/OWNER/{dataset_slug}`; bind agent/runtime paths under that same root. Only notebook/dataset identity/title, explicit bootstrap paths, runtime `argv[0]` and support-path values permit the documented tokens. Other argv, credentials/CA paths, origins, account/license, service ID, agent version and saved-working root are literal. There is no shell or whole-file JSON templating. Supply disjoint notebook/dataset namespaces for separately approved services.

All files/auth/CA/clients and the longest sequence rendering are checked before any runner starts. The original template digest and approval are frozen in owner metadata; restarting with a changed template/approval is rejected, not used to rerender old work. Keep the same root/configuration. Each new ordinal seals its own finite rights once in the existing transaction/cache; empty-ready, occupied capacity and cooldown waits consume no ordinal/window. Lost replies recover the original cached owner/bounds. One issuer plus a fixed transfer-width advancer pool handles indexed due owners; old collection-pending owners do not each create a permanent goroutine.

Only exact verified execution status `COMPLETE`, `ERROR` or `CANCEL_ACKNOWLEDGED`, followed by fresh exact-version/source/private/input/CPU/internet correlation, releases execution-slot accounting. `CANCEL_REQUESTED`, missing/numeric/default/unknown status, unverified hints and failed correlation do not. A can remain collection-pending with its members protected while B seals independent work.

With the explicit cooldown enabled, only a clean decoded application error exactly `Maximum batch CPU session count of 5 reached`, zero/omitted kernel/version, empty ref/URL and no invalid-source identity qualifies as non-admission. The number five is not a configured quota. HTTP429, a timeout/lost response or any independent read/decode/Close failure remains uncertain and held. Qualified refusal closes that original attempt without a fake final/loss/scientific verdict, refunds only its never-admitted reservation charge once, and gates fresh batches by the original absolute cooldown across all refused owners. A new ordinal is a genuinely new request; the refused owner is never reset to staged/resubmitted. Restart does not extend the cooldown. Input/dataset metadata may still exist and is not automatically deleted.

For a legacy bounded owner only, an original start cutoff expiring **before durable submit intent** can automatically close a positively proven unsubmitted CPU batch as `cpu_unsubmitted_start_expired`. Existing fenced metadata checks must establish original membership/resources and no contradictory execution evidence. The exact never-admitted attempt is refunded once; the slot and those member owners release without SDK finals, a data-loss assertion or a provider-terminal claim. Private input/upload/dataset checkpoints, any unknown input effects, source and history remain retained. Already expired qualified pre-intent owners retire before factory/source/provider I/O. Standing approval can seal fresh identities/windows, but the old seal still consumes any explicit cumulative cap and retains its original owner identity/issued rights on replay. Reload current managed status for durable closure; a cached issuance response is not a refreshed phase snapshot. Do not repair by SQL or renew its old bounds. `submitting`/ambiguous Save and legacy `unresolved` owners lacking positive provenance remain held; absence of an execution reference is insufficient.

These policies have local synthetic tests; they do not establish physical VM destruction, available account capacity or a live A-to-B cloud qualification. Missing saved output or a free slot alone is not permission to clear original members. The locally tested [demand-blocked recovery policy](design.md#demand-blocked-result-recovery) permits a separately accounted attempt when inaccessible results obstruct otherwise-ready work; it does not use timed owner retirement.

#### Managed status and input recovery

`dist/local/hermes ... managed-status MANAGED_OWNER_ID` performs one read-only, operator-mTLS
`GET /v1/managed-sessions/{id}`. Use the global `--url`, `--ca`, `--cert`, `--key` flags before the
subcommand, as in the workflow above. It returns the existing safe `ManagedSession` JSON, checks
the returned ID, and does not claim work or retry the HTTP request. It needs no CPU service/planning
approval to read an existing owner. It exposes no upload token, capability URL or private
`input_stage` column. Read-only status is not a credential/configuration or slot-release endpoint.

Read the two status views together:

| Observation | Meaning and action |
| --- | --- |
| Run `accepted=1`, `quiescent=true` for a one-unit run | Ordinary result bytes passed its pinned application validator and execution reconciliation. Keep acceptance distinct from owner progress. |
| Owner `phase=collecting`, `slot_held=true`, `execution_terminal=false` after acceptance | Execution has not met the exact-owned terminal policy. This is not a failed study; retain ownership and continue observation/collection. |
| Owner `execution_terminal=true`, `slot_held=false` with collection still pending | Logical execution accounting is released. Existing members remain protected; independent eligible work may use approved slots. No physical VM or next-admission guarantee follows. |
| Owner `phase=closed`, `closure_reason=provider_logical_terminal_all_accepted`, `collection_complete=false` | Every original member already has a canonical accepted result and the exact logical execution was qualified terminal. Distinct controller evidence settled only redundant accounting; no SDK final, complete retrieval, physical VM teardown or attempt refund was invented. |
| Owner `phase=closed`, `closure_reason=cpu_unsubmitted_start_expired`, `execution_terminal=false` | Positive original pre-submit-intent expiry proof released only never-admitted reservations. Input effects/checkpoints/source/history remain retained; a new approved seal has fresh rights and still counts against any explicit cap. |
| Owner `phase=closed`, `closure_reason=cpu_operator_abandoned_pre_submit`, `execution_terminal=false` | Explicit offline operator abandonment passed the original no-submit/refund proof. Accepted results and private input history remain unchanged; this is neither expiry nor proof of upload cancellation or provider termination. |
| `candidate_execution` without `execution` | Retained exact hint, not verified source/input/private execution. Preserve the pin/hint and original IDs; do not push again. |
| Positive `input` while `phase=stage_intent` | Metadata identity observed, not readiness; source must still be absent. Do not fabricate source or skip staging. |
| `last_error`, HTTP429, unknown upload/create/submit, or an unapproved origin | Preserve root/config/rights and inspect safe diagnostics. Uncertainty is not non-dispatch. Generic pending readiness may resolve through read-only observation; a prior incomplete effect is not replayable. |
| A new plan waits at the held-session limit | Respect existing approvals. Do not delete SQLite/reset the root, mint replacement IDs, claim terminal status, or raise capacity to make it proceed. |

On a failed PUT, the controller emits one static `operation=input_upload_put` diagnostic with
numeric/boolean fields: `http_response_received`, `http_status`, `source_bytes_read`,
`source_bytes_expected`, `net_error_timeout`, `canceled`, `deadline_exceeded`, `context_canceled`
and `context_deadline_exceeded`. These describe the local error/context and **local source bytes
consumed by the request body**, not bytes received or persisted by the server. Equal byte counts
are not successful upload proof; status zero is absence of an observed response, not non-dispatch.
The diagnostic contains no raw exception, URL, token or response body. Keep private controller logs
protected; do not unwrap capability-bearing causes for logging.

Each new upload records intent before initiation and its handle before PUT. A recovered started
upload without a handle or a known incomplete PUT stays unresolved: no probe, automatic retry/resume,
new upload session, rebind, dataset replacement, expanded origin allowlist or regenerated plan.

When the **original valid checkpoint proves every upload completed before dataset-create intent**,
a fresh managed staging step may inspect only that original dataset namespace even if the create
reply was lost. It performs no Start/PUT/Create replay and does not set `create_acknowledged` from
observation. Exact private version1 metadata, version history, raw READY status and the complete
exact-version file-name/size inventory must all pass the existing checks. A404,429, read/close error,
nonready dataset or mismatching inventory remains unresolved; it never permits replacement effects.
This is input-readiness reconciliation, not proof that the original Create request succeeded.

The normal managed finish persists `Ready`/exact input and advances the original owner out of
staging. Only that protected post-stage claim, bound to the original checkpoint/manifest/owner and
operation revision, permits automatic-input source preparation without a create ACK. A positive
input pointer while still `phase=stage_intent` is not sufficient. Original start cutoffs, pins and
requests remain fixed; observation never extends dispatch rights. A create ACK alone likewise
establishes no readiness. Before any numerical executable runs, the unchanged notebook bootstrap
verifies every mounted declared artifact's regular-file type, size and SHA256; metadata READY is
not a remote-content checksum or acceptance result.

There is no operator override or automatic-to-supplied mode switch for this recovery. Restart the
same approved root/configuration through normal managed service recovery only when separately
authorized; do not edit private checkpoints. Activation of a repaired controller must wait for a
safe owned-operation seam so it does not interrupt an upload into a new unknown-upload case.
Already verified output/ACK prefixes survive ordinary collection errors. Scientific validation
failures, conflicts, data loss and uncertain ownership require their actual recovery policy, not
a different cloud identity.
Stopping/restarting the local service does not stop a remote job; preserve retrievable results and
use only separately authorized provider/operator procedures. Only the qualified logical terminal/refusal, positively proven pre-submit-intent expiry, or separately approved [stopped pre-submit abandonment](#stopped-pre-submit-preparation-recovery) policies release execution accounting; manual logical deletion is not such evidence.

#### Live managed preparation drain and exact-owner recovery

**Planned changes/reloads use the closed-and-drained handoff below, not a bare controller stop.**
Future explicit managed closed/open intent survives same-root restart. With no retained intent,
startup remains normally open; after explicit resume, ordinary unattended recovery remains open.
Controller `--managed-preparation-closed` is still an explicit force-closed startup option, not a
required extra step after a committed planned close. **Closed also pauses managed collection/observation**, not just preparation;
native work/validation and lower artifact ingress remain available. It admits no fresh direct or
standing CPU seals or new managed actions. Already admitted actions finish their entire original
nested IO, checkpoints and normal finish uncanceled. Original request/ordinal replay remains a
lookup, not a new seal. There is no new dispatch timer, resource/parallelism knob or scheduler.

Using the normal operator mTLS flags before the subcommand:

```sh
dist/local/hermes [TLS flags] managed-preparation-status
dist/local/hermes [TLS flags] managed-preparation-control CONTROL.json
dist/local/hermes [TLS flags] managed-preparation-handoff CLOSE.json
dist/local/hermes [TLS flags] preparation-inspect EXACT_ORIGINAL_OWNER_ID
dist/local/hermes [TLS flags] preparation-retire RETIRE.json
```

These use `GET/POST /v1/managed-preparation`, exact-owner `GET /v1/preparations/{id}` and
`POST /v1/preparation-retire`. No owner/account listing or provider probe is performed. Status has
`generation`, monotone `revision`, `closed`, `active_operations`, `drained` and scope
`all_managed_advancement_and_fresh_cpu_seals`. Drained means closed plus zero admitted managed
actions, **not** root/native/validator/unknown-child quiescence or external execution termination.
Root shutdown still joins other owned IO. A control timeout/lost reply does not cancel an owned
action, resume admission or establish drain; inspect status. A long-running owned operation can
legitimately keep drain false with no new watchdog.

Control is strict JSON; copy the current status generation/revision:

```json
{"schema_version":1,"request_id":"new-local-control-id","generation":"CURRENT_GENERATION","expected_revision":0,"closed":true}
```

`closed` and `expected_revision` are required (null/omission are rejected). Resume uses an explicit
`closed:false`, fresh request ID and current generation/revision. The latest exact control replay
is idempotent; stale generation/revision or superseded durable intent cannot undo a newer control.
Only explicit intent persists; generation/revision/counts describe the current process. Historical
process-local receipts are not migrated into intent. A boot flag can force closure even if the
retained intent is open; leaving that explicit flag in supervisor argv intentionally forces closure
on every boot.

For a **planned handoff**, use this operator-serialized sequence:

1. Read status; create `CLOSE.json` with its current generation/revision, a fresh request ID and
   `closed:true`. Run `managed-preparation-handoff CLOSE.json`. The command always submits the close,
   then polls every 250ms until that exact acknowledged generation/revision reports closed/drained.
   After waiting, it reconfirms the original exact close through idempotent same-body/nonce replay
   against the latest durable intent; this does not create a second control revision. It announces
   waiting on stderr and writes one final status JSON only on verified drain; it never signals or
   restarts a process.
   Low-level `managed-preparation-control` remains an immediate control acknowledgment, not a drain
   wait. Do not skip the handoff close merely because an earlier status already says closed.
2. Only after successful handoff, perform the separately authorized compatible change and normal
   stop/start with the **same root**. The replacement automatically inherits closed intent, including
   an unchanged-argv/KeepAlive restart. No automatic resume follows. Managed drain does not replace
   any relevant native, validator, continuation-child or whole-root quiescence/compatibility checks.
3. Read replacement status and verify its new generation and closed/drained state plus approved
   configuration. Explicitly resume with `managed-preparation-control` and `closed:false`, a fresh
   request ID and that current generation/revision. A committed resume restores normal open recovery.

Interruption, a failed/lost reply, malformed status or a changed generation/revision fails the
handoff; no successful drain JSON is emitted and the command never reopens admission. There is no
handoff expiry or timeout-driven cancellation of original work. After uncertainty, inspect status
and preserve the original nonce/body; retry that exact request only while its original generation
and latest control fence remain valid. A failed close POST does not itself establish closure. A
replacement's zero current action count cannot retrospectively prove interrupted old IO finished.
Raw lifecycle `stop`, SIGTERM, or process absence is not a completed planned handoff.

Introducing this capability into an older running binary is **not** itself a safe seam: independently
establish a safe stop or obtain separate explicit one-time local cancellation/stop permission that
retains interrupted input effects as unknown. Do not use PID absence, a clock, a released lock or a
boot flag to clear unproven children or claim upload non-delivery. Only the coordinator/operator
may activate/reload.

Live inspection returns `{schema_version, admission, owner}`. The owner reuses the safe preparation
projection and adds `dataset_create_started`, `create_acknowledged`, `operation_revision` and
`operation_state` (`idle`, `current_instance`, `prior_instance`, or conservative recorded state).
It validates only the original small input-manifest metadata and catalog bindings; no science,
runtime/source bytes, raw checkpoint, upload token, full capability URL/path/query or body is returned.
`uploads[].origin` is origin-only. Active/current operations and invalid proof remain visible blockers.
A validator positively resolved through its retained candidate to a nonmember assignment does not
prevent this **target-scoped** proof; its accounting and uncertainty are unchanged. Missing candidate
bindings and unexited continuation/unsupported roles conservatively block retirement; a valid-shaped
reference alone is not evidence of unrelated work. Generic stopped-root commands below retain their global proof gates.

Before an authorized retirement, close admission and wait for `drained:true`, inspect that exact
owner again, and copy `owner.inspection_token`, `admission.generation` and `admission.revision`:

```json
{"schema_version":1,"request_id":"new-original-preparation-retire","owner_id":"EXACT_OWNER","expected_inspection_token":"EXACT_64_HEX_TOKEN","reason":"Explicitly approved original never-submitted retirement","managed_generation":"CURRENT_GENERATION","managed_revision":1}
```

The controller holds the drain fence through the existing atomic proof/refund/closure commit,
serialized against resume, new claims and seals. Current-instance active operations, submission
intent/legacy uncertainty, execution hints, any original member's receipts/grants/reports/finals/
candidates, contradictory reservations/charges or target-bound unknown children refuse retirement.
Only prior-instance **local Go ownership** can undergo the existing metadata-only reconciliation;
no new provider claim or effect follows that recovery. Original bundle/source/checkpoints, unknown
input effects, other candidates/acceptances and old child claims stay intact. No upload cancellation,
PUT/Start/Create/Save replay, physical erasure or new numerical allowance is implied.

A refunded pre-submit reservation does not automatically re-arm a consumed explicit overlap
approval. If needed, submit a **new** ordinary `unit-repair` risk approval with grant0, fresh token,
unchanged original owner list and the additional nested field:

```json
"terminal_finite_overlap": {
  "accept_duplicate_execution": true,
  "owners": [{"assignment_id":"ORIGINAL_OWNER","assignment_digest":"EXACT_ORIGINAL_DIGEST"}],
  "renewal": {"predecessor_request_id":"PRIOR_CONSENT","consumed_assignment_id":"EXACT_RETIRED_ASSIGNMENT","retired_owner_id":"EXACT_RETIRED_MANAGED_OWNER"}
}
```

This fragment supplements the complete existing unit-repair request. Renewal requires that exact
persisted operator-pre-submit retirement/refunded charge, unchanged original pins and original
used/allowed attempts; no grant, new budget or scientific identity is allowed. Previous approval
snapshots and all request/assignment/charge/witness/retirement history remain. Wrong predecessors,
generic SDK no-start/expiry refunds, changed pins/allowance and candidate/acceptance fail closed.
The separate clean provider-capacity-refusal policy remains unchanged. Only an authorized resume
opens ordinary fresh cap-bounded seals. A one-preparation canary needs no new knob: retire one
qualified owner while other original slots remain held, use the existing session cap, and verify
that exact fresh input READY/notebook entry before separately authorizing further retirements.

#### Stopped pre-submit preparation recovery

These are **offline local administrative commands**, dispatched before service/TLS configuration;
none starts a controller or requires Kaggle API credentials. They require protected local filesystem
access to the **original stopped root**, its existing exclusive authority lock, supported committed
SQLite schema and proven local-child quiescence. No root/store initialization, migration, scratch
cleanup, controller restoration or application execution occurs. Mutation also rejects any retained
active managed operation; a stopped process does not erase that uncertainty. This is not permission
to stop/restart a study or issue a provider request.

Inventory opens only bounded metadata, including the original input-manifest CAS artifact (regular
file, exact catalog size/SHA256, at most1MiB) needed to validate the protected checkpoint. It never
opens runtime/source/scientific payloads. Output is at most64 current nonclosed CPU owners and1MiB
per page, traversed in the existing current-owner index order using an opaque tuple cursor. Copy
`next_after` exactly; it is not an owner ID. An exact owner lookup can also inspect retained closed
history. The following commands use **operator-supplied placeholders**, not the production root:

```sh
dist/local/hermes-controller preparation-inspect --root "$STATE_ROOT"
# Only if the preceding response has a nonempty next_after:
dist/local/hermes-controller preparation-inspect --root "$STATE_ROOT" --after "$NEXT_AFTER"
# Recheck one exact owner selected from the bounded inventory:
dist/local/hermes-controller preparation-inspect --root "$STATE_ROOT" --owner "$ORIGINAL_OWNER_ID"
```

The record is `{schema_version:1, owners:[...], next_after?:string}`. Each owner has `owner_id`,
`bundle_id`, `bundle_digest`, `phase`, `inspection_token`, `can_retire`, optional static `blocker`,
and `uploads`. Each upload has `index`, `path`, `digest`, `size`, `started`, `complete`,
`handle_present`, and optional **origin only** `origin`. Tokens, full upload URLs, URL paths/query
values, response bodies and private checkpoint contents are never emitted. The inspection token
binds the original owner/bundle/checkpoint snapshot, not a scientific verdict or remote-state proof.
An unsafe owner remains visible with `can_retire=false`; an invalid/missing private checkpoint is
not permission to reconstruct one. A sealed original may legitimately have no checkpoint/uploads.

**Exact original upload cancellation is separately approved.** Select a conclusively identified
started, incomplete upload with its retained original handle. Local source-byte counts and guessed
owner identities do not identify an upload; if inventory does not resolve the identity, stop and
report the ambiguity. Save an administrative request such as:

```json
{
  "schema_version": 1,
  "request_id": "approved-original-upload-cancel",
  "owner_id": "EXACT_OWNER_FROM_INSPECTION",
  "expected_inspection_token": "EXACT_64_HEX_INSPECTION_TOKEN",
  "upload_index": 0,
  "expected_origin": "https://www.googleapis.com",
  "reason": "Explicitly approved cancellation of this original interrupted upload"
}
```

Index0 and the origin above are **examples, not defaults**: copy the actual index and origin. Index
is mandatory even when0; no capability is supplied in the request. Only original Google upload
origins `https://www.googleapis.com` and `https://storage.googleapis.com` are supported; this does
not widen normal staging's origin approvals. The root remains stopped:

```sh
dist/local/hermes-controller preparation-cancel-upload --root "$STATE_ROOT" "$CANCEL_REQUEST_JSON"
```

The command revalidates the original no-submit proof and snapshot, persists a once-only intent in
the existing request journal, then consumes the exact retained URL internally for **one DELETE**.
No redirect, proxy, cookie, API authorization, status probe, PUT/resume, replacement or retry occurs.
The network operation is bounded to30s; response headers/body are each bounded64KiB; metadata
completion has an independent2s context so late caller cancellation cannot erase an observed
outcome. Only HTTP499 with clean response read/Close and uncanceled observation is acknowledged.
A404,429, other response, timeout, cancellation or read/Close error remains uncertain, not proof
that the upload is absent or canceled. Raw URL-bearing causes must not be unwrapped for logging.

The versioned cancellation receipt has `request_id`, `owner_id`, `upload_index`, `upload_digest`,
`method:"DELETE"`, `state` (`intent`, `acknowledged`, `uncertain`), numeric `http_status` (0 means
no response observed), `cancellation_acknowledged`, `remote_effect_uncertain`, and optional static
`reason_code`. Uncertainty emits its safe receipt **and exits nonzero**; precondition failures emit
only a static error, without an apparent effect receipt. A lost commit reply may leave an intent
receipt. Once an intent is recorded, the identical request ID/body only returns the retained outcome,
including unresolved intent, without another DELETE; changed bodies **or new request IDs for that
same original owner/upload slot** are refused. Retain/replay the exact administrative request;
never use a new ID to repeat an uncertain cancellation. A cancellation receipt changes no managed
phase, checkpoint/progress flag, accepted result, ownership, reservation or input-readiness claim.

Administrative request files must be strict single JSON objects in regular, non-symlink files of
at most1MiB. Unknown override fields are rejected; `reason` is required human text (at most4096
bytes), not a caller-selected closure enum.

**Separate explicit pre-submit retirement** is available for either bounded or clockless originals.
It does not require a successful upload cancellation and does not infer no-submit proof from one.
Its request is independently approved:

```json
{
  "schema_version": 1,
  "request_id": "approved-original-preparation-retire",
  "owner_id": "EXACT_OWNER_FROM_INSPECTION",
  "expected_inspection_token": "EXACT_64_HEX_INSPECTION_TOKEN",
  "reason": "Explicitly abandon this original never-submitted preparation"
}
```

```sh
dist/local/hermes-controller preparation-retire --root "$STATE_ROOT" "$RETIRE_REQUEST_JSON"
```

Only original `sealed`, `stage_intent` or `staged` owners with positive original-bundle/member,
no-submit, exact reservation and unrefunded charge proof qualify. Submitting, legacy unresolved,
active operations, execution hints and contradictory receipt/grant/report/candidate/final/ACK
records stay held; nil execution references alone prove nothing. Missing original exact charge
records are a blocker, not permission to synthesize legacy proof. The atomic fenced mutation
closes with **`cpu_operator_abandoned_pre_submit`**, refunds/releases only that never-admitted
attempt once, preserves accepted results/private checkpoints/manifests/source/history, and leaves
`execution_terminal=false`, `collection_complete=false`. It does not fabricate expiry, SDK finals,
data loss or provider terminal state; bounded originals keep their actual clocks and clockless
ones gain none. The safe receipt contains `schema_version`, `request_id`, `owner_id`, `bundle_id`,
`bundle_digest`, `closure_reason`, `retired_members`, `refunded_units`. Same request ID/body replays
the receipt before fresh phase/token checks; changed-body reuse is refused. A second ID cannot
retire/refund the closed owner again. Neither operation seals replacement work or resets a standing
service's consumed seal count.

**Bounded procedure:** keep the original controller stopped; obtain only the bounded inventory
pages needed to identify the exact original owner/upload; separately approve and issue its one
cancellation request; retain acknowledged/uncertain evidence without retrying effects; re-inspect
the exact owner, separately approve retirement using its current token, then retain the retirement
receipt and inspect durable closed state. Ambiguity or a blocker means report and stop, not SQL
repair, invented clocks/IDs, payload inspection or service startup. Any later restart, provider
operation or new work needs its own operational authority. Local synthetic checks establish these
interfaces, **not actual-account cancellation, R1 retirement or available cloud capacity**.

#### Bounded exact-owned Kaggle logs

The normal operator CLI can read one notebook version's stdout/stderr through the controller:

```sh
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" managed-logs "$MANAGED_OWNER_ID"
```

This command is one explicit observation; automatic observation into the controller log is
configured separately by `--kaggle-log-interval` (see [customer-job logs](#customer-job-logs-and-progress)).
The controller must already have a
matching frozen CPU service configuration and a **durably verified exact execution** for that
original owner. A candidate hint, floating latest version or caller-supplied notebook identity is
insufficient. Credentials stay controller-side; files/auth/CA are not reread. Fixed-owner and
finite-plan entries match their original owner; standing entries match the original service,
configuration digest and ordinal, not the newest notebook. No separate credential registry is
introduced. With no configured log source, the command reports unavailable; do not
enable CPU planning merely to obtain logs without its separate execution authority.

`GET /v1/managed-sessions/OWNER_ID/logs` is operator-mTLS-only. It reuses the sealed CPU bundle,
input/source catalog metadata and established verified-execution identity without opening or
rehashing scientific input/source payloads. The read uses an ordinary joined transfer hold, so
it consumes existing transfer admission while active. That temporary accounting is released on
completion/cancellation; it never advances the managed owner, changes its cursor/source/phase,
releases a slot, imports a result or grants retry rights.

The upstream request is exact owner/slug/`vN` `GetKernelSessionLogsStream`, with a30-second
wait-for-log-location request. Live SSE and persisted JSON-array responses are supported. One
observation has a60-second provider/network cutoff; an already shorter configured provider
HTTP timeout remains effective. Output writes have a bounded5-second terminal-frame grace.
Only this route overrides the ordinary server write deadline; other endpoints are unchanged.
Only this CLI command uses a cloned70-second HTTP client; other CLI metadata calls retain their
normal timeout. These are observation/network bounds, not a hard wall-clock promise for an
arbitrary blocked stdout pipe. The CLI retains ordinary native interrupt behavior: Ctrl-C stops
the client observation, not the notebook. No new writer framework or signal interception is used.

Stdout is bounded NDJSON with `schema_version:1`, the exact `owner_id`, and one of:

- `type:"log"`, `log:{data,stream_name,time}`: provider text and opaque provider timestamp;
- `type:"end"`, `reason`: `end_of_log`, `eof`, `byte_limit` or `time_limit`;
- `type:"error"`, static `reason` (`provider_error`/`protocol_error`) and optional numeric
  `http_status`: the command returns nonzero, preserving any usable prefix.

A successful HTTP response without an explicit terminal event is incomplete, not successful.
HTTP200 or a source `END_OF_LOG`/EOF does **not** prove the execution terminated or all logs were
retained. Byte/time limits may deliberately end observation. Each raw source frame/entry and each
encoded emitted event (including newline and JSON escaping) is limited to64KiB. Raw source bytes
and emitted NDJSON each have a1MiB cap; the emitted cap reserves64KiB for the terminal envelope.
No oversized record is partially printed. Read/Close/protocol errors remain errors, even when a
limit or apparent end is also observed; an independent cleanup failure is not a normal timeout.

The on-demand command has no silent reconnection, deduplication, history cursor or log store.
Explicitly rerunning may replay earlier records; gap-free or exact-once delivery is not promised.
Automatic controller logging separately applies bounded in-memory unchanged-prefix suppression. These are raw notebook
logs, not solver-percent telemetry. Keep saved stdout private: application-produced log text can
itself contain secrets. Transport errors are static safe messages, not raw provider headers,
response bodies, cookies, signed locations or unwrapped URL-bearing causes. Logs are never
acceptance, quiescence, cancellation, loss or capacity authority; use normal status/final/validator
contracts separately. Local synthetic transport/controller/CLI checks do not qualify a production
Hermes-to-Kaggle logging deployment; historical live transport evidence is in the qualification guide.

#### Operator-local saved-output download requests

For an explicitly chosen existing CPU owner whose verified exact execution still needs collection:

```sh
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" \
  request-download "$MANAGED_OWNER_ID" "$PRIVATE_DESTINATION_DIR" "$PRIVATE_ACTION_FILE"
```

Supply an existing current-operator-owned private destination directory and a canonical absolute action-file path with an existing private owned parent. The file and its stable `.lock` are regular mode-0600 files; directories must grant no group/other access. Symlink files, unsafe modes/ownership, malformed/full files, conflicting destinations and a held lock fail without replacing the request file. Repeating the same identity/destination preserves the existing request and human state; other requests are preserved.

This command reads only managed owner, original finite bundle and final-ACK metadata. It does not read provider errors/payloads, contact Kaggle or create server work. A candidate hint is insufficient: the original verified execution/source pin and exact bundle identity must match. Full original-member final ACKs suppress a spurious request before any file write.

The aggregate schema-1 JSON file contains `actions` with deterministic identity, unsigned notebook-page URL, **exact execution version**, source/bundle identity, destination and `human_state`. Output prints plain `Notebook:`, `Version:`, `Destination:` and `Requests:` strings, not Markdown hyperlinks. `inventory_known=false` and `needed_outputs=null` honestly mean saved output names are unknown; input blob names are not result references. The command records `reason_code=operator_requested`; it does not itself enable a background threshold or server task ledger.

The S12 CPU-service extension also projects a download request from a current, exactly bound **clean collection HTTP429** fact, even when no downstream work needs recomputation yet. It uses `STATE_ROOT/operator-actions.json`, `reason_code=collection_http429` and a private destination `STATE_ROOT/operator-downloads/OWNER_ID` on the controller host/account. Newly created directories are mode0700; existing unsafe/symlink directories are refused, never repaired. No provider download or artifact read occurs. Accepted work, usable local candidates, full original final ACKs, unverified hints, unrelated errors or an obsolete access failure do not request another download. Current blocked-owner metadata is paged by key in the same joined operator-file loop, so notification retries do not depend on another provider operation becoming due or an unresolved execution being reopened. No notification queue or new execution authority is introduced.

Manual and automatic requests retain the same legacy download identity. For an otherwise identical binding, the first recorded advisory reason and human state are preserved. A different source or destination remains a visible conflict; automatic notification does not silently replace an operator's chosen destination.

A human/tool may monitor the file and change `human_state` from `outstanding` to `downloaded` or `resolved`, preserving its other fields. Those states are advisory: they do not prove ingress, acceptance, a final or slot release. Retrieve the specified **version**, preserving the original finite saved-output layout, then use ordinary `hermes [TLS flags] finite-import OUTPUT_DIRECTORY`. Existing identity, digest, resource, final and application-validation rules still apply. A download marker cannot authorize recomputation of missing work.

##### Explicit original-version archive retrieval

After a separately authorized finite retrieval release, select **one download action** (not a
cancellation) from the existing private local file:

```sh
dist/local/hermes [TLS flags] download-output ACTION_FILE ACTION_ID LIMITS.json
# Only after successful retrieval, separately invoke ordinary import:
dist/local/hermes [TLS flags] finite-import COMPLETED_PUBLICATION_DIRECTORY
```

This command does not import, start work, resolve advisory actions, release owners or change attempts.
The action file/destination must be accessible to the current operator account under the existing
private-file/directory rules; a controller-account file is not automatically copied to a workstation.
The command rereads original owner/bundle metadata, rejects changed source/execution bindings and
uses operator-mTLS `POST /v1/managed-sessions/{id}/output-archive`. Controller credentials stay in the
existing frozen protected configuration. The **numeric original execution version**, not the plain
unversioned notebook-page URL, selects `DownloadKernelOutput`; the archive request omits `filePath`.
No latest lookup, setup, source regeneration or provider-operation retry is introduced.

`LIMITS.json` requires all fields below. These numbers are a **synthetic illustration only**, not
R1 approval or production defaults:

```json
{"schema_version":1,"max_archive_bytes":1073741824,"max_expanded_bytes":4294967296,"max_entries":10000,"timeout_seconds":600}
```

Approve actual whole-archive limits before a real retrieval. `max_archive_bytes` counts original
archive entity bytes with identity HTTP encoding; `max_expanded_bytes` bounds all decompressed
payloads (including ignored working files), and also TAR headers/PAX/padding. `max_entries` counts
**all logical file/directory entries**, including those outside the publication subtree; structural
TAR extension headers consume the decoded-byte budget rather than an extra logical-entry count.
`timeout_seconds` covers this invocation's retrieval/extraction, not execution rights or a renewed
assignment clock. The existing frozen provider-client timeout also remains in force. Budget local
peak disk for the original archive **plus** selected extracted bytes/metadata, not one or the other.
Per-artifact limits, per-file `http.max_output_bytes`, candidate-reference counts and member counts
are not aggregate archive approval. No small fixed blob default is assumed; shared digests need not
produce distinct files, and unrelated working bytes can dominate the archive.

Supported content is single-disk ZIP Store/Deflate with base ZIP64, TAR and single-member gzip TAR.
ZIP64 extensible data sectors, other codecs, encryption, links/devices/FIFOs/sparse forms and other
unsupported features fail explicitly. A bounded central-directory walk precedes ZIP decoder
allocation; every member, including ignored ones, is fully read for standard CRC/size checks. TAR
requires two terminal zero blocks and aligned zero padding; gzip requires its footer/checksum and
no concatenated/trailing raw bytes. Unsafe paths, duplicates, file/parent/type/case collisions,
wrong original bundle, missing/truncated/corrupt data and any bound failure reject completion.

The original pinned source supplies the **exact saved-root-relative publication prefix**. There is
no guessed wrapper stripping, renamed metadata or fabricated bundle/final. Only canonical
`bundle.json`, `candidates/`, `finals/`, `blobs/`, genuine `pending/<digest>` and the empty publication
lock are allowed inside that subtree. Pending bytes stay pending; the lock proves no exit. Archive
`ack.json` and unknown selected files are rejected: only subsequent ordinary import may obtain and
persist genuine controller ACKs. Canonical metadata/payload bytes remain unchanged. Unrelated
working entries are checked/accounted but never extracted. Missing candidates/finals remain missing;
success does not assert complete collection, scientific acceptance or external termination.

A fresh private `.hermes-download-*` stage retains the raw `notebook-output.archive`. Actual stream
EOF **and** clean provider/controller response Close are required; the client requires the server's
explicit completion trailer even if a partial byte prefix looks parseable. Failure/interruption
emits no completed path and retains private staging for the operator; do not pass an incomplete
stage to import. Success publishes `DESTINATION/ACTION_ID/` containing the unchanged raw archive and
`publication/`, then prints schema-1 JSON with `archive`, `directory`, original identities and actual
byte/entry counts. Use that returned **directory** for a separately authorized finite-import.
Existing completed destinations are refused, not merged/overwritten. Serialize operator writes to
that private destination. Saved raw archives may contain private unrelated working files; keep
those bytes out of prompts/reviewer inputs/logs.

Public official [kagglehub source](https://github.com/Kaggle/kagglehub/blob/main/src/kagglehub/http_resolver.py)
provides the versioned archive transport candidate, not proof of private-version availability,
current snapshot timing, emitted layout/format, new download origins or performance. Source/synthetic
qualification does not authorize a real download, deployment, new provider job or input-packing probe.
A real retrieval still needs its own original identity, actual aggregate inventory/budgets and finite
operational release. Ordinary import may reupload already-ACKed payloads; it is not a benchmark to
run automatically on an already accepted whole directory.

#### Demand-blocked recovery and redundant cancellation requests

Recovery is automatic through the existing planning/polling paths, not `unit-repair` or a new reset command. A correctly bound clean CPU collection429 records an inaccessible-result fact. If an otherwise-ready dependent needs that missing result and approved resources/attempt allowance fit, another assignment may compute the **same unit** while the original remains owned and charged. Active current-workflow stage completion can supply demand before successor units exist. Unrelated healthy work continues; a progressing replacement prevents another copy for the same blockage. Existing usable candidates are validated before recomputation. Input/staging/status errors, a lost Save reply, domain rejection or a free slot alone do not grant this path.

Inspect `unit-status RUN UNIT` to see **all** outstanding `owners` and charged attempts; use `resource-status` and `managed-status` for each execution. Original identities/source/windows are not reset. First actual validation establishes the canonical result; raw arrival does not stop another attempt. A native redundant assignment uses normal drain/ACK/positive-exit/final controls; a shared assignment with any other needed member must continue. A last-winning source is also drained once every member is accepted and a member's canonical winner came from another attempt; an ordinary all-self winner is not needlessly drained. Retry/resource approvals still apply to every overlap, and late finals/refunds remain specific to the original reservation.

The cancellation-file extension is not a direct Kaggle cancellation API. When a verified exact notebook is still outstanding but **every unit it would stop already has a canonical accepted result**, the CPU service projects a `manual_cancel_execution` action to `STATE_ROOT/operator-actions.json`. A shared notebook with any still-needed member is not a cancellation target. A candidate hint, raw publication, pending validation or a notification marker is insufficient.

This is the controller host/account's private file, not an automatically copied file on the operator workstation. Its fixed location adds no alternative-directory fallback or permission repair. Existing action-file UID/mode/locking/strict-validation rules apply; unsafe existing state-root permissions cause a visible pending notification, not automatic chmod/chown. One joined loop uses the existing CPU-service cadence, reads bounded current cancellation metadata and keyset pages of current download-block evidence, then writes outside SQL independently of provider scheduling. File corruption/full/locking/permission failures retain the durable cancellation condition for retry and produce a static pending-file log; they do not roll back accepted science or release execution capacity. Database/authority errors remain fatal.

The same schema-1 `actions` aggregate can contain cancellation and download requests. Cancellation has a distinct `cancel-` identity, fixed `reason_code=all_members_redundant`, a plain unsigned notebook URL, exact version and original owner/bundle/source identity; it omits download destination/inventory fields. Human states `outstanding`, `cancel_requested` and `resolved` are advisory and survive projection/restart. A cancel marker must never be used as stop proof; consult the ordinary exact owner status/reconciliation. Requests may become stale if a job finishes naturally before intervention—check the exact version before acting.

Use the notebook UI to cancel only the specified redundant execution. The currently supported API path requires an internal cancellation-session ID that its observed submission/status responses do not provide. A kernel ID or version is **not** that ID; do not guess one, scrape private state or repush the notebook. Direct identifier discovery/API cancellation is a separately scoped follow-up after this feature, not execution authority from these instructions.

## Local fake managed-session library (S7 prerequisite)

**Scope:** this is a controller-library integration for the sole admitted kind
`kaggle.FakeNativeDarwin`, not a real Kaggle adapter or public transport. There is
no fake-provider controller-main cadence, dispatch/configuration route or provider-runtime
integration. The read-only operator `managed-status` route above can inspect existing owner
metadata without activating this fake path. Registered native-Darwin S6 host
inventory, upfront local catalog/runtime approval, ordinary resource policy and
sealed finite-assignment gates still apply. This does not open Linux/container,
cold-host, cloud or service admission.

### Local API and ownership

- `CreateManagedSession(ctx, ManagedConfig{MaxSessions, WorkersPerSession},
  contracts.FiniteExportRequest)` atomically seals the original finite membership
  and creates its one exclusive `ManagedSession` owner. Stable request replay
  returns that intent, not a second session or copied assignment authority.
- `ManagedSession(ctx, id)` reads the local owner snapshot. `Phase`, `Input`,
  `Execution`, `ExecutionTerminal`, `SlotHeld`, `Cursor`, `CollectionComplete`,
  `NextDue` and `LastError` distinguish staging/submission, external bookkeeping
  and collection. `ActiveInstance`/`OperationRevision` fence one active local
  operation; they are not a remote process lease or unit-exit proof. This local
  struct is also the safe JSON projection used by the read-only operator status endpoint; its private
input checkpoint is never included.
- `AdvanceManagedSession(ctx, provider, c.CollectManagedOutputs)` performs **one**
  bounded operation on an indexed due owner and returns its retained snapshot,
  possibly alongside an operational error. The caller decides when to advance
  another due owner; no second scheduler or hidden service loop is installed.

`MaxSessions` (1–64) bounds held external-session slots, separately from
`WorkersPerSession` (1–64), the declared process-concurrency setting carried in the
immutable `StagePlan`. This is not the count of bundle members:
`FiniteExportRequest.MemberLimit` separately bounds sealed assignments. Neither
setting creates host resources, expands approved allocations or requires waiting
to fill a session. Original finite membership, execution identity, policy/profile,
resource reservations and deadlines remain in the existing assignment authority;
a provider identity never replaces the SDK worker/session identity.

### Fake-only staging and submission guarantees

`kaggle.Provider` exposes `Stage`, `Submit`, `ResolveSubmission`, `Observe`,
`ListOutputs` and `OpenOutput`. Persisted stage/submission intents precede provider
IO. Upload acknowledgment is not readiness. The local fake must establish the
same immutable input identity and explicit `Ready` state before submission.
`Ref{Owner, Slug, Version, Private}` names an exact private version (`Version >= 1`),
never a floating latest version. Responses are bound to the original keys, bundle
and execution reference.

An unknown submission remains reserved and is recovered with
`ResolveSubmission` for its original intent, never blind `Submit` replay. Only the
fake's explicit `qualified_not_dispatched` guarantee permits a new submission
attempt; timeout, 404/429, an empty listing or an arbitrary token is not that proof.
These are **fake-provider requirements**, not established real Kaggle guarantees.

### Shared streaming collection and ordinary result authority

The shared collector handles at most 64 listed entries per page with a bounded
opaque cursor (4096 bytes). Only the S6 `bundle.json`, candidate/final metadata and
referenced blob paths are recognized; logs, credentials, runtime caches and
arbitrary paths are not collected. Exact current owner, private execution version
and operation revision are checked before provider IO. Metadata is bounded in
memory; referenced result blobs stream directly from `OpenOutput` into
`PublishFiniteArtifact` with their original sealed bundle/member/assignment tuple.
There is no collection payload copy, second store, new ledger or budget algorithm.
A listed raw blob alone acquires neither source credit nor final authority.

Ordinary finite candidate/final imports and **current** `FiniteAcknowledgment`
remain authoritative. Successful entries retain their raw/final ACKs even when an
earlier or later independent entry fails. Each good entry checkpoints the same
old page cursor; the cursor advances only after every returned entry succeeds.
Usable entries accompanying a provider 429/error are committed before returning
that error/backoff. A partially failed page is replayed without rereading payloads
already covered by current raw ACKs; cached mutation responses cannot regress the
current ACK. No historical accepted-result scan or hash is used.

The longest listing/per-entry HTTP `Retry-After` hint is retained in the owner's durable `NextDue`,
including hints wrapped in joined entry errors; scheduling backoff does not erase independent
operation or response-close causes. For a partially collected candidate without a raw ACK, an
already linked blob is skipped only after exact artifact-catalogue and original-assignment output
sizes agree and the local store's `Contains` check succeeds. This avoids reopening the retained
payload, not all local I/O.

An unlinked local catalogue blob may supply the stream only if its digest and size are exact
`Inputs` of the candidate's original sealed unit/spec. The stream still goes through unchanged
`PublishFiniteArtifact`, admission, hashing, original-member output linking and ordinary accounting.
Other local catalogue bytes do not qualify: unrelated candidate files still download from the
exact remote execution. Source/path/member identity, first-valid acceptance and raw/final ACK
rules are unchanged. A synthetic72-file candidate with71 original inputs exercises one remote
blob fetch and72 normally charged output links; this is local fixture evidence, not live account
qualification or a zero-I/O claim.

Listing order need not follow dependencies. A positive final is first validated
against its original assignment, then only missing candidate digests explicitly
declared in that genuine inventory are fetched by exact path. Already raw-ACKed
candidate payloads are skipped. An unavailable first member does not block later
usable members in the same page. Uncertainty without a positive final does not
wait for hypothetical raw files. Provider page completion is collection
bookkeeping only and requires external terminal observation before it can finish
collection; a provider error does not become a complete-output proof.

### Exit, cancellation and evidence limits

Provider terminal observation releases **only the external session-slot
bookkeeping**. It is never SDK quiescence, a final inventory, lost-spool evidence or
scientific acceptance. Terminal/complete collection without every genuine ordinary
member-final ACK remains `unresolved`; original unit ownership and allocations are
not released by provider status. Ordinary final/reconciliation authority alone
can release the corresponding original assignment reservations.

The driver reuses the controller's existing lifetime cancellation/join across IO
and final metadata persistence, without holding a database transaction over provider
IO. Collection has no outer transfer-slot claim: ordinary artifact ingress alone
claims streaming admission, avoiding nested-slot deadlock at one transfer slot.
Metadata readers close and join on cancellation; uncertain retained ingress bytes
keep their existing charges. This is not remote termination or generic descendant
containment.

Passing combined controller tests include a local scripted provider view over a
genuine native SDK two-member synthetic exchange, real registration and mTLS,
final-first/missing-blob recovery, usable siblings, 429 partial progress,
restart/current-ACK payload skipping and cancellation. They deliberately perform
no domain validation/acceptance and are not a real provider exercise. The corrected
state/backoff and provider/controller checks also pass, as do scoped correctness and
assembled engineering reviews. This closes the local fake prerequisite, not S7's real
Kaggle integration; passing tests do not authorize real-provider dispatch.

Real Kaggle readiness/version binding, submission idempotency or qualified
non-dispatch, durable output snapshot/cursor recovery and whole-environment
termination are unproven here. Cursor expiry in a future real adapter must preserve
verified progress and ACKs, not discard data; a terminal/cancel acknowledgment
still cannot invent SDK exit. See the pinned public-capability investigation in
[distributed-execution-discovery.md §14](distributed-execution-discovery.md).
No cold/Linux/Kaggle dispatch, service, hard-quota, general-descendant or Perry
compatibility qualification follows from this local fake slice.

## Workflow CLI transport (S8)

The CLI implements `workflow-register <json>`, `workflow-control <json>` and
`workflow-status <workflow-id>` using its existing operator mTLS client. Registration and control
files are bounded strict `WorkflowRegistration` / `WorkflowControl` JSON from
`internal/contracts/workflow.go`; preserve their explicit request IDs on retry. Responses print
versioned, identity-matched workflow status JSON. The application submits graphs, settings references
and decision identities, never executable argv or a server approval. Adapter approval remains local
controller configuration.

Enable the optional controller service with `--workflow-adapter-config <file>`. The bounded local
JSON requires `schema_version: 1`, `contract`, lowercase SHA256 `runtime_digest`, absolute executable
`argv`, and positive `timeout_millis`, `max_metadata_bytes`, `max_log_bytes`. This is a trusted,
side-effect-free leaf application; all copied bytes and invocations consume the controller's
approved storage/helper budget. Private runtime copies remain retained and charged, including
failed partial copies. The timeout bounds one invocation, not the logical workflow's lifetime.

Controller startup always installs workflow metadata and exposes operator-only workflow routes.
Without an approval file, existing status/control remain available but registration returns 503 and
no continuation loop runs. With approval, the controller verifies a protected private executable
copy and runs continuation asynchronously; insufficient capacity waits without consuming adapter
attempts. Shutdown cancels and joins validator/continuation loops before closing controller authority.

Real mTLS/CLI tests cover dispatch, replay, role guards and disabled registration. A built-controller
process test separately covers optional startup, charged runtime-copy creation, joined shutdown and
restart without approval.

### Reference/carry adapter contract

`WorkflowRegistration.application_state` is an optional existing `Artifact` reference
(`digest`, `size`, `media_type`). Its presence opts that workflow into reference/carry
continuation. Publish the initial small catalogue through ordinary `artifact-put` before
registration. Settings remain immutable. Without this field, the legacy designated-decision
contract and staged input remain unchanged. No new service or provider approval is implied.

In reference mode, `decision_unit` and `decision_path` are optional **as a pair** on registration
and `WorkflowNext`. Omit both for metadata-only continuation; if supplied, they still name
one exact file of the designated unit's canonical accepted candidate. Reference mode never
uses an arbitrary member as a scientific decision. Internally, the legacy stage table's
required member foreign key stores a deterministic real member when the empty decision path
marks no designation; that storage anchor is not exposed as a decision or staged payload.

After all current-stage units are canonically accepted, adapter input adds:

- `accepted_results`: artifact reference; `accepted_results_file`: confined relative path to
  the staged manifest, normally `accepted-results.json`;
- `application_state`: the current catalogue artifact; `application_state_file`: its staged
  path, normally `application-state.json`.

`settings`/`settings_file` retain their existing meanings. With no designated decision,
`candidate_digest`, `decision` and `decision_file` are omitted, not filled with dummy values.
All staged paths are distinct. The reference manifest and application catalogue each fit
`max_metadata_bytes` and the 1 MiB protocol ceiling; their actual copied bytes are included
in the existing child scratch/storage admission. Existing decision/settings admission is
unchanged. No files named inside a catalogue/manifest are fetched implicitly.

The accepted-reference manifest is strict bounded JSON:

```text
{schema_version: 1, workflow_id, stage, run_id,
 results: [{candidate_digest, validator, candidate: <existing Candidate>} ...]}
```

There is exactly one entry for every current-stage unit, ordered by unit ID. Candidate values
are preserved exactly, including their declared file order: `candidate_digest` is the original
canonical candidate identity, not a hash of a sorted projection. Candidate outcome and files
are application data. Available and prescribed-unavailable outputs both require real normal
acceptance; raw publication, rejection or a missing payload cannot fill a barrier slot.
The complete encoded manifest must fit the metadata bound. Bound producer stages accordingly;
Hermes does not silently truncate, add file selectors or accumulate every historical stage.

A reference-mode `next` explicitly returns `application_state`: the identical incoming
artifact to retain, or an exact artifact listed in this stage's canonical accepted files to
replace. Initial explicitly approved publication is the only bootstrap exception. An arbitrary
catalogued artifact or inline-generated file is not newly accepted catalogue state. The chosen
reference is persisted with the successor in the existing intent and carried across restart.
At a callback, `application_state` is the carry chosen **when this current stage was sealed**;
newly accepted catalogue bytes are not automatically promoted. If the callback needs to read a
current pack unit's new catalogue, designate that unit/catalogue path as the optional decision
pair for this stage, then select its accepted artifact in `next.application_state`. The designated
slot may stage application metadata; its name does not make it a scientific selection verdict.

For a new small unit-spec/input descriptor whose bytes depend on newly learned references,
`next` may include `metadata_artifacts`:

```text
[{artifact: {digest, size, media_type}, data_base64: "<base64 of exact bytes>"} ...]
```

Each item must be directly referenced in the same successor's `Unit.Inputs` or package
`Preparation`; duplicate digests, unreferenced entries and wrong size/SHA256 are rejected.
The **entire** adapter output, including the graph and base64 expansion, shares
`max_metadata_bytes` (at most 1 MiB). This is a small metadata bridge, not a bulk payload
transport or permission to change accepted scientific results. All normal artifact-size,
transfer and retained-storage limits also apply.

Hermes commits the exact adapter output first. It then publishes the committed inline bytes
through normal verified ingress before ordinary successor submission. Ingress/publication
holds no workflow SQL transaction. Interrupted or capacity-blocked publication preserves the
intent; retry/restart uses the same bytes and successor request without invoking the adapter
again. Published artifacts may precede successor creation; no filesystem/SQL atomicity is
claimed. Only the existing successor transaction advances the stage. No operator forwarding,
callback API, recursive download or second orchestrator is needed.

`examples/staged-workflow/numerical_workflow_test.go` exercises a fresh application-owned numerical
workflow through public joined library services, real native-Darwin registration/resources, loopback
mTLS and separately compiled application children. The fixture in `testdata/numerical-workflow`
computes cumulative sums of squares: `[1,2,3] → 14`, prior canonical `14 + [4,5] → 55`, then prior
canonical `55 + [6] → 91`. The actual pinned domain validator checks input/output identities and
numerical evidence before canonical acceptance; an approved protected decision adapter submits two
successor graphs and records the application-prescribed stop. No acceptance records are injected.
Tests check canonical prior-artifact references, three units/attempts/acceptances, explicit
stop/reopen/resume, completed restart, preserved creation/elapsed/submission history and an optional
two-unit allowance with the same retained, unsubmitted third-stage intent across restart. This is
bounded no-extra-attempt evidence, not proof about
arbitrary crash/adoption or CPU instruction counts.

The numerical exercise is small supplied synthetic application qualification, not production-binary
CLI/launchd, cold-host/Linux/Kaggle, hard-quota, general descendant-containment or Perry compatibility
qualification. Production startup/join tests remain separate evidence; their combination is not a
service-manager or cloud execution claim. Remaining platform/rollover gates are tracked in the
implementation plan.
