# Developing Hermes

This guide is for contributors building and testing Hermes. For supported installed-command usage, read [operations](operations.md); for application integration, read [application contracts](application-contracts.md). [Design](design.md) owns architecture and behavioral contracts. Tests use supplied synthetic inputs and grant no deployment, account or study-data access.

## Build, lint and test

The module is `hermes`. `go.mod` and `Justfile` pin Go **1.25.5**; Go and `just` are development-machine requirements, not target-host installation requirements.

Use Pi's provided tools:

| Tool | Workflow |
|---|---|
| `build` | `Justfile` recipe `build`: compile `cmd` entrypoints with `CGO_ENABLED=0` into `dist/local/` |
| `lint [paths…]` | Format owned Go paths with gofmt, then run repository-wide `go vet ./...`; without paths, format `cmd` and `internal` |
| `test [paths…]` | Run the full Go suite, or supplied repository-relative package directories such as `internal/contracts` |
| `deps` | Add, remove or update dependencies through `go.mod`/`go.sum` |

The same recipes are available as `just build`, `just lint [paths…]` and `just test [paths…]`. For code changes, run build, lint, then test. With concurrent writers, restrict formatting to owned paths; vet remains read-only and repository-wide. Documentation-only changes need link, anchor and content review, not binary replacement or a cloud exercise.

If a generic Pi selector chooses a different workflow (for example requiring `goimports` rather
than the repository's gofmt recipe, or running the host Go without the Justfile's toolchain export),
use the documented `just` recipes and report the mismatch. Do not add a dependency merely to satisfy
an unrelated selector. Run source gates at coherent writer checkpoints, not while a caller and its
new operation declaration are being edited separately.

### Operationally configured build paths

`just build` invokes `go build -trimpath -o dist/local/ ./cmd/...`; it replaces the normal
command paths, not a separate staged/frozen release. Do not move/copy those paths into retained
binary directories to invent another deployment process. If a running operational process uses
these paths, coordinate the canonical in-place build with its owner; source tests/format/vet can
run first after actual resource headroom is established, and build waits for controlled handoff.
Do not infer drain from a scheduled clock time or treat `GOMEMLIMIT` as an RSS/host quota.

For an explicitly authorized **controller-only** native replacement, use
`just build-controller-local`. It uses the same pinned toolchain, `CGO_ENABLED=0` and `-trimpath`,
writing only `dist/local/hermes-controller`; agent, operator-client and Linux outputs remain
untouched. `just --dry-run build-controller-local` checks recipe expansion without replacing
outputs; compilation exercised inside synthetic tests is not execution of this output build.
Invoke the real target only at the operational owner's current-generation managed closed/drained,
positive-owned-exit handoff. The same-root replacement stays closed until configuration verification
and explicit resume. Do not use the full `build` recipe while an agent/client path must be preserved.

Pinned Go1.25.5 installs each linked command with `moveOrCopyFile`: a fresh same-filesystem
non-cache output may rename, but cache sources and fallback cases copy. Copy can unlink an
existing regular output before creating/writing the new file. Therefore neither an individual
path nor the multi-command recipe is guaranteed an atomic release; a failed build can leave
mixed/missing/incomplete outputs. Do not run commands from those paths during replacement or
infer running generation from the updated pathname. The operational owner keeps the handoff
closed until the complete build and normal verification succeed. This is source-inspected Go
behavior, not a live running-binary replacement trial. See pinned
[install action](https://github.com/golang/go/blob/go1.25.5/src/cmd/go/internal/work/exec.go)
and [move/copy implementation](https://github.com/golang/go/blob/go1.25.5/src/cmd/go/internal/work/shell.go).
Old issued agent/scientific artifact digests remain immutable; a new future producer is published
through normal approved artifact/catalog handling, never by replacing bytes behind an old digest.

`dist/` is ignored generated/local material, not a single interchangeable release directory.
Build recipes may produce these paths; their documentation is not a requirement to retain every output:

| Path | Role |
|---|---|
| `dist/local/hermes`, `hermes-controller`, `hermes-agent` | Normal native operator/client, controller and agent command paths |
| `dist/local/hermes-synthetic*` | Rebuildable native synthetic application/validator fixtures |
| `dist/agent/<target>/`, `dist/controller/<target>/` | Explicit Darwin package exports with lifecycle assets and build/checksum metadata |
| `dist/local/checks/darwin-arm64/`, `dist/checks/linux-amd64/` | Compile-check outputs; an individual output may also be an approved operational artifact |
| `dist/service-trial/` | Historical trial exports, not current normal command paths or a qualified rollback release |
| `dist/qualification/` | Small retained qualification evidence |

After the approved unused-output cleanup, the retained files are the three normal native commands,
`dist/checks/linux-amd64/hermes-agent` (the operational owner's pinned future Kaggle worker), and the
qualification JSON. Old Darwin package exports, all three historical trial bundles, ARM check outputs,
native/Linux synthetic binaries and `platform.test` are intentionally absent. Source fixtures,
packaging assets and recipes remain available; do not recreate deleted outputs merely to restore an
old full-directory hash baseline. Build them only for a selected development or operational need.

A path identifies its intended role, not the executable image of a running process or the bytes
issued to an agent/notebook. Current operational ownership and original artifact/catalog digests
establish those identities separately. Preserve current/recoverable dependencies and issued artifact
stores. Unused local exports may be removed within an explicit operator-approved scope without
archiving duplicate binaries merely because they were historical. Age, duplicate filenames and ignored
status alone do not establish disuse. Deleting an unused export does not authorize deleting installed
state, credentials, live/recoverable roots or canonical artifact bytes.

For fast uncached controller feedback, use the documented test-name filter:

```sh
just test-controller '^TestRunValidatorsCancellationCommitContract$'
```

An optional second argument sets the Go test-binary timeout, for example
`just test-controller '^TestManagedCollectionCheckpointCancellation$' 10s`.
Omitting it or passing an empty value preserves the original command and its
effective Go/`GOFLAGS` timeout default. An explicit timeout bounds the test binary,
not compilation/toolchain work or the invoking tool's wait; an invoking-tool
timeout alone does not prove its children exited. The complete controller package can use the
same recipe with pattern `.` and an explicit test-binary timeout when the default ten minutes is
insufficient. If checking package groups separately, account for every package in the full suite;
a focused filter or a timed-out full run is not full-suite success.

This is not a substitute for the full release gate. The representative metadata-efficiency workload is:

```sh
just test-controller '^TestController(RepresentativeMetadataHasNoPayloadOpens|MetadataResponsiveDuringTransferValidationAndScan)$'
```

It measures metadata-only payload-open attempts separately from concurrent transfer/validation responsiveness. Its synthetic bounds are not production latency SLOs.

Fixture assertions use durable contract barriers, not transient scheduler phases: a past-cutoff
cached owner may briefly claim staging before proven-no-submit closure, and a retained collection
page must continue its original failed siblings even when a fresh listing changes. Assert exact
remaining failure scopes and independent successful progress rather than demanding aggregate
success after only one dependency recovers. Controller acceptance/quiescence can precede an
agent's consumption of its FINAL response; owner teardown can legitimately join several canceled
completions. Use the existing pure-cancellation-tree contract, not direct error equality or a broad
`errors.Is` check that would hide mixed failures. A synthetic post-commit response barrier can
force this interleaving without altering production timers, clocks or failure handling.

Infrastructure builds are cgo-free. Controller SQLite uses `modernc.org/sqlite v1.44.3` (exercised SQLite 3.51.2); controller SQL/durability belongs beside controller operations. The agent's private spool ledger is separate bookkeeping. Do not introduce a repository abstraction or second authority for hypothetical storage backends. No copied Dagu source or dependency is used.

## Repository map

| Path | Responsibility |
|---|---|
| `cmd/hermes/` | Operator API client, finite transport and private archive retrieval |
| `cmd/hermes-controller/` | Controller startup, frozen local configuration and offline administration |
| `cmd/hermes-agent/` | Connected/finite agent commands, registration and retained-spool recovery |
| `cmd/hermes-synthetic*` | Synthetic application and validator executables |
| `internal/contracts/` | Versioned metadata, executable protocol, validation and immutable identities |
| `internal/controller/` | SQLite authority, scheduling, resources, validation, workflows, managed sessions and trusted operations |
| `internal/controllerhttp/` | Inbound authentication, routing, bounded decoding and response IO over a concrete controller |
| `internal/controllerclient/` | Shared concrete HTTPS/mTLS client, protocol errors and response-Close origin |
| `internal/controller/kaggle/` | Provider transport, input staging and notebook source generation |
| `internal/agent/` | Journal, start/control gates, execution, delivery, finite exchange and spool accounting |
| `internal/artifacts/` | Verified immutable publication and streaming access |
| `internal/platform/` | Target/build identity, owned-process handling and resource observations |
| `internal/operatoractions/` | Private advisory download/cancellation request files |
| `internal/packaging/`, `deploy/` | Package assembly, service assets and synthetic lifecycle fixtures |
| `examples/` | Small application/continuation examples |
| `testdata/` | Supplied synthetic manifests and numerical-workflow fixtures |
| `docs/` | Current subject guides and explicitly historical references |

Tests generally live beside the owning package. Keep SQL close to the operation that owns its transaction, provider details in the Kaggle adapter, and application calculation/selection outside Hermes. Agent-backed finite mode reuses the agent's execution/result contracts rather than maintaining another runner. Build outputs and retained qualification material under `dist/` are not source documentation or blanket cleanup targets; use the exact output-role and dependency scope above.

Agent and command metadata clients use `internal/controllerclient`; its focused synthetic tests
cover explicit ACKs, strict bounds, TLS and joined Close failures. `internal/agent/client_retry_test.go`
protects refusal of a nested joined response-Close failure before a later successful retry can hide
it. Raw streaming callers retain their own lifecycle rules. Existing agent execution/ID helpers and
controller-owned response types are intentionally not part of this package move.

Resource-policy adapters call `Controller.ResourcePolicy` and `Controller.UpdateResourcePolicy`
(`internal/controller/resource_policy_ops.go`). These operations own policy-read transactions and
policy-update validation/replay/commit; reads return a snapshot with independent host/profile
slices. They are trusted in-process entry points, not authentication APIs. HTTP retains certificate
and operator checks, bounded decoding and the existing response format. Focused policy-operation
tests use the local ingress fixture without HTTP, application/validator processes or a provider.
Connected metadata adapters call explicit operations in `connected_ops.go` (submission/receipt),
`admission_ops.go` (registration/poll), `report_ops.go` (candidate/final/resource-stop) and
`control_ops.go` (control/reconciliation). Operations own replay namespaces, transactions and exact
stored outcome bytes; `PollControl` remains a rollback-only read. Direct tests use local synthetic
ingress/issuance fixtures for historical replay, original binding, conflicts, cancellation,
commit/lost-reply faults and original accounting. Existing authenticated wire/crash tests retain
transport and durability assertions.

`worker_budget_ops.go` owns the original native-reservation read and stage-aware lookup failure.
`artifact_access_ops.go` owns original assignment checks and the download-only content/admission
handle; `job_log_ops.go` owns native log binding and observation emission. Transport keeps response
IO and method/role/query/body checks. Direct tests exercise admission cleanup, Close/Release
separation, retained failed-release charges, failure-stage provenance and read-only observations;
wire tests retain ranges, GET/PUT scope differences and safe status behavior. See
[design §14](design.md#controller-operation-boundaries) for the implemented ownership contracts.
Managed observation operations additionally own original owner/source binding and detached callback
snapshots; provider error trees remain unchanged, and HTTP keeps bounded framing/abort/trailer IO.

### HTTP test scenarios

Pure transport helper tests live in `internal/controllerhttp`. Controller-private SQL, store/fault
hooks and mixed wire/domain assertions stay in controller `*_test.go` scenario bodies. Their
`package controller_test` entrypoints pass explicit per-invocation `HTTPConstructors` values using
the real `controllerhttp` constructors, including reopened authorities and nested fixture helpers.
There is no mutable global factory, production test flag, database accessor or reverse transport
import. Pure operation tests remain controller-local and do not need a network constructor.

The bridge is test-only, not an application fixture API. Original test names remain entrypoints;
in particular `TestMetadataCrashHelper` retains its exact subprocess `-test.run` name and gets a
fresh adapter in each helper process. Its six pre/post-commit cases retain private rollback,
third-attempt, readiness and original-request recovery assertions. Dispatch-only workflow and
worker-budget stage-mapping tests run in `controllerhttp`; the held-connection budget cancellation
proof stays at the controller operation seam with separate authenticated wire 503 coverage.

## Target builds

### Explicit Darwin packages

```sh
just build-agent darwin amd64
just build-controller darwin amd64
# Select arm64 explicitly for that target.
```

Both target arguments are mandatory; only `darwin/amd64` and `darwin/arm64` package targets are accepted. Output is under `dist/agent/<goos>-<goarch>/` or `dist/controller/<goos>-<goarch>/`, with executable, lifecycle assets, `build-info.txt` and `SHA256SUMS`. Builds pin `CGO_ENABLED=0`, `GOAMD64=v1`, `GOARM64=v8.0`. Optional `HERMES_VERSION` defaults to `dev` and accepts only letters, digits, `.`, `_`, `+`, `-`; build metadata retains VCS revision/dirty state.

These recipes produce artifacts, not deployment qualification. They can replace their output directories' known package files; preserve operationally needed packages and obtain any required build/activation coordination before refreshing operational artifacts. Unused package exports need not be kept after explicit scoped retirement. Installation, credentials and lifecycle belong in [deployment](deployment.md).

### Darwin/arm64 compile-only development check

`just check-darwin-arm64` cross-compiles all `./cmd/...` into `dist/local/checks/darwin-arm64`. It does not execute foreign binaries or replace packages/staged service-trial files. Compilation does not qualify arm64 hardware, runtime or services.

### Linux compile-only development check

- `just check-linux-agent`: cross-compile the agent and platform test binary to `dist/checks/linux-amd64/{hermes-agent,platform.test}` with `CGO_ENABLED=0`, `GOAMD64=v1`.
- `just check-linux-synthetic`: separately compile the synthetic application to `dist/checks/linux-amd64/hermes-synthetic`.

Neither recipe executes the output or produces a Linux persistent-service package. Linux observation/parser fixtures do not admit a Linux controller or connected worker; fixed-profile Kaggle authority is separate. Publication and deployment of these bytes require their own approval.

## Ordinary Python study example

`just check-python-study` checks [`examples/python-study`](../examples/python-study/README.md) in an isolated `uv run --no-project` environment with NumPy 2.3.5. It runs six ordinary Python calculation/CLI tests, then passes that environment's `sys.executable` through `HERMES_TEST_PYTHON_STUDY_INTERPRETER` to the controller's `TestPythonStudy` integration. The uv parent waits for the Go-test child, preserving the interpreter environment throughout the check.

Default Go tests skip this opt-in integration when the setting is absent; a configured broken interpreter fails. The integration uses a real native connected agent, application adapter and independent analytic validator. It does not copy an interpreter, install into a study environment or qualify Kaggle/LAN behavior. The ordinary study function has no Hermes imports. See [deployment](deployment.md#kaggle-qualification-boundary) for the separate live example's evidence.

## Synthetic fixtures and evidence

`cmd/hermes-synthetic` accepts `--manifest <fixture.json> --output <private-dir>`, optional `--delay-millis` and `--prepare-delay-millis` (each 0–60000 ms). `testdata/synthetic/manifest.json` is a one-unit sample. Its assignment clocks and delays are fixture values, not production policy.

| `failure` | Behavior |
|---|---|
| empty | Correct deterministic result |
| `exit_prepare` | Exit before ready |
| `exit_unit` | Exit on the first grant |
| `reject` | Well-formed, domain-incorrect result |
| `validator_error` | Controlled operational validator failure |

`cmd/hermes-synthetic-validator` uses the normal `--manifest`, `--root`, `--unit` interface. It verifies pinned identity and declared bytes, distinguishing `valid:false` from nonzero operational failure. Fixture files are at most 1 MiB. Closed files alone are not durable publication; the agent must ingest and journal before acknowledging `published`.

The contract tests compile and launch real fixture executables in private test directories. Controller/agent integration tests add loopback mTLS, real application/validator children, request replay, crash seams, start/drain races, retained results and recovery. Artifact tests cover no-replace publication, sync failures and process loss around publication boundaries. These do not certify power-loss durability, arbitrary descendants or target services.

[`examples/staged-workflow`](../examples/staged-workflow/README.md) exercises application-owned continuation. Its numerical fixture uses real native registration, accepted result references and independent validation to compute `14 → 55 → 91`; restart and explicit-stop cases preserve attempts/history. It is synthetic library integration, not production CLI, service-manager or cloud qualification.

`TestManagedCollectionCheckpointCancellation` uses a private synthetic SQLite database and the
normal controller DSN, without controller services, HTTP, application children or providers. Its
controls cover transaction cancellation, real deferred-foreign-key Commit failure, suspect-lease
discard and replacement-connection settings. Positive filename coverage uses spaces, `#`, `%`,
`+` and Unicode; literal `?` has encoding-only helper coverage, not qualification of an ambiguous
legacy raw-DSN root or its migration. Its deliberate rollback-error control does not qualify
an actual rollback-I/O failure, and discarding a connection is not proof of physical rollback or
close success. Use the focused recipe above with an explicit test-binary timeout; compilation and
outer-tool timeout/child ownership remain separate.

The fake managed provider is a controller-library fixture (`kaggle.FakeNativeDarwin`), not an alternate public backend. Its explicit non-dispatch/readiness guarantees must never be transferred to real Kaggle. Real-provider code uses exact-version/source/input correlation, retained original checkpoints and the release policies in [design](design.md#managed-finite-sessions).

For acceptance expectations, use [design's verification contracts](design.md#15-verification-contracts). For what was actually qualified, use [deployment](deployment.md), not old task journals or a count of passing tests.

## Documentation maintenance

Update the authoritative subject guide with the implementation. Keep the [plan](implementation-plan.md) limited to active/proposed work, dependencies, blockers and a short handoff. Remove completed task prose rather than copying it to another ledger; source control owns ordinary history. Preserve durable trial observations and design provenance only in the existing historical references linked from the [index](README.md).
