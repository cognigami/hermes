# Developing Hermes

This guide covers contributor setup, builds, tests, and generated outputs. Use [Operations](operations.md) for supported commands, [Application contracts](application-contracts.md) for integration, and [Design](design.md) for architecture. Tests use supplied synthetic inputs; they grant no deployment, provider, service, or study-data authority.

## Prerequisites

The module is `hermes`. `go.mod` and `Justfile` pin **Go 1.25.5**. Install Go and `just` on the development machine; target packages do not need them. Infrastructure builds use `CGO_ENABLED=0`.

The optional Python check needs `uv`, which provisions an isolated NumPy 2.3.5 environment. It does not install into an application environment. Native connected-agent integration requires supported Darwin host observations; Linux cross-compilation is not a substitute. A Linux finite worker does not require a Linux controller.

Controller SQLite uses `modernc.org/sqlite v1.44.3` (exercised SQLite 3.51.2). Controller SQL and durability belong beside the owning operation; the agent spool ledger is separate bookkeeping. Do not add another persistence authority for a hypothetical backend. No copied Dagu source or dependency is used.

## Build, lint and test

Use Pi's provided tools:

| Tool | Repository workflow |
|---|---|
| `build` | `Justfile` recipe `build`: compile `./cmd/...` with the pinned toolchain, `CGO_ENABLED=0`, and `-trimpath` into `dist/local/` |
| `lint [paths…]` | Format owned Go paths with gofmt, then run repository-wide `go vet ./...`; without paths, format `cmd` and `internal` |
| `test [paths…]` | Run the full Go suite or named repository-relative package directories, such as `internal/contracts` |
| `deps` | Add, remove, or update dependencies through `go.mod` and `go.sum` |

The recipes are also available as `just build`, `just lint [paths…]`, and `just test [paths…]`. For code changes, run build, lint, then test within the approved resource/lifecycle scope. Concurrent writers restrict formatting to owned paths; vet remains repository-wide. Documentation-only changes need content, link, and anchor review, not binary replacement or a cloud exercise.

If a generic Pi selector chooses another workflow, use the documented `just` recipes and report the mismatch. Do not add `goimports` or run an unpinned host toolchain merely to satisfy a selector. Run source gates at coherent writer checkpoints, not halfway through a caller/interface edit.

### Operationally configured build paths

`just build` replaces normal commands in `dist/local/`; it is not a separate staged release. When an operational process uses those paths, coordinate the canonical in-place build with its owner. Source tests, formatting, and vet may run first after actual resource headroom is established. Build waits for the controlled handoff. A scheduled drain time is not drain proof, and `GOMEMLIMIT` is not an RSS or host quota.

For an authorized **controller-only** native replacement, use `just build-controller-local`. It writes only `dist/local/hermes-controller` with the same toolchain, CGO, and trimpath settings; agent, client, and Linux outputs remain untouched. `just --dry-run build-controller-local` checks expansion, not compilation. Test-built commands do not establish that the normal output was built.

Invoke replacement only at the operational owner's current-generation managed closed/drained, positive-owned-exit handoff. Start the same-root replacement closed, verify configuration, then explicitly resume. Do not use full `build` when agent/client paths must stay unchanged. See [planned handoff](kaggle.md#live-managed-preparation-drain-and-exact-owner-recovery).

The Go 1.25.5 linker installation path can rename or copy; copy may unlink an existing output before writing. Neither an individual output nor the multi-command recipe is guaranteed an atomic release. A failed build can leave mixed, missing, or incomplete outputs. Do not run those commands during replacement or infer a running generation from the updated pathname. Keep the handoff closed until the complete build and ordinary verification succeed.

### Generated outputs and preservation

`dist/` is ignored generated/local material, not one interchangeable release directory:

| Path | Role |
|---|---|
| `dist/local/hermes`, `hermes-controller`, `hermes-agent` | Normal native client, controller, and agent command paths |
| `dist/local/hermes-synthetic*` | Rebuildable native application/validator fixtures |
| `dist/agent/<target>/`, `dist/controller/<target>/` | Explicit Darwin package exports with lifecycle assets and build/checksum metadata |
| `dist/local/checks/darwin-arm64/`, `dist/checks/linux-amd64/` | Compile-check outputs; an individual artifact may also have an approved operational role |
| `dist/service-trial/` | Trial exports, not normal command paths or a qualified rollback release |
| `dist/qualification/` | Retained qualification evidence |

These roles do not assert which ignored files currently exist. Do not recreate deleted exports merely to restore an old inventory or directory-hash baseline. Build only for a selected need.

Preserve immutable issued agent/scientific artifact identities, canonical artifact bytes, live/recoverable dependencies, and retained qualification observations/state. A future producer gets a new approved artifact identity; never change bytes behind an issued digest. A pathname alone identifies neither a running image nor an issued artifact.

Unused local exports may be removed only within an explicit operator-approved retirement scope. Age, duplicate names, and ignored status do not establish disuse. Duplicate historical binaries need not be archived merely because they once existed, but cleanup must not rewrite retained evidence or delete installed state, credentials, original recoverable roots, or required artifacts. Do not copy `dist/local` or `dist/checks` into frozen binary directories or invent a parallel release process.

### Focused controller checks

For uncached feedback, use the documented name filter:

```sh
just test-controller '^TestRunValidatorsCancellationCommitContract$'
just test-controller '^TestManagedCollectionCheckpointCancellation$' 10s
```

The optional second argument sets the **test-binary** timeout, not compilation or the invoking tool's wait. Omission or an empty value preserves the effective Go/`GOFLAGS` default. An invoking-tool timeout alone does not prove child exit. Pattern `.` selects the complete controller package; a focused filter or timed-out full run is not full-suite success. If splitting package groups, account for every package.

The representative metadata workload is:

```sh
just test-controller '^TestController(RepresentativeMetadataHasNoPayloadOpens|MetadataResponsiveDuringTransferValidationAndScan)$'
```

It checks metadata-only payload-open attempts separately from transfer/validation responsiveness. Its synthetic bounds are not production latency SLOs.

## Repository map

| Path | Responsibility |
|---|---|
| `cmd/hermes/` | Operator client, finite transport, and private archive retrieval |
| `cmd/hermes-controller/` | Startup, frozen local configuration, and offline administration |
| `cmd/hermes-agent/` | Connected/finite execution, registration, and retained-spool recovery |
| `cmd/hermes-synthetic*` | Synthetic application and validator executables |
| `internal/contracts/` | Versioned records, executable protocol, validation, and immutable identities |
| `internal/controller/` | SQLite authority, scheduling, resources, validation, workflows, managed sessions, and trusted operations |
| `internal/controllerhttp/` | Inbound authentication, routing, bounded decoding, and response IO over a concrete controller |
| `internal/controllerclient/` | Shared concrete HTTPS/mTLS client, protocol errors, and response-Close origin |
| `internal/controller/kaggle/` | Provider transport, input staging, and notebook source generation |
| `internal/agent/` | Journal, start/control gates, execution, delivery, finite exchange, and spool accounting |
| `internal/artifacts/` | Verified immutable publication and streaming access |
| `internal/platform/` | Build/target identity, owned-process handling, and resource observations |
| `internal/operatoractions/` | Private advisory download/cancellation request files |
| `internal/packaging/`, `deploy/` | Package assembly, service assets, and synthetic lifecycle fixtures |
| `examples/`, `testdata/` | Small integrations and supplied synthetic/numerical fixtures |
| `docs/` | Maintained guides; selective history in `archive/`, ignored working material in `design/` |

Tests generally live beside their owning package. Keep SQL near its transaction, provider detail in the Kaggle adapter, and application calculation/selection outside Hermes. Agent-backed finite mode reuses agent execution/result contracts, not another runner.

### HTTP test scenarios

HTTP owns authentication, method/role checks, bounded framing, and response IO. Controller operations own transactions, replay namespaces, and exact stored outcomes. The `internal/controllerhttp` package tests pure transport helpers; controller-private SQL/fault scenarios remain in controller test bodies behind explicit per-invocation `HTTPConstructors`, including reopened authorities and transitive fixture helpers. Pure operation tests stay controller-local and need no network constructor.

This bridge is test-only, not an application fixture API. It supplies no mutable global factory, production test flag, database accessor, or reverse transport import. Preserve subprocess test names such as `TestMetadataCrashHelper`; each helper receives fresh constructors. See [controller boundaries](design.md#controller-operation-boundaries).

## Target builds

### Explicit Darwin packages

```sh
just build-agent darwin amd64
just build-controller darwin amd64
# Select arm64 explicitly for that target.
```

Both target arguments are mandatory. Only `darwin/amd64` and `darwin/arm64` packages are supported. Outputs go to `dist/agent/<goos>-<goarch>/` and `dist/controller/<goos>-<goarch>/`, with the executable, lifecycle assets, `build-info.txt`, and `SHA256SUMS`. Builds pin `CGO_ENABLED=0`, `GOAMD64=v1`, and `GOARM64=v8.0`. Optional `HERMES_VERSION` defaults to `dev` and accepts letters, digits, `.`, `_`, `+`, and `-`; metadata retains VCS revision/dirty state.

Recipes may replace known package files. Preserve operational dependencies and coordinate before refreshing them. Artifacts are not target/service qualification. Installation, credentials, and lifecycle belong in [Installation](installation.md).

### Compile-only checks

- `just check-darwin-arm64` compiles all `./cmd/...` into `dist/local/checks/darwin-arm64/`; it neither executes foreign binaries nor replaces service packages/trial files.
- `just check-linux-agent` compiles `hermes-agent` and `platform.test` into `dist/checks/linux-amd64/` with `CGO_ENABLED=0`, `GOAMD64=v1`.
- `just check-linux-synthetic` separately compiles `hermes-synthetic` into that Linux directory.

These are compile-only checks, not Linux controller/connected-worker admission, target execution, persistent-service qualification, or containment proof. Publishing/deploying their bytes requires separate approval.

## Ordinary Python study example

`just check-python-study` runs [`examples/python-study`](../examples/python-study/README.md) in an isolated `uv run --no-project` environment with NumPy 2.3.5. It runs the ordinary Python calculation/CLI tests, then passes that environment's `sys.executable` as `HERMES_TEST_PYTHON_STUDY_INTERPRETER` to `TestPythonStudy`. The uv parent waits for its Go-test child, keeping the interpreter environment alive.

Default Go tests skip this opt-in integration without the setting; a configured broken interpreter fails. The integration uses a real native connected agent, application adapter, independent analytic validator, and loopback mTLS. It constructs the controller and agent through library calls; it does **not** execute the public Getting Started CLI sequence. It copies no interpreter, changes no study environment, and qualifies neither Kaggle nor LAN. The calculation has no Hermes imports.

## Synthetic fixtures and evidence

`cmd/hermes-synthetic` uses `--manifest <fixture.json> --output <private-dir>`. Optional `--delay-millis` and `--prepare-delay-millis` are each bounded to 0–60000 ms. `testdata/synthetic/manifest.json` is a one-unit sample; its clocks and delays are fixture values, not production policy.

| `failure` | Behavior |
|---|---|
| empty | Correct deterministic result |
| `exit_prepare` | Exit before ready |
| `exit_unit` | Exit on first grant |
| `reject` | Well-formed, domain-incorrect result |
| `validator_error` | Controlled operational validator failure |

The synthetic validator uses normal `--manifest`, `--root`, and `--unit` arguments, checks pinned identity/declared bytes, and distinguishes domain `valid:false` from nonzero operational failure. Fixture files are bounded to 1 MiB. Closed output files alone are not durable publication; ingestion and journaling precede `published`.

Contract tests launch real fixture executables in private test directories. Controller/agent tests add loopback mTLS, request replay, crash seams, drain races, retained results, and recovery. Artifact tests cover no-replace publication, sync failures, and process loss. These do not certify power-loss durability, arbitrary descendants, or target services.

Fixture assertions should use durable barriers, not transient scheduler phases. Preserve successful prefixes while checking remaining failure scopes. Acceptance/quiescence can precede consumption of FINAL ACK; owned teardown may join several cancellations. Use the existing pure-cancellation-tree contract so mixed independent failures stay visible, rather than a broad `errors.Is` cancellation check.

`TestManagedCollectionCheckpointCancellation` uses private synthetic SQLite and the normal DSN. It exercises cancellation, a real deferred-foreign-key Commit failure, suspect-lease discard, and replacement-connection settings—not actual rollback-IO failure or physical rollback/close proof. Filename coverage includes spaces, `#`, `%`, `+`, and Unicode; literal `?` has encoding-helper coverage, not migration qualification of an ambiguous legacy raw-DSN root.

The fake managed provider is a controller-library fixture, not another public backend. Its non-dispatch/readiness guarantees do not transfer to real Kaggle. Packaging fixtures stub launchd/privilege; privileged [service-trial staging](#service-trial-staging) is separate.

The [staged-workflow example](../examples/staged-workflow/README.md) demonstrates designated-decision continuation. Its numerical library fixture validates `14 → 55 → 91`, restart, and explicit stop; it is not production CLI/service/cloud evidence. Normal `./cmd/...` builds do not build `./examples/staged-workflow`; the Justfile has no dedicated recipe for it. A separately selected example build and controller-local adapter approval are prerequisites, not an implied artifact of `just build`.

### Service trial staging

`just stage-service-trial goos goarch settings` builds/assembles packages, supplied `trial-config.json`, checksums, helper/client/synthetic binaries, and optional config. It does not install or invoke sudo. It refreshes package exports, so obtain any required output coordination first. Only literal `@ROOT@` substitution is supported; fixture root/TLS/listen/worker/session/runtime flags cannot be overridden. The internal `approved` field detects incomplete staging, not operator permission.

`internal/packaging/testdata/service-trial/{main.go,run.sh}` is test-only tooling, not a product daemon or public credential setup helper. Any actual trial needs separate host/account/resource/lifecycle authority and a fresh isolated protected root. Never use a running study as a fixture or turn a sandbox denial into another execution path.

Use the [project README](../README.md#capabilities-and-evidence) for tested coverage and [project history](archive/project-history.md) for significant retained observations. Source review, compilation, synthetic checks, upstream transport, installed service trials, and scientific acceptance are different evidence.

## Documentation maintenance

Update the authoritative subject guide with the change. Keep proposals, task progress, and review notes in ignored `docs/design/`; do not create a tracked engineering-status ledger. Required contracts and unique durable evidence belong in maintained guides or the selective Hermes archive. Source control owns ordinary change history. The [documentation index](README.md) defines subject ownership.
