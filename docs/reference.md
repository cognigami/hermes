# Command and configuration reference

This guide defines the supported `hermes`, `hermes-controller`, and `hermes-agent` command surface. [Operations](operations.md) explains when to use it; [Kaggle](kaggle.md) covers managed CPU procedures. Application-authored submissions, candidates, validators, and continuation records belong in [Application contracts](application-contracts.md).

Internal controller methods and HTTP routes used by these commands are not additional supported operator interfaces.

## Command conventions

```text
hermes [TLS flags] COMMAND ARGUMENTS
hermes-controller [service flags]
hermes-controller ADMIN-COMMAND [local flags] [ARGUMENTS]
hermes-agent [connected flags]
hermes-agent SUBCOMMAND [local flags] [ARGUMENTS]
```

Flags use Go's flag syntax: `--name value`, `--name=value`, or single-dash equivalents. Boolean flags use `--name` or `--name=false`, not a following positional `false`. Flag parsing stops at the first positional argument. Put `hermes` TLS flags **before** the command, and administrative/subcommand flags **after** that command but before its positional arguments. Repeated `--validator-arg` and `--runtime-arg` values are literal, ordered argv elements; use `--runtime-arg=-B` for a leading dash. No shell expansion occurs inside argv arrays.

Unless stated otherwise:

- JSON records use `schema_version: 1`. Strict metadata decoding rejects unknown fields, duplicate keys (including case aliases), trailing JSON values, nesting beyond 64, and documents over 1,048,576 bytes. Use the documented lowercase field names.
- IDs are nonempty strings of at most 256 bytes without NUL, CR, or LF where the corresponding validator requires an ID. Digests are 64 lowercase hexadecimal SHA-256 characters. A digest is not an artifact's path.
- Resource quantities are nonnegative signed 64-bit integers. `cpu_milli` uses 1,000 units per CPU; memory and spool quantities are bytes. Allocation quantities must be positive. A capacity estimate is not hard-enforcement proof.
- Timestamps are JSON RFC 3339 strings. Durations ending in `_millis` or `_seconds` are integer milliseconds or seconds; duration flags accept Go duration syntax such as `30s` or `1h`.
- An omitted optional field does not assert a positive fact. Go JSON outputs may encode an uninitialized slice as `null`; do not interpret that as an unknown count unless the field's contract says so. Fields tagged for omission disappear when empty. Required explicit booleans and clock-field rules are called out below; JSON decoding does not make every scalar explicitly required.
- Success writes one JSON value plus a newline to stdout, except commands documented as silent, text, or NDJSON. Errors go to stderr and exit nonzero. Recovery/import commands can emit a receipt **and** fail. Read both the receipt and exit status.
- A connection failure, timeout, interrupted stream, or missing acknowledgment does not prove a mutation failed. Retain the original request and repeat its exact typed body and request ID where replay is supported. Do not invent a replacement ID to bypass uncertainty.

The normal controller client requires HTTPS with TLS 1.3 or later, a server CA, and a client certificate/key. Operator certificates use common name `operator`; worker certificates use `worker:<permitted worker ID>`. Metadata requests have a 10-second client timeout; explicit log and archive reads have the separate limits below. CLI output is not a compatibility promise for private storage formats.

## Hermes controller

### Service flags

| Flag | Type; default | Meaning and restrictions |
|---|---|---|
| `--version` | bool; `false` | Print [build information](#build-and-local-inspection-responses) and exit before service configuration is read. No host qualification. |
| `--root` | string; empty | Required state root. A relative service root is resolved to an absolute path; administrative commands require an absolute existing root. One controller authority per root. |
| `--listen` | string; `127.0.0.1:8443` | HTTPS listen address. |
| `--ca`, `--cert`, `--key` | strings; empty | Required client CA and server certificate/key files. Normal service loading does not impose the managed-service absolute-path rule on these flag values. |
| `--workers` | string; `synthetic-local` | Comma-separated permitted connected worker IDs; values are not whitespace-trimmed by the flag parser. Fixed managed CPU identities are controller-derived separately. |
| `--validator` | string; empty | Required absolute validator executable. |
| `--validator-arg` | repeated string; none | Literal validator arguments, after the executable. NUL is rejected. |
| `--runtime-id`, `--validator-id` | strings; `synthetic-v1` | Application identities accepted by this controller. Defaults name a fixture, not arbitrary runtime approval. |
| `--profile-id` | string; `synthetic-local` | Configured native profile identity, which must agree with policy and agent configuration. |
| `--resource-policy` | string; empty | Required JSON file containing a **bare** [ResourcePolicy](#resource-policy), not a policy-update request. |
| `--workflow-adapter-config` | string; empty | Optional local [adapter approval](#application-and-validator-configuration). Omission starts no workflow adapter loop. |
| `--finite-runtime-config` | string; empty | Optional controller finite-runtime approval envelope. Omission does not restore a previous instance's approval; already sealed bundles remain usable. |
| `--kaggle-cpu-planning-config` | string; empty | Optional [planning approval](#kaggle-planning). Omission grants no fresh CPU planning approval. |
| `--kaggle-cpu-service-config` | repeated string; none | Up to 64 absolute [service configuration](#kaggle-service-configuration) files. Each entry is frozen at startup. |
| `--kaggle-log-interval` | duration; `1h` | Automatic log observation interval; `0` disables it, negative values fail. Explicit `managed-logs` remains separate. |
| `--managed-preparation-closed` | bool; `false` | Start with all managed advancement and fresh CPU seals closed. Persisted closed intent also closes a replacement. Native work and validation remain enabled. |
| `--max-artifact-bytes` | int64; `1048576` | Individual artifact limit, 1–9,223,372,036,854,775,806 bytes. Resource-policy admission still applies. |

Service flags and local approval files are read at startup, not hot-reloaded. Restart under the lifecycle procedure to change them. Policy updates have a live command; managed admission has a fenced live command. Neither changing a local file nor restarting rewrites already-issued assignments, clocks, finite bundles, source pins, or accepted results. If the startup policy names a known historical revision with the same typed contents, startup keeps a newer persisted head. An unknown older revision or changed contents for an existing revision fails; startup never rolls the head back.

The public service flags do not configure assignment clocks, execution-attempt limits, or controller concurrency directly. Connected native assignments normally omit execution clocks; ordinary execution has a base two-attempt limit. Candidate validation has a separate base three-attempt limit.

### Local administrative commands

These dispatch before normal service/TLS configuration and do not start a controller service.

| Syntax | Input and output |
|---|---|
| `hermes-controller check-quiescence --root ROOT` | Read-only stopped-root snapshot; prints controller local-quiescence JSON, including on inspection failure. Failure is nonzero. |
| `hermes-controller cpu-template-digest /absolute/service.json` | Reads only the named bounded regular configuration file; requires schema 1 and a standing entry. Prints one lowercase digest and newline. Excludes the value of `recovery_only` from the fingerprint. Does not read credential contents, contact a provider, or validate startup readiness. |
| `hermes-controller preparation-inspect --root ROOT [--owner OWNER \| --after CURSOR]` | Offline preparation inventory; owner selection and cursor are mutually exclusive. Prints a page, not an unbounded inventory. |
| `hermes-controller preparation-cancel-upload --root ROOT REQUEST.json` | Offline, exact recorded upload cancellation. May perform its one bounded remote DELETE; it is not a read-only command. See [preparation requests](#preparation-requests). |
| `hermes-controller preparation-retire --root ROOT REQUEST.json` | Offline, proof-gated pre-submit retirement. No provider submission, new execution, or generic uncertainty clearing. |

`ROOT` must be an existing absolute real controller directory. Offline operations require the controller authority lock and a supported committed metadata snapshot; mutation also refuses retained active managed operations or unproven children. A stopped parent is not proof its children exited. Offline cancellation/retirement can print a valid receipt and return nonzero; preserve it.

## Hermes agent

### Native agent configuration

Connected mode is `hermes-agent [flags]`; it has no `run` subcommand.

| Flag | Type; default | Meaning and restrictions |
|---|---|---|
| `--version` | bool; `false` | Print build information without opening the spool or reading TLS files. |
| `--root` | string; empty | Required spool root, held under the host lock. Use a stable root across recovery; do not clear it. |
| `--worker` | string; `synthetic-local` | Stable permitted worker identity. |
| `--host-id` | string; empty | Stable approved host; empty defaults to the worker ID. |
| `--session` | string; empty | Required provisioned execution session. Reuse the original session for retained recovery. |
| `--runtime` | string; empty | Required absolute application executable. |
| `--runtime-arg` | repeated string; none | Literal argv elements, after the executable; NUL is rejected. |
| `--runtime-id` | string; `synthetic-v1` | Pinned application runtime identity. |
| `--profile-id` | string; `synthetic-local` | Approved application profile identity. |
| `--url` | string; `https://localhost:8443` | Controller HTTPS URL. |
| `--ca`, `--cert`, `--key` | strings; empty | Required server CA and original worker certificate/key. |
| `--max-artifact-bytes` | int64; `1048576` | Positive individual artifact bound below MaxInt64; must agree with the original approved deployment. |
| `--synthetic-backend` | bool; `false` | Explicit synthetic infrastructure behavior; needs policy approval and does not qualify native enforcement. |
| `--synthetic-memory-bytes` | int64; `0` | Nonnegative simulated demand; positive demand requires the synthetic backend. |
| `--synthetic-stop-phase` | string; `unit` | Synthetic stop phase: `prepare` or `unit`. |

There is no public connected-mode `--max-concurrent` flag; local active-assignment capacity is bounded at 64 and policy admission can be narrower. Restarting with new argv is not authority to rerun a retained uncertain assignment. Original native omitted-clock work requires controller attestation and matching local admission; zero-shaped metadata alone is not permission.

### Finite and recovery subcommands

| Syntax | Behavior and stdout |
|---|---|
| `hermes-agent register [flags]` | Real native finite-host registration only; observes inventory without polling or launching an application. Prints a HostBudget. |
| `hermes-agent finite-run [flags]` | Executes the original sealed bundle against independent local runtime approval. Silent on success; writes the finite exchange/publication on disk. |
| `hermes-agent finite-ack --root ROOT --ack ACK.json` | Applies a genuine finite import acknowledgment to retained originals. Silent on success. |
| `hermes-agent check-quiescence --root ROOT` | Read-only local snapshot; prints agent local-quiescence JSON. Non-`quiescent` state exits nonzero. |
| `hermes-agent recover-terminated [flags] CONFIRMATION.json` | Delivers retained original connected-native results after externally established termination. No runtime, poll, registration, or resume flags. Prints a recovery receipt when available, even if delivery later fails. |

The finite parser shares these flags; use only the fields applicable to the selected command:

| Flag | Default | Applicability |
|---|---|---|
| `--root` | empty | Absolute host state root; required for all finite commands. |
| `--worker`, `--session` | empty | Required provisioned identities for `register` and `finite-run`. |
| `--host-id` | empty | Defaults to worker ID. |
| `--bundle` | empty | Absolute immutable input directory for `finite-run`; blobs remain here. Default metadata is `bundle.json` in this directory. |
| `--bundle-metadata` | empty | Separate sealed metadata file, fixed Kaggle mode only. Does not change the blob root. |
| `--publication-root` | empty | Dedicated compact publication directory, fixed Kaggle mode only; physically disjoint from private state. Omission preserves the normal `exchange/<bundle ID>` output. |
| `--approved-runtimes` | empty | Required finite-run JSON **array** of agent runtime bindings, not the controller approval envelope. |
| `--approved-kaggle-cpu-profile` | empty | Upfront bare KaggleCPUProfile for fixed mode, not observed inventory. |
| `--memory-diagnostics-version` | `0` | `finite-run` fixed Kaggle only: `0` disables; `1` produces the optional v1 sidecar. Other values fail. |
| `--ack` | empty | Genuine controller import-acknowledgment file for `finite-ack`. |
| `--max-concurrent` | `64` | Finite local process bound, 1–64; explicit 0 also selects 64. Resource admission still applies. |
| `--max-artifact-bytes` | `1048576` | Positive int64 below MaxInt64. |
| `--url`, `--ca`, `--cert`, `--key` | normal client defaults | Used for `register`, not offline execution. `register` rejects Kaggle profile, separate metadata, and compact-publication flags. |
| `--synthetic-backend`, `--synthetic-memory-bytes`, `--synthetic-stop-phase` | `false`, `0`, `unit` | Same synthetic restrictions as connected mode. |

Finite commands reject positional arguments. Kaggle sessions do not register observed native inventory. Registered native finite export always requires bounded execution clocks.

`recover-terminated` accepts `--root` (required absolute existing stopped agent root), `--url` (default controller URL), `--ca`, `--cert`, `--key`, `--max-artifact-bytes` (default 1,048,576), and `--timeout` (positive duration, default `1m`). The timeout bounds administrative delivery; it does not renew execution rights. Its confirmation file is a bounded nonsymlink regular file; see [native termination confirmation](#native-termination-confirmation).

## Hermes

### Client flags and command index

All `hermes` commands take `--url` (default `https://localhost:8443`), `--ca`, `--cert`, and `--key` before the command. The last three default to empty and must identify the operator's TLS files. These commands have positional arguments, not per-command flags.

| Command and arguments | Input / output |
|---|---|
| `artifact-put FILE` | Hash and upload file bytes; print Artifact `{digest,size,media_type}` with media type `application/octet-stream`. No assignment-credit semantics. |
| `submit MANIFEST.json` | Application Submission; print acknowledgment with `run_id`. See Application contracts. |
| `status RUN` | Print aggregate run status. |
| `unit-status RUN UNIT` | Print localized UnitStatus, including request-fencing token. |
| `unit-repair REQUEST.json` | Exact inspected scheduling repair or terminal-finite overlap consent; print resulting UnitStatus. |
| `validation-retry REQUEST.json` | Retry one retained operationally failed candidate's validation; print resulting UnitStatus. Not recomputation. |
| `resource-status HOST` | Print host budget, reservation, and observation view. |
| `resource-policy [REQUEST.json]` | No file: print current bare policy. File: revision-checked replacement; print received acknowledgment. |
| `control REQUEST.json` | Run/worker drain or resume intent; print ControlStatus (`intent_persisted`). |
| `control-status run:ID` or `control-status worker:ID` | Print current control progress. |
| `lost-spool REQUEST.json` | Positive termination **and** irrecoverable spool-loss resolution; print received acknowledgment. |
| `workflow-register REQUEST.json` | Application workflow registration; print WorkflowStatus. Does not approve an executable. |
| `workflow-control REQUEST.json` | Revision-checked workflow stop/resume; print WorkflowStatus. |
| `workflow-status ID` | Print WorkflowStatus. |
| `finite-export REQUEST.json DIRECTORY` | Seal bounded registered-native finite work; copy input exchange into operator staging; print FiniteBundleEnvelope. No managed-host quota on this transport directory. |
| `finite-import DIRECTORY` | Upload original exchange output and merge/persist `ack.json`. Print FiniteImportAck once available, including on a later error; inspect the exit status. |
| `kaggle-cpu-plan REQUEST.json DIRECTORY` | Seal fixed CPU work and copy input exchange; print FiniteBundleEnvelope. Planning/transport staging only, not provider launch. |
| `managed-preparation-status` | Print current admission fence and active-operation count. |
| `managed-preparation-control REQUEST.json` | Fenced close/open; print current admission status. |
| `managed-preparation-handoff REQUEST.json` | Requires `closed:true`; close, wait for same-generation drain, and reconfirm the original close. Progress goes to stderr, final JSON to stdout. No handoff expiry. Interruption does not reopen admission. |
| `preparation-inspect OWNER` | Print live PreparationInspection for one exact owner, including admission fence. |
| `preparation-retire REQUEST.json` | Live fenced pre-submit retirement; print receipt. Different from the offline controller command's root scope. |
| `managed-status OWNER` | Print legacy managed-owner JSON. |
| `managed-terminal-status OWNER` | Print opt-in terminal-kind projection. |
| `managed-failure-status OWNER` | Print notebook-level classified failure projection. |
| `managed-memory-status OWNER` | Print cached optional memory projection. |
| `managed-logs OWNER` | Explicit bounded read of exact verified execution logs; NDJSON, not one JSON array. |
| `request-download OWNER DESTINATION ACTION_FILE` | Save/merge a local advisory exact-version download action; print text with notebook, version, destination, and action-file path. If all original FINAL inventories have ingressed, print `No download request: all original final inventories already ingressed.` and create no action. |
| `download-output ACTION_FILE ACTION_ID LIMITS.json` | Retrieve and validate exact-version output archive into a new private action directory; print archive-result JSON. Does not import or resolve the action. |

Managed owner arguments are bounded single path segments (at most 256 bytes; no slash, NUL, CR, or LF). The CLI has no generic command to retrieve a canonical accepted Candidate manifest or native result bytes. `unit-status` exposes acceptance identity, not `Candidate.files`. Managed archive retrieval is not a native result-export substitute.

## Resource policy

The startup file and `resource-policy` read response contain this bare object. All quantities below are illustrative, not production allowances:

```json
{
  "schema_version": 1,
  "revision": 1,
  "controller_host_id": "local-host",
  "hosts": [
    {
      "host_id": "local-host",
      "worker_id": "synthetic-local",
      "limits": {"cpu_milli": 4000, "memory_bytes": 2147483648, "spool_bytes": 2147483648},
      "baseline": {"cpu_milli": 100, "memory_bytes": 67108864, "spool_bytes": 67108864},
      "max_assignments": 1
    }
  ],
  "profiles": [
    {
      "id": "synthetic-local",
      "allocation": {
        "resources": {"cpu_milli": 1000, "memory_bytes": 268435456, "spool_bytes": 268435456},
        "exclusive": false,
        "requires_hard_tree_memory": false
      },
      "conservative": true
    }
  ],
  "transfer_slots": 1,
  "validator_slots": 1,
  "transfer_reservation": {"cpu_milli": 100, "memory_bytes": 16777216, "spool_bytes": 16777216},
  "validator_reservation": {"cpu_milli": 1000, "memory_bytes": 268435456, "spool_bytes": 268435456},
  "allow_synthetic_backend": false
}
```

| Field | Type, requirement, and meaning |
|---|---|
| `schema_version`, `revision` | Integers; 1 and positive revision. Existing revisions are immutable. |
| `controller_host_id` | ID naming one approved host; live replacement cannot change this binding. |
| `hosts` | 1–64 unique HostApproval objects. |
| Host `host_id`, `worker_id` | Required host ID; optional worker ID. Nonempty worker bindings are unique and one-to-one, and existing host/worker bindings are immutable. Omit worker for a controller-only host. |
| Host `limits`, `baseline` | ResourceVector objects; baseline must fit limits. No inferred machine-size default. |
| Host `max_assignments` | Integer 1–64 at installation. |
| `profiles` | 1–64 unique profile IDs. Each has `id`, `allocation`, and `conservative` (bool; omitted means false). |
| Allocation `resources` | Positive CPU, memory, and spool ResourceVector. |
| Allocation `exclusive`, `requires_hard_tree_memory` | Booleans; omitted means false. Hard-tree memory cannot be granted by an unknown backend. Fixed Kaggle rejects hard-tree enforcement and multi-member exclusive allocation. |
| Profile `conservative` | Required for placement when a unit has no explicit minimum; false does not imply a default minimum. |
| `transfer_slots`, `validator_slots` | Integers 1–16. |
| `transfer_reservation`, `validator_reservation` | Nonnegative per-slot controller overhead vectors. Newly installed revisions require positive validator CPU. Historical same-revision metadata remains compatible with the older validation rule. |
| `allow_synthetic_backend` | Bool; omitted means false. Infrastructure simulation approval, not enforcement qualification. |

A live update wraps the entire replacement policy. The following is a **shape fragment**, not a complete request:

```text
{"schema_version":1,"request_id":"policy-update-2","expected_revision":1,"policy":<complete bare policy with revision 2>}
```

`expected_revision` must equal the current head; `policy.revision` must be strictly greater. The update is transactional and replayed before fresh revision checks. New admission sees the new policy; issued allocations and their policy revisions remain frozen. On restart, the current policy or an unchanged known historical startup policy is accepted; a known older startup file does not overwrite the newer persisted head. An unknown older revision or changed historical contents fails. Controller baseline plus configured overhead must fit both approved and observed capacity.

## Application and validator configuration

The controller's `--validator` and the agent's `--runtime` approve local argv directly. They are independent approvals, not fields supplied by a remote submission. See [Application contracts](application-contracts.md) for the executable environment, message exchange, validator input/verdict, Submission, and workflow records.

### Workflow adapter approval

`--workflow-adapter-config FILE` reads one object:

| Field | Type and bounds; no implicit positive defaults |
|---|---|
| `schema_version` | Integer 1. |
| `contract` | Nonempty ID, at most 256 bytes, no NUL/CR/LF. |
| `runtime_digest` | Lowercase SHA-256 of the approved executable. |
| `argv` | Nonempty array of non-null strings; first is an absolute executable path; no element contains NUL. |
| `timeout_millis` | Positive int64 representable as a Go duration: at most 9,223,372,036,854 milliseconds. |
| `max_metadata_bytes` | Integer 1–1,048,576. |
| `max_log_bytes` | Integer 1–65,536. |

The executable is verified/copied at the workflow boundary. Registration cannot approve it. Configuration changes require restart and do not replace registered identities or accepted stage data.

### Finite runtime approval

Controller `--finite-runtime-config` reads `{ "schema_version": 1, "approved_runtimes": [...] }`. The array must be present and has at most 64 entries; an empty array grants no new runtime. The file must be regular. The planning envelope uses the same descriptor array separately.

Each descriptor contains `runtime` (ID), `goos`, `goarch`, `isa_baseline` (nonempty IDs), `executable` (Artifact), and optional `support` (up to 1,024 Artifacts). Native finite approval requires the configured runtime and target `darwin/amd64/v1` or `darwin/arm64/v8.0`; fixed CPU requires `linux/amd64/v1`. Descriptor identities must be unambiguous, and executable/support artifacts must already be durable in the controller catalog at startup. Descriptors describe bytes; they do not approve an argv.

Agent `--approved-runtimes` instead reads a bare array of bindings:

```text
[{"reference":<complete FiniteRuntimeRef>,"argv":["/absolute/executable","literal argument"],"support_paths":{"<support digest>":"/absolute/support/file"}}]
```

This is a **shape fragment**. `reference` must match the sealed runtime descriptor; local argv and support-file bytes are independently approved and verified. The first argv element is absolute. `support_paths` maps descriptor digests to provisioned files; it is optional only when no support mapping is needed. A bundle cannot select arbitrary installed executables. Controller and agent approval shapes are not interchangeable.

## Operator requests

A mutation's stable `request_id` belongs to its original typed body. Exact replay returns the committed outcome before fresh state checks for ordinary stored mutations; changed bodies conflict. Replayed status-bearing outcomes can be historical snapshots—use a fresh observational command for current state. Managed admission and upload cancellation have narrower replay rules below.

### Run and worker control

`control` accepts `schema_version`, `request_id`, `target_kind` (`run` or `worker`), `target_id`, `expected_revision` (integer ≥0), `action` (`drain` or `resume`), and `terminate_at` (timestamp). `drain` requires a nonzero finite cutoff. On `resume`, the timestamp does not extend or remove any original assignment's cutoff. A fresh target starts at revision 0; successful mutation increments it.

Drain pauses new issuance and sends a grant barrier/shortened cutoff to existing assignments. It does not prove delivery, FINAL, child exit, or provider cancellation. Resume reopens target issuance; it never renews issued work. `control` returns `intent_persisted`; query `control-status` to observe progress.

### Lost spool

`lost-spool` contains `schema_version`, `request_id`, `assignment_id`, `worker_id`, `session_id`, `spool_irrecoverably_lost:true`, `execution_terminated:true`, `evidence_kind`, and `reason` (nonempty, at most 4,096 bytes). Evidence kind must be `operator_exact_execution_terminated` or `operator_confirmed_machine_shutdown`.

Both positive assertions are required, bound to the original assignment. This is not retained-spool recovery. The received ACK records resolution, not scientific acceptance, an attempt refund, or a general retry grant.

### Unit repair and validation retry

Both requests contain:

| Field | Requirement |
|---|---|
| `schema_version`, `request_id` | 1 and stable request ID (nonempty, at most 256 bytes). |
| `run_id`, `unit_id` | Original bounded IDs. |
| `spec_digest` | Exact original immutable specification digest. |
| `expected_inspection_token` | Exact `unit-status.inspection_token`; changed stored facts cause a conflict. Elapsed time alone does not change this token. |
| `grant_attempts` | Integer 0 or 1. Default zero if omitted; not a replacement total. |
| `reason` | Nonempty string, at most 4,096 bytes. |

`unit-repair` additionally accepts `minimum` (optional nonnegative ResourceVector), `require_exclusive` (bool, default false), and `terminal_finite_overlap` (optional object). Ordinary repair requires no acceptance, no outstanding owners, no retained candidates, a recognized scheduling blocker, remaining/granted attempts, and a fitting approved profile. Minimums and exclusivity only rise. It does not clear domain rejection, rewrite specifications, or discard retained validation.

`validation-retry` instead requires `candidate_digest`. Its complete request shape is:

```json
{
  "schema_version": 1,
  "request_id": "retry-validator-1",
  "run_id": "example-run",
  "unit_id": "example-unit",
  "spec_digest": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
  "expected_inspection_token": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "candidate_digest": "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
  "grant_attempts": 1,
  "reason": "Pinned validator configuration repaired; original failed candidate retained"
}
```

The IDs/digests above are illustrative, not observed facts. The exact candidate must be `operational_failed`, its automatic validation attempts exhausted, the original runtime/validator configured, and old validator exit/scratch cleanup proven. The grant adds at most **one validator attempt**, not one application execution. It retains counters, raw blobs, ownership, and verdict history. A domain rejection cannot become an operational retry.

`terminal_finite_overlap` has `accept_duplicate_execution:true`, `owners` (1–1,024 exact `{assignment_id,assignment_digest}` entries, no duplicates), and optional `renewal` with `predecessor_request_id`, `consumed_assignment_id`, and `retired_owner_id`. It must use `grant_attempts:0`, omit `minimum`, and leave `require_exclusive:false`. The owners must cover the full outstanding set, not legacy `owner`. This permits one additional admitted attempt under the [terminal-finite overlap proof gates](kaggle-adapter-design.md#explicit-terminal-finite-overlap-consent); it neither retires originals nor refunds/grants attempts. Renewal must name the exact consumed predecessor and independently retired owner; it is not generic reapproval.

### Managed admission

`managed-preparation-control` and `managed-preparation-handoff` accept:

```text
{"schema_version":1,"request_id":"close-1","generation":"<observed generation>","expected_revision":0,"closed":true}
```

This is an illustrative request shape. `generation` comes from the current status; `expected_revision` is required and non-null, integer ≥0; `closed` is required and non-null. Handoff accepts only true. The scope is exactly `all_managed_advancement_and_fresh_cpu_seals`, not native issuance, validator work, lower ingress, or a provider kill.

Same-generation exact replay returns **live** drain counts only while the original durable intent is still current. It cannot undo a later resume or be replayed across a replacement generation. Close intent survives restart; process-local generation, revision, and active counts do not establish that an old generation drained. Use the [planned handoff procedure](kaggle.md#live-managed-preparation-drain-and-exact-owner-recovery), then verify the same-root replacement is closed before explicit resume.

### Preparation requests

Both retirement forms accept `schema_version:1`, `request_id`, `owner_id`, `expected_inspection_token`, and `reason` (nonblank UTF-8, at most 4,096 bytes, no NUL). Owner IDs cannot contain slash or backslash. The token binds the original inspected preparation facts.

Live `hermes preparation-retire` additionally **requires** `managed_generation` and `managed_revision` (integer ≥0), copied from live inspection. Offline retirement must omit those live-fence fields. Proof gates—not `can_retire` text alone—decide whether every original member can be retired and which original charges can be refunded. Exact successful replay returns the stored receipt without repeating retirement; live replay still requires the current closed/drained generation/revision fence. No request authorizes replay of input create/PUT/Save.

Offline `preparation-cancel-upload` additionally requires `upload_index` (explicit non-null integer ≥0) and `expected_origin` (exactly `https://www.googleapis.com` or `https://storage.googleapis.com`, with no trailing slash, path, query, fragment, or userinfo). Only the recorded private resumable-upload handle is eligible. The single DELETE has a fixed 30-second timeout, no redirects, and no credential discovery; only a clean HTTP 499 response acknowledges cancellation. Its request records intent before the single DELETE; exact replay returns the recorded outcome, including unresolved intent, **without resending DELETE**. A changed request or replacement ID cannot bypass the original record. Cancellation acknowledgment does not itself prove whole-input abandonment or permit retirement.

### Native termination confirmation

`recover-terminated` consumes `schema_version:1`, `request_id`, `worker_id`, `session_id`, `assignment_id`, `assignment_digest`, `expected_journal_digest`, `execution_terminated:true`, `evidence_kind`, and `reason`. Digests come from original assignment/local inspection; evidence kinds match lost-spool. Reason must be nonblank UTF-8, at most 4,096 bytes, without NUL.

Optional `closed_manifest_path` and `closed_candidate_digest` must be supplied together. The former is a confined clean relative path, the latter an exact digest; they select one already-granted, closed but unrecorded result. They do not discover arbitrary results or grant new work. The command asserts no process observation of its own. Replay retains original identities, evidence, and candidate selection.

### Workflow and finite requests

Workflow registration is defined in [Application contracts](application-contracts.md). `workflow-control` accepts this complete request:

| Field | Type and rule |
|---|---|
| `schema_version` | Integer 1. |
| `request_id` | Stable bounded ID for this exact mutation. |
| `workflow_id` | Original bounded workflow ID. |
| `expected_revision` | Integer ≥1, copied from WorkflowStatus; stale revisions conflict. |
| `action` | String `stop` or `resume`. |
| `terminate_at` | Timestamp; required and nonzero for stop. Optional for resume, where it grants no execution rights. |

Complete illustrative stop request; the IDs, revision, and cutoff must come from the actual authorized operation:

```json
{
  "schema_version": 1,
  "request_id": "stop-workflow-1",
  "workflow_id": "example-workflow",
  "expected_revision": 1,
  "action": "stop",
  "terminate_at": "2030-01-01T00:00:00Z"
}
```

Stop increments the workflow revision, stops continuation, and drains the current stage and any older stage with outstanding assignments at the requested finite cutoff. Resume increments the revision and permits future continuation only: it does not reopen run-level drains, extend original assignment cutoffs, or resume a completed workflow. Neither action approves an executable. Exact request-ID/body replay returns the stored WorkflowStatus before fresh revision checks; changed-body replay conflicts.

A registered-native `finite-export` request contains `schema_version:1`, `request_id`, `bundle_id`, `worker_id`, `session_id`, `host_id`, `member_limit` (1–64), `stop_new_units_at`, `terminate_at`, and `handoff_deadline`. Bundle IDs are 1–128 ASCII letters, digits, hyphens, or underscores. All three execution timestamps must be nonzero and ordered `stop ≤ terminate < handoff`. The host must already be registered/approved; this is not fixed Kaggle authority.

A `kaggle-cpu-plan` request has only `schema_version`, `request_id`, `bundle_id`, `member_limit`, and either all three timestamps or none. Worker/session/host/owner are controller-derived. Omission must agree with the approved profile. Export or planning commits a sealed reservation before directory transfer. On transfer failure repeat the **same request**; the seal remains reserved. Existing destination metadata must name the same bundle, and existing blobs are byte-verified rather than trusted as a cache.

## Command responses

### Acknowledgments and artifacts

Acknowledgment fields are `schema_version` and optional `run_id`, `received`, `raw_published`, `quiescent`, and `published`. Empty/false optional fields are omitted. Their meanings are operation-specific: run receipt, received control/evidence, candidate raw ingress, FINAL/quiescence, and artifact publication. None means scientific acceptance. `artifact-put` prints Artifact instead: `digest`, `size` in bytes, and `media_type`.

### Run status

`status` returns all of these fields; counters are totals for the requested run, not a paged candidate list:

| Field | Meaning |
|---|---|
| `schema_version`, `run_id` | Version and requested run. Unknown run fails; it is not an empty successful status. |
| `units`, `accepted` | Registered unit count and canonically accepted count. Acceptance is first independently validated result, not raw publication. |
| `quiescent` | No assignment lacks both FINAL and positive terminal evidence. Does not require every unit accepted, validator completion, or notebook termination. |
| `validation_failures` | Candidate records in `operational_failed`; not domain-rejection count. |
| `conflicts` | Candidates whose output digest differs from the canonical winner for their unit. |
| `uncertain_assignments` | Unfinalized uncertain execution reports without terminal evidence. |
| `exhausted` | Units with operational reason `attempt budget exhausted`. |
| `data_loss_units` | Units carrying recorded data-loss evidence. |
| `waiting_retained_validation` | Units explicitly waiting on retained validation. |

Acceptance, quiescence, raw receipt, FINAL, process exit, provider terminal state, logical capacity release, and attempt refund are separate observations.

### Unit status

`unit-status`, `unit-repair`, and `validation-retry` return:

| Fields | Meaning and completeness |
|---|---|
| `schema_version`, `run_id`, `unit_id`, `spec_digest` | Original unit identity. |
| `inspection_token` | Digest of stored scheduling facts, policy revision, **all** candidate metadata, and owner evidence; use unchanged in a subsequent request. Time-derived blockers are excluded. |
| `accepted_candidate` | Omitted if absent; canonical candidate digest if accepted. No candidate manifest or result-file inventory is included. |
| `owners` | Complete outstanding-attempt array in lexical assignment-ID order; empty array means none. Each has `assignment_id`, `assignment_digest`, `state`. Includes attempts held for retained validation. |
| `owner` | Optional lexical-first representative for legacy display only; never the full authority set. Omitted when owners is empty. |
| `attempts_used`, `attempt_limit` | Charged application attempts and allowance, not measured process launches; distinct from candidate validator counters. |
| `operational_reason`, `data_loss` | Optional reason and explicit data-loss flag. Reason text is diagnostic, not an override token. |
| `dependencies_missing` | Unaccepted prerequisite count. |
| `minimum`, `require_exclusive` | Effective monotone resource floor and exclusivity requirement. |
| `memory_strictly_above`, `spool_strictly_above` | Known inadequate bounds; a nonzero value requires a strictly larger future allocation, not equality. Zero means no such recorded floor. |
| `next_attempt_after` | Optional resource-backoff timestamp; not execution authority. |
| `approved_profiles` | Resource-fit profile IDs, sorted; not current placement/admission permission. Empty array means no configured fit. |
| `blockers` | Current explanatory strings, possibly time-derived. Acceptance can return an empty array. |
| `candidates` | At most 64 summaries, lexical digest order. Each contains `digest`, `state`, `attempts_used`, `attempt_limit`, optional `reason`; counters here refer to validation. |
| `candidate_count`, `candidates_truncated` | Full candidate total and explicit indication that summaries omit records. No candidate paging flag is supported. The token still covers all candidates. |
| `terminal_finite_overlap_request`, `terminal_finite_overlap_assignment` | Optional recorded approval request and consumed replacement assignment. Missing assignment can mean an approved opportunity has not been consumed; neither field retires old owners. |

Owner states include `owned`, recorded reconciliation state, `final_pending_retained_validation`, and `terminal_pending_retained_validation`. Candidate states are `pending`, `validating`, `valid`, `rejected`, and `operational_failed`. A valid candidate need not be the canonical winner; read `accepted_candidate`. Do not infer validity from an operational reason or attempt count.

### Resource and control status

`resource-status` returns `schema_version`, `policy_revision`, `approval` (HostApproval), optional `observed` (HostObservation), optional `kaggle_cpu` (sealed profile/owner/issuance authority), `known_reserved`, `effective_limit`, `capacity_known`, optional `waiting_reason`, optional `controller_children`, and `retained_copies_bytes`.

HostObservation contains `resources`, `available_spool_bytes`, `hard_tree_memory`, and `source`. `known_reserved` is accounted baseline/reservations/retained storage, not measured live usage; `effective_limit` combines applicable approval and capacity evidence. When `capacity_known:false`, these vectors can be partial and cannot establish admission. Omitted observation is not zero measured capacity. Fixed Kaggle authority is not fabricated observation. Reservations include retained/unproven claims; a fit does not permit ignoring them. Controller children each expose `claim_id`, `role`, `reference`, `resources`, `started`, and `state` (`reserved_never_launched`, `started_exit_not_observed`, or `prior_controller_exit_unproven`). A missing child array does not replace local quiescence checks. On the controller host, `retained_copies_bytes` reports retained scratch/copy accounting, not scientific output size alone; its zero value on other hosts is not a cross-host measurement.

HostBudget, printed by `register`, contains `schema_version`, `policy_revision`, `approval`, `controller_overhead`, `other_retained_spool_bytes`, `profiles`, and `allow_synthetic_backend`. It is the controller-approved admission snapshot, not permission to alter sealed assignments.

ControlStatus contains `schema_version`, `target_kind`, `target_id`, `revision`, `issuance_paused`, `pending_barriers`, `live_assignments`, `uncertain_assignments`, and `state`. Mutation returns `intent_persisted`; its zero counters are not a progress snapshot. Observation states are `eligible`, `draining`, `complete`, `uncertain`, `pending_offline_expiry`, and `pending_delivery`. `complete` means no live assignments or pending barriers for the drained target—not universal result acceptance or provider termination. Resume eligibility is not renewal of original deadlines.

WorkflowStatus contains `schema_version`, `workflow_id`, `revision`, `state` (`active`, `stopped`, or `completed`), `stage`, `run_id`, `created_at`, `elapsed_ns` (integer nanoseconds), `submitted_units`, optional `max_submitted_units`, and optional `reason`. An omitted cap means no such cumulative limit, not zero. The current stage still waits for all canonical unit acceptances before the adapter can decide; control, execution quiescence, and adapter eligibility remain separate.

### Finite exchange responses

FiniteBundleEnvelope contains `bundle_digest` and `bundle`. The bundle contains `schema_version`, `bundle_id`, `worker_id`, `session_id`, `host_id`, positive `export_revision`, `members` (1–64), `runtime_refs`, `blobs`, and optional `kaggle_cpu`. Each member has its original `work` and `assignment_digest`. The blobs array is the sealed artifact inventory; descriptors and work records are defined in [Application contracts](application-contracts.md). This is a complete sealed batch, not a page to refill later.

FiniteImportAck contains `schema_version`, `bundle_id`, `bundle_digest`, and `members`. Each member ACK has `assignment_digest`, optional `raw_published` (candidate digest list), optional `reconciliation_revision`, optional `final_digest`, and optional `resource_stop_acknowledged`. Missing members/fields mean not acknowledged, never implicit success. `finite-import` merges genuine received progress into local `ack.json`; a later failure does not undo earlier ingress and can still print that partial acknowledgment with a nonzero exit. Raw candidate/FINAL ACKs do not mean canonical acceptance. Only a genuine ACK can justify `finite-ack` cleanup of the corresponding retained originals.

### Build and local inspection responses

Both `--version` commands print `schema_version`, `version`, `goos`, `goarch`, `isa_baseline`, `go_version`, `cgo_enabled`, `protocol_version`, and `capabilities`. Capability fields are `leaf_exit`, `restart_adoption`, `descendant_containment`, `hard_tree_memory`, and `gpu`. Current build reporting uses `owned_handle_only`, `unsupported` restart adoption, unknown containment/hard-tree memory, and unsupported GPU; unknown ISA/CGO values remain unknown. These are build declarations, not host inventory or target qualification.

Controller local-quiescence JSON contains `schema_version`, `state`, optional `reason`, and `unresolved_children`. State is `quiescent`, `busy`, or `uncertain`; only the first establishes this stopped-root snapshot's check. The lock is released when the command ends, so prevent later manual starts during lifecycle work.

Agent local-quiescence JSON contains `schema_version`, optional `worker_id`/`session_id`, `state`, optional `reason`, `pending_delivery`, and optional `assignments`. Each assignment exposes `assignment_id`, `assignment_digest`, `journal_digest`, `process_started`, `quiescent`, `uncertain`, `started`, `candidates`, `delivered`, `final_sent`, `state`, and optional `reason`. Digests bind a later termination confirmation. The inventory is bounded; uninspectable/over-bound state fails closed rather than claiming completeness. Pending delivery and uncertain execution are distinct; zero candidates is not exit proof.

NativeRecoveryResult contains `schema_version`, `request_id`, `worker_id`, `session_id`, `assignment_id`, `assignment_digest`, `evidence_kind`, `final_acknowledged`, `archived`, `candidates`, `delivered`, `completed`, `interrupted`, and `never_started`. Counters and booleans describe original delivery progress. The receipt neither proves the independently asserted termination nor claims scientific acceptance. It may accompany a nonzero exit.

## Kaggle planning

### Planning approval file

`--kaggle-cpu-planning-config FILE` reads one regular local file:

| Field | Type, bounds, and omission |
|---|---|
| `schema_version` | Integer 1. |
| `profile` | Required KaggleCPUProfile below. |
| `policy_host_template_id` | Required ID naming a policy host with no worker binding, whose limits fit the profile capacity. This is an unobserved budget template, not native registration. |
| `approved_runtimes` | Required array, at most 64 finite runtime descriptors. Actual planning requires exactly one matching configured runtime; fixed target must match the profile, and referenced artifacts must already be durable in the controller catalog. |
| `managed` | Required object: `max_sessions` 1–64 and `workers_per_session` 1–64. Fixed batch bounds must also fit issued host approval. |
| `max_units_per_assignment` | Optional integer 1–64; omitted retains historical selector bound 64. Affects new seals only, not request replay or old bundles. Explicit zero/null fails. |
| `ordinary_interrupted_retry` | Optional policy below; omission disables new ordinary interrupted retry. |

KaggleCPUProfile contains `schema_version:1`, `id`, `revision` ≥1, `capacity`, optional `max_session_seconds`, `goarch:"amd64"`, and `isa_baseline:"v1"`. Capacity requires exactly `cpu_milli:4000`, positive `memory_bytes`, and positive `spool_bytes`. Memory and storage have **no inferred defaults**. `max_session_seconds`, when supplied, is positive and at most 9,223,372,036 seconds. Omit it for omitted-clock authority; explicit zero/null is rejected.

Bounded plans require all three timestamps ordered `stop ≤ terminate < handoff`, within the original profile lifetime anchored at issuance. An omitted-lifetime profile requires all three request/assignment clocks absent. Neither `null`, a zero timestamp, nor a partial triple counts as omission. Omitted clocks do not remove profile/resource/attempt/account guards or authorize a registered-native finite export.

### Ordinary interrupted retry approval

This is startup-only local operational policy, not an HTTP plan request or attempt grant:

| Field | Type and rule |
|---|---|
| `enabled` | Explicit non-null boolean. False cannot include nonempty scopes or isolation approval. |
| `scopes` | Enabled requires 1–64 unique exact `{service_id,configuration_digest,run_ids,max_total_attempts}` scopes. |
| Scope `service_id`, `configuration_digest` | Exact standing service and template digest, not a wildcard or source lookup instruction. |
| Scope `run_ids` | Optional unique IDs, at most 64; omitted/empty leaves that exact source scope unrestricted by run ID; explicit null is rejected. |
| Scope `max_total_attempts` | Integer 1–64; restrictive absolute cap, not attestation of an original base and not an additional grant. |
| `memory_isolation` | Optional non-null object. |
| Isolation `profile_ids` | 1–64 distinct approved profile IDs. |
| Isolation `max_isolated_seals_per_unit` | Integer 1–64. |
| Isolation `unknown_classification` | Optional `hold` or `isolate`; absent/empty means hold, null is rejected. Isolate does not override unknown member execution or a missing genuine FINAL. |

The policy cannot replace exact-source provenance, independent terminal/member evidence, retained validation, original attempt allowance, or admission. Changing it on restart affects future eligibility only.

## Kaggle service configuration

A controller accepts up to 64 service files. Each is an absolute, nonsymlink, bounded regular file. The complete object has these fields; explicit approval is not inferred from credentials or a previous controller instance.

| Field | Type and mode rule |
|---|---|
| `schema_version` | Integer 1. |
| `owner_id` | Exact existing managed owner; mutually exclusive with the next two modes. |
| `plan_request` | One KaggleCPUPlanRequest; requires automatic input staging and planning approval. Mutually exclusive with owner/standing. |
| `standing` | Standing approval below; requires automatic input staging. Mutually exclusive with owner/request. |
| `interval_millis` | Required positive representable duration, at most 9,223,372,036,854 ms. No default polling interval. |
| `http` | Required HTTP/provider configuration below; explicit `internet` pointer required. |
| `input` | Supplied exact qualified input below; exactly one of `input` and `input_staging`. |
| `input_staging` | Automatic private-input configuration below; exactly one input mode. |
| `bootstrap` | Required bootstrap deployment object below, including owner-only recovery entries. |
| `recovery_only` | Optional bool; default false. Allowed only for standing mode. Stops fresh issuance but keeps existing exact owners' observation/collection; excluded from the static template digest. |

### HTTP and authorization

| `http` field | Requirement / default |
|---|---|
| `origin` | Explicit HTTPS origin; no userinfo, query, fragment, or non-root path. |
| `owner`, `slug` | Planned notebook identity, each nonempty ≤256 bytes; no slash, backslash, query/fragment delimiters, CR, or LF. Standing slug is templated as below. |
| `ca_file` | Absolute nonsymlink bounded regular CA file. |
| `authorization_file` | Absolute protected nonsymlink regular JSON file; maximum 16,384 bytes; owned by service UID or root; mode exactly 0400 or 0600 (no special bits). |
| `timeout_millis` | Positive representable duration; no inferred timeout. |
| `download_origins` | Optional explicit HTTPS origins allowed for output redirects. API origin is allowed already; no credential forwarding to arbitrary redirected origins. |
| `max_source_bytes` | Integer 1–1,048,576; source body cap. |
| `max_output_bytes` | Positive int64 below MaxInt64; output-byte cap, separate from a member artifact limit. |
| `internet` | Required non-null boolean, including explicit false. |
| `capacity_refusal_cooldown_millis` | Omitted/zero disables the narrow clean-refusal release policy outside standing. Standing requires an explicit positive representable duration. Not an attempt grant or generic HTTP-429 policy. |

Authorization file: `{ "schema_version": 1, "authorization": "<operator-provided header value>" }`. This is a shape example, not a credential. The value must be nonempty, contain no control characters, and have no leading or trailing whitespace. No environment/CLI credential discovery or implicit account approval occurs.

### Input and bootstrap

Supplied `input` contains `ref` (`owner`, `slug`, positive integer `version`, `private:true`), `bundle_digest`, `profile_digest`, and `inventory` (Artifact array). It must bind the original sealed bundle/profile and exact private input version; a positive identity alone is not persisted readiness.

Automatic `input_staging` contains `dataset` (`owner`, `slug`, `title`, `license_name`) and `upload_origins` (nonempty explicit HTTPS origin array). Dataset strings are nonblank trimmed UTF-8, at most 256 bytes, without control characters; owner/slug cannot contain slash, backslash, `?`, or `#`. Creation is private exact version 1; the configured dataset namespace is original authority, not a discover-latest instruction.

| `bootstrap` field | Requirement |
|---|---|
| `input_root` | Canonical absolute notebook input-mount path; standing requires `{dataset_slug}`. |
| `agent_path` | Canonical absolute provisioned agent executable path. |
| `agent_artifact` | Exact positive-size Artifact for the agent bytes. |
| `agent_version` | Nonempty build identity, at most 256 bytes, without NUL. |
| `runtimes` | Nonempty array of independent agent FiniteRuntimeBinding approvals. |
| `private_root` | Canonical absolute private agent state path. |
| `saved_working_root` | Canonical absolute Kaggle saved-working root. |
| `publication_root` | Canonical absolute dedicated publication directory beneath the saved-working root; disjoint from private state. Its relative prefix is pinned in generated source. |
| `metadata_directory` | Canonical absolute directory for separate sealed bundle metadata. |
| `deployment_budget_bytes` | Positive int64 managed deployment/storage allowance; automatic bootstrap must fit the original baseline spool approval. |
| `max_artifact_bytes` | Positive int64 below MaxInt64; finite agent per-artifact cap. |
| `memory_diagnostics_version` | Optional integer, default 0; only 0 or 1 supported. Source-pinned opt-in, not retroactive enablement for old owners. |

All six bootstrap paths are clean absolute POSIX paths, not `/`, with no NUL/CR/LF/backslash. They refer to notebook deployment locations, not controller-local credential files. Full source generation additionally verifies input/layout/runtime/storage bindings; passing structural loading alone does not qualify a runnable notebook.

Frozen configuration, original checkpoints, and pinned source own recovery. Changing bootstrap bytes, names, paths, diagnostics, or account values does not authorize regenerating old source, replaying an ambiguous effect, or extending clocks. Unknown/incomplete upload/create effects remain unprobed. Only the original validated complete-upload/create-intent checkpoint permits the implemented exact-namespace read-only readiness recovery; a lost create ACK remains false.

### Standing approval and template tokens

`standing` contains:

| Field | Type and meaning |
|---|---|
| `service_id` | Stable bounded service ID. |
| `member_limit` | Integer 1–64 per fresh finite seal. |
| `stop_after_millis`, `terminate_after_millis`, `handoff_after_millis` | Either all absent or all positive, representable, and ordered `stop ≤ terminate < handoff`. Explicit zero/null/partial triples fail. |
| `dispatch_until` | Optional nonzero timestamp cutoff for fresh dispatch; not an extension to any owner. |
| `max_sealed_batches` | Optional positive int64 cumulative seal cap. Counts committed seals, including later refusals. Omission means no cumulative cap. |

Each ordinal creates new finite rights, not a renewal or refill of a running notebook. `recovery_only` grants no ordinal. The static template fingerprint includes configured protected-file **paths**, not their secret contents; it excludes only the recovery-only switch. Changing other fields changes the template identity.

Only these scalar fields accept tokens:

- Notebook `http.slug` and dataset slug each require exactly one `{sequence}`; dataset title may also use it.
- `input_root`, `agent_path`, `private_root`, `publication_root`, `metadata_directory`, each runtime `argv[0]`, and support-path values may use `{sequence}` and `{dataset_slug}`.
- `input_root` must include `{dataset_slug}`.

Owners, origins, credential paths, license, agent version, service ID, saved-working root, and non-executable runtime arguments cannot be templated. Unknown/unexpanded braces fail; there is no whole-JSON substitution, shell evaluation, truncation, or fallback name. Startup checks even the longest representable ordinal.

## Managed responses

### Managed owner and terminal views

`managed-status` is an authenticated operator-only exact-ID read of bounded stored metadata. It does not list owners, select a latest version, probe a provider, repair state, or read payload bytes. Private upload capabilities/checkpoints are excluded. The CLI strictly decodes the JSON and checks the returned `id` against the requested ID before printing. It preserves the legacy managed-owner shape:

| Fields | Meaning |
|---|---|
| `id`, `bundle_id`, `bundle_digest`, `provider_kind` | Exact owner/sealed batch identity. Planned CPU uses `kaggle_cpu4_planned`. No schema field is added to this legacy response. |
| `stage_key`, `submission_key`, `workers_per_session` | Original idempotent intent identities and configured process width. Provider identity never replaces the agent session ID. |
| `phase` | `sealed`, `stage_intent`, `staged`, `submit_intent`, `running`, `collecting`, `unresolved`, or `closed`; not a scientific outcome. |
| `input`, `execution`, `candidate_execution` | Optional exact private provider Ref objects (`owner`, `slug`, `version`, `private`). Candidate is unverified, not permission to collect/cancel. Missing execution in submitting/unresolved state proves no nonexecution. |
| `prepared_source` | Optional immutable source Artifact; absence is not authority to regenerate after unknown effects. |
| `execution_terminal`, `slot_held` | Independent terminal observation and logical capacity charge. Neither proves member retirement, physical VM erasure, next admission, or refund. |
| `cursor`, `collection_complete` | Collector progress and completeness, separate from member validation/acceptance. Empty cursor is not all-output proof. |
| `closure_reason`, `last_error` | Optional operational classification/diagnostic; not replay authority. |
| `next_due` | Next scheduled observation/collection time. |
| `active_instance`, `operation_revision` | Optional current operation owner and monotone operation fence. No process/remote liveness inference. |

`managed-terminal-status` contains `schema_version`, `owner_id`, optional `execution`, `execution_terminal`, `status_known`, optional `status`, and optional `observed_at`. Known status is `COMPLETE`, `ERROR`, or `CANCEL_ACKNOWLEDGED`, requires exact execution/terminal evidence/time, and concerns only the notebook. Legacy terminal owners can have `execution_terminal:true` and `status_known:false`; status/time are then omitted, not reconstructed.

`managed-failure-status` contains `schema_version`, nested `terminal`, `reason_recorded`, optional `reason`, and static `summary`. Recorded reasons are `provider_error_unspecified` or `provider_reported_memory_exhaustion`, only for a known `ERROR` terminal. Missing classification returns the static unavailable summary, not a guessed cause. A provider memory report is notebook-level, not measured per-member OOM, required allocation, retry permission, or an attempt refund.

### Memory status

`managed-memory-status` contains `schema_version`, nested `terminal`, `status`, optional `prepared_source_digest`, and optional `document`:

| `status` | Meaning |
|---|---|
| `unsupported` | Owner is not the supported planned fixed-CPU kind. |
| `not_prepared` | Original source/input binding does not yet exist. |
| `disabled` | Original pinned source did not enable diagnostics. Today's configuration cannot enable old source. |
| `not_collected` | Enabled, but no recorded valid document. |
| `recorded` | A source/execution-bound validated document is present. |

The view is cached, read-only evidence, not a fresh provider query or guaranteed final snapshot. It does not gain extra fields in legacy owner or terminal responses.

Memory document fields are `schema_version:1`, `owner_id`, `bundle_id`, `bundle_digest`, `export_revision`, positive `sequence`, `observed_at`, `sampling_mode:"boundary_only"`, `process_scope:"owned_leader_only"`, `state` (`active`, `finished`, `partial`), `runtime`, and `members` (1–64 unique assignment digests). Whole document bound: 65,536 bytes. It is latest-only, not an exhaustive time series; document state `finished` is not an execution or acceptance receipt.

- Runtime fields: `observed_at`, optional `baseline_observed_at`, `scope` (`limiting_cgroup_shared` or `unavailable`), optional opaque `scope_id`, `ceiling`, `current`, `oom`, `oom_kill`. A limiting cgroup may include unrelated processes; its ceiling is not an assigned quota.
- Values (`ceiling`, `current`, process `rss`/`high_water`, and `lifetime_peak`) contain `state` and optional `bytes`. `known` has measured nonnegative bytes; `partial` has an explicitly incomplete nonnegative observation; `unavailable` omits bytes. Process/peak values do not use `partial`. Missing is not measured zero.
- Counters (`oom`, `oom_kill`) contain `state`, optional `baseline`, `current`, `delta`. `known` has all three and a nonnegative computed delta; `reset` has baseline/current with current below baseline and no delta; `partial` has exactly one baseline/current and no delta; `unavailable` has none.
- Member fields: `assignment_digest`, `state` (`not_started`, `observed`, `unavailable`, `interrupted`, `exited`), optional `pid`/`start_ticks`, optional `latest`/`sampled_peak`, `lifetime_peak`, and `peak_source` (`proc_vm_hwm` or `unavailable`). Process observations contain `observed_at`, `grant_index`, `phase` (`start`, `grant`, `result`, `exit`), `rss`, and `high_water`. Grant indexes describe last durable grants, not causal attribution of memory to a unit. Missing PID/observation is not exit proof; only the owned leader is observed, not descendants.

### Managed logs

`managed-logs` prints newline-delimited event objects, each with `schema_version`, `owner_id`, and `type`:

| Type | Additional fields |
|---|---|
| `log` | `log:{data,stream_name,time}`. Data/stream strings are private operator content; `time` is opaque provider JSON, not controller timing evidence. |
| `end` | `reason`: `end_of_log`, `eof`, `byte_limit`, or `time_limit`. |
| `error` | `reason`: `provider_error` or `protocol_error`; optional `http_status` (zero/omitted means unavailable). |

Bounds are 65,536 bytes per encoded record including newline, 1,048,576 bytes per stream, and a 60-second observation budget (client allows another 10 seconds). `end` is a successful bounded retrieval; `byte_limit` and `time_limit` explicitly mean partial logs. An `error` event is printed and the command fails. EOF without a terminal event, malformed records, identity mismatch, read/close errors, or byte-bound violations fail; already printed logs remain only a prefix. Logs never establish acceptance, exit, memory attribution, cancellation, or capacity release.

### Preparation inspection and receipts

ManagedPreparationStatus contains `schema_version`, `generation`, `revision`, `closed`, `active_operations`, `drained`, and `scope`. `drained` is exactly `closed && active_operations == 0`, for this process generation. Scope is the fixed value documented under managed admission. Status is not old-generation drain proof.

Live PreparationInspection contains `schema_version`, `admission` (that status), and `owner` (PreparationOwner). Offline PreparationInventory contains `schema_version`, `owners`, and optional opaque `next_after`. Unfiltered offline inventory covers nonclosed planned fixed-CPU owners, not all historical owners. Pages contain at most 64 owners and fit the 1 MiB metadata bound; continue with `--after` until the cursor is absent. A cursor describes traversal metadata, not authority or an immutable cross-page snapshot.

PreparationOwner fields: `owner_id`, `bundle_id`, `bundle_digest`, `phase`, `inspection_token`, `can_retire`, optional `blocker`, `uploads`, `dataset_create_started`, `create_acknowledged`, `operation_revision`, and `operation_state`. Upload fields: `index`, `path`, `digest`, `size`, `started`, `complete`, `handle_present`, optional safe `origin`. No upload capability or private checkpoint is returned. `create_acknowledged:false` remains false after a lost ACK even when separate readiness recovery can succeed. `operation_state` is `idle`, `recorded_active` (offline), `prior_instance`, or `current_instance`. Invalid original metadata can leave fields such as the inspection token or operation state empty with a blocker; do not treat those as valid request inputs. `can_retire` describes this snapshot, not permission to bypass revalidation.

PreparationCancelResult fields: `schema_version`, `request_id`, `owner_id`, `upload_index`, `upload_digest`, `method` (`DELETE`), `state` (`intent`, `uncertain`, `acknowledged`), `http_status`, `cancellation_acknowledged`, `remote_effect_uncertain`, optional `reason_code`. Reason codes include `prior_intent_unresolved`, `canceled_before_effect`, `request_invalid`, `transport_uncertain`, `response_uncertain`, and `status_unacknowledged`; a clean acknowledgment omits the reason. An `intent` receipt with uncertainty can survive interruption; replay reports it as uncertain without resending DELETE. Read flags and command exit, not HTTP status alone.

PreparationRetireResult fields: `schema_version`, `request_id`, `owner_id`, `bundle_id`, `bundle_digest`, `closure_reason`, `retired_members`, `refunded_units`. Counts report what the proof-gated transaction actually retired/refunded, not all work on the account. Retirement does not delete remote data, erase VMs, accept results, or guarantee replacement admission.

### Download actions and archive results

`request-download` uses an existing absolute canonical private destination directory and absolute canonical action-file path. The destination and action-file parent must be real directories owned by the current operator UID, with no group/other permission bits. Existing action/lock files must be regular current-UID files with mode 0600. The command does not create directories or repair permissions. Action files use `{schema_version:1,actions:[...]}` and are advisory; records grant no execution, acceptance, retention, cancellation, or capacity-release authority. Exact action replay preserves human state and unrelated records; changed bound identity/destination conflicts.

Each record has `id`, `kind`, `owner_id`, `bundle_id`, `bundle_digest`, `prepared_source_digest`, `execution_owner`, `execution_slug`, positive `execution_version`, `execution_private:true`, `notebook_url`, `reason_code`, and `human_state`. IDs derive from original owner/bundle/execution identity, not a caller-selected replacement:

- `manual_saved_outputs` also has `destination`, explicit `inventory_known:false`, and `needed_outputs:null`. False/null here means unknown inventory, not no needed outputs. Reasons: `operator_requested` or `collection_http429`; human states: `outstanding`, `downloaded`, `resolved`.
- `manual_cancel_execution` omits all three destination/inventory fields. Reason is `all_members_redundant`; human states: `outstanding`, `cancel_requested`, `resolved`. It is a human advisory marker, not a cancellation ACK. Never substitute a kernel/version ID for an unknown cancellation-session ID.

`download-output` LIMITS.json is a complete OutputArchiveLimits object: `schema_version:1`, `max_archive_bytes`, `max_expanded_bytes`, `max_entries` (all positive int64 below MaxInt64), and `timeout_seconds` (positive and at most 9,223,372,036). There are no inferred archive limits. All archive entries, including ignored working files, consume applicable limits; transport/extraction authority is separate from execution/resource approval.

Successful output contains `schema_version`, `action_id`, `owner_id`, `bundle_digest`, `execution_version`, `archive`, `directory`, `archive_bytes`, `expanded_bytes`, and `entries`. Paths identify the retained archive and validated publication directory. The command refuses replacing an existing action destination. Failures retain private staging and print its location; a successful prefix is not a complete archive. Clean controller completion, original source prefix/diagnostics binding, bounded extraction, and original bundle identity must all pass before publication. Retrieval does not run `finite-import` or mark the action resolved.

## Source map

The command tables follow dispatch and parsers in `cmd/hermes`, `cmd/hermes-controller`, and `cmd/hermes-agent`. Input/output records and clock decoders live in `internal/contracts`; local loaders live beside their commands or in `internal/controller/workflow_config.go`. Status projections are defined in `internal/controller/{unit_inspect,resource_status,managed_sessions,managed_terminal,managed_failure,managed_memory,managed_logs}.go`. These paths support maintenance; importing internal packages is not an application integration interface.
