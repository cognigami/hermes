# Application integration

A Hermes application supplies immutable units, an executable, a result schema, a validator, and deterministic continuation decisions. Hermes schedules execution and records durable publication and canonical acceptance. It does not choose scientific branches.

Start with [Getting Started](getting-started.md) and the [Python example](../examples/python-study/README.md). This guide owns application wire records and executable protocols. The [command reference](reference.md) owns CLI/configuration, [operations](operations.md) owns procedures, and [design](design.md) owns architecture. Use supported commands and these versioned interfaces; embedding controller internals or test overlays is not an application integration interface. Another application needs its own qualification.

## Contents

- [Metadata and immutable identity](#metadata-and-immutable-identity)
- [Submission records](#submission-records)
- [Assignment and local manifest](#assignment-and-local-manifest)
- [Application stdin/stdout](#application-stdinstdout)
- [Candidate and validator](#candidate-and-validator)
- [Completion and recovery planning](#completion-and-recovery-planning)
- [Logs and progress](#logs-and-progress)
- [Continuation adapters](#continuation-adapters)
- [Reference/carry adapter contract](#referencecarry-adapter-contract)

## Metadata and immutable identity

Wire records use `schema_version: 1`. The executable definitions and semantic checks are in `internal/contracts/contracts.go`, `connected.go`, `resources.go`, and `workflow.go`; an application need not import those Go packages.

Strict metadata decoding accepts at most 1 MiB. It rejects unknown fields, duplicate keys (including case aliases), nesting beyond 64 levels, and trailing JSON values. Shape decoding alone does not establish semantic validity, artifact presence, authorization, or execution permission.

Unless a field has a tighter rule below:

- An identifier is a nonempty string of at most 256 bytes, without NUL, CR, or LF.
- A digest is exactly 64 lowercase hexadecimal characters: SHA256, not a location.
- A result/staged path is a clean relative path of at most 4096 bytes. Absolute paths, `.`, traversal, backslashes, and NUL are invalid.
- Arrays are ordered. Do not sort candidate files or rewrite retained records.
- Empty collections may decode from omission, `null`, or `[]` where emptiness is allowed; these representations are **not interchangeable for identity**. Go nil slices encode as `null`, empty non-nil slices as `[]`. Preserve the original representation. Required nonempty collections reject all three empty forms.
- Omit optional pointer fields when unused. A missing value is not evidence of an empty result, zero resource use, or approval. Clocks and validator booleans have stricter presence rules below.

`Hash` hashes exact bytes. `Digest` hashes the Go JSON encoding of the **concrete record**, including its field order, array order, omission rules, and nil/empty representation. It is not cross-language canonical JSON. Hashing pretty-printed JSON, sorted keys, or an arbitrary parsed map is not a substitute. Retain controller-issued record digests rather than recomputing them with a different serializer.

The application defines `spec_digest` over its immutable scientific specification. Host, profile, placement, and attempts are not scientific spec changes. Re-registration must match the whole `Unit`, not merely its ID and supplied spec digest; exact repetition is idempotent, incompatible reuse fails transactionally.

### Artifact

| Field | Type and contract |
|---|---|
| `digest` | SHA256 of the exact file bytes |
| `size` | Integer byte count, at least zero |
| `media_type` | Nonempty identifier describing the bytes; not a content decoder or permission |

Publish inputs before submission and retain the returned artifact identity. Consumers check both digest and size against the original declaration. Payload limits and storage admission still apply; metadata must not carry bulk data.

The examples below are a **synthetic wire illustration, not the Python fixture or a runnable study**. Their input is the six UTF-8 bytes `input\n`, their scientific spec bytes are `demo-spec-v1`, and their decision file is the nineteen bytes `{"continue":false}\n`. Settings are the three bytes `{}\n`. These byte identities are real; the runtime/profile/validator names and execution IDs are illustrative approvals, not installed configuration. A matching toy validator would have to define the scientific meaning separately.

## Submission records

### Unit, package, and submission fields

| Record | Field | Type and contract |
|---|---|---|
| `Unit` | `schema_version`, `unit_id`, `spec_digest` | Version and immutable application identity |
| | `inputs` | Array of `Artifact`; empty is allowed |
| | `operation`, `runtime`, `validator` | Nonempty identifiers; runtime and validator must match approved application bindings |
| | `dependencies` | Array of unit IDs in this sealed graph; no duplicates, self-reference, missing units, or cycles |
| | `required_capabilities` | Array of capability identifiers; empty is allowed |
| `UnitRef` | `unit_id`, `spec_digest` | Exact reference to a submitted unit |
| `Package` | `schema_version`, `package_id` | Version and package identifier |
| | `units` | Ordered array of 1–1024 unique `UnitRef` records |
| | `preparation` | Reusable `Artifact` array; empty is allowed |
| `Submission` | `schema_version`, `request_id`, `run_id` | Version, stable replay identity, and new run identity |
| | `units` | Sealed graph of 1–1024 unique units |
| | `packages` | 1–1024 packages covering every submitted unit exactly once, with matching spec digests |
| | `requirements` | Optional array of [unit resource requirements](#unit-resource-requirements), at most one per submitted unit |

A package amortizes preparation. It is not an acceptance unit. All input and preparation artifacts must already be present. Use the same request ID and body for a retry; do not manufacture a new request to bypass an uncertain outcome.

Complete minimal submission:

```json
{
  "schema_version": 1,
  "request_id": "demo-submit",
  "run_id": "demo-run",
  "units": [{
    "schema_version": 1,
    "unit_id": "demo-unit",
    "spec_digest": "3aa08c89a2d47e23eb293fd26b4290902f363f66af2fa0c010cad7509767617d",
    "inputs": [{"digest":"7d3f9b6284c6f36e77b425cac882e8fbbcc97a4727ec20790853076d0f463453","size":6,"media_type":"text/plain"}],
    "operation": "demo-operation-v1",
    "runtime": "demo-runtime-v1",
    "validator": "demo-validator-v1",
    "dependencies": [],
    "required_capabilities": []
  }],
  "packages": [{
    "schema_version": 1,
    "package_id": "demo-package",
    "units": [{"unit_id":"demo-unit","spec_digest":"3aa08c89a2d47e23eb293fd26b4290902f363f66af2fa0c010cad7509767617d"}],
    "preparation": []
  }]
}
```

### Unit resource requirements

Each `Submission.requirements` entry is a `UnitResourceRequirement`. Every entry must name a unit in the same submission; duplicate entries for a unit are invalid. Units may omit requirements.

| Field | Type and contract |
|---|---|
| `unit_id` | Exact ID of an existing unit in this submission |
| `minimum` | `ResourceVector` object with nonnegative 64-bit integer `cpu_milli`, `memory_bytes`, and `spool_bytes`; CPU is in milliCPU (1000 per core), memory and spool in bytes |
| `allowed_hosts` | Optional string array, at most 64 entries; nonempty restricts placement to exact matching host IDs |
| `allowed_profiles` | Optional string array, at most 64 entries; nonempty restricts placement to exact matching profile IDs |

Omitted, null, or empty host/profile arrays impose no restriction on that dimension. Their elements are matched as strings; submission does not validate identifier syntax, uniqueness, or whether the named host/profile exists.

The minimum must fit the approved profile allocation. An all-zero minimum—including when the unit has no requirement record—permits only profiles marked `conservative: true`. A nonzero minimum does not establish available capacity or bypass other admission checks. These are operational placement constraints, not scientific spec changes.

## Assignment and local manifest

The agent appends `--manifest PATH --output DIR` to the locally approved runtime argv. The manifest has exactly the envelope `{schema_version, assignment, units}`. `units` contains full pinned `Unit` records, not just references. The working directory also contains `package.json`, verified artifacts under `inputs/<digest>`, and private `output/`. Neither executable nor argv comes from the submission.

| Assignment field | Type and meaning |
|---|---|
| `schema_version` | Integer `1` |
| `assignment_id` | Original execution identity; use it as both candidate `assignment_id` and `attempt_id` |
| `run_id`, `worker_id`, `session_id` | Original run and issued worker/session binding |
| `package_digest` | Concrete-record digest of the issued package |
| `units` | Ordered, nonempty exact unit/spec references, at most 1024 |
| `runtime`, `profile` | Approved executable contract and operational resource profile |
| `allocation` | `{resources:{cpu_milli,memory_bytes,spool_bytes},exclusive,requires_hard_tree_memory}`; resource quantities are integers, with explicit positive approved budgets |
| `policy_revision` | Integer at least `1`; original admission policy revision |
| `stop_new_units_at`, `terminate_at`, `handoff_deadline` | Complete original RFC3339 clock triple, or complete qualified omission; see below |

A complete bounded local manifest for the submission above follows. Budgets and dates illustrate wire shape, not current authorization. The package digest corresponds to the package above encoded in concrete Go field order without whitespace.

```json
{
  "schema_version": 1,
  "assignment": {
    "schema_version": 1,
    "assignment_id": "assignment-1",
    "run_id": "demo-run",
    "worker_id": "worker-1",
    "session_id": "session-1",
    "package_digest": "c9e1473d5fe047271bad57519b0f1d22958f9f803caac031a03b9ca27e4410fb",
    "units": [{"unit_id":"demo-unit","spec_digest":"3aa08c89a2d47e23eb293fd26b4290902f363f66af2fa0c010cad7509767617d"}],
    "runtime": "demo-runtime-v1",
    "profile": "demo-profile",
    "allocation": {"resources":{"cpu_milli":1000,"memory_bytes":67108864,"spool_bytes":1048576},"exclusive":false,"requires_hard_tree_memory":false},
    "policy_revision": 1,
    "stop_new_units_at": "2030-01-01T00:01:00Z",
    "terminate_at": "2030-01-01T00:02:00Z",
    "handoff_deadline": "2030-01-01T00:03:00Z"
  },
  "units": [{
    "schema_version": 1,
    "unit_id": "demo-unit",
    "spec_digest": "3aa08c89a2d47e23eb293fd26b4290902f363f66af2fa0c010cad7509767617d",
    "inputs": [{"digest":"7d3f9b6284c6f36e77b425cac882e8fbbcc97a4727ec20790853076d0f463453","size":6,"media_type":"text/plain"}],
    "operation": "demo-operation-v1",
    "runtime": "demo-runtime-v1",
    "validator": "demo-validator-v1",
    "dependencies": [],
    "required_capabilities": []
  }]
}
```

### Assignment clocks

Preserve the original form. Bounded assignments require nonzero clocks ordered as `stop_new_units_at <= terminate_at < handoff_deadline`. Null, explicit zero timestamps, and partial triples are invalid.

Qualified new connected-native work omits all three under authenticated native admission. Qualified fixed-Kaggle omission requires separate explicit profile, bundle, and local approval. Registered native finite exports remain bounded. Record validity alone does not grant either mode.

An application supporting omission must remove hidden assignment-derived deadline/remaining-budget assumptions for that form while retaining independent scientific guards. Omission grants neither unlimited cloud capacity nor checkpoint/resume, guaranteed output flush, or weaker scientific limits. Never rewrite an old assignment or invent replacement horizons. See [native lifetimes](operations.md#native-assignment-lifetimes) and [Kaggle clock forms](kaggle.md#fixed-kaggle-execution-clock-forms).

## Application stdin/stdout

Use newline-delimited JSON, at most 64 KiB **including the newline** per message. Stdout is protocol-only; diagnostics go to stderr. Prepare once before declaring readiness. Only one unit may be outstanding.

| Message | Direction | Additional fields |
|---|---|---|
| `ready` | Application → agent | None |
| `execute_unit` | Agent → application | `unit_id` |
| `unit_result` | Application → agent | `unit_id`, relative `manifest_path` inside the output directory |
| `published` | Agent → application | `unit_id` |
| `finish` | Agent → application | None |
| `finished` | Application → agent | None |

Each message also has integer `schema_version: 1` and string `type`. Unit IDs must match the grant. Omit unused fields; no other fields are supported.

Complete one-unit exchange; arrow labels are explanatory and are **not** transmitted:

Application → agent:
```json
{"schema_version":1,"type":"ready"}
```
Agent → application:
```json
{"schema_version":1,"type":"execute_unit","unit_id":"demo-unit"}
```
After closing `output/decision.json` and `output/candidate.json`, application → agent:
```json
{"schema_version":1,"type":"unit_result","unit_id":"demo-unit","manifest_path":"candidate.json"}
```
Agent → application, after verifying and durably publishing the candidate locally:
```json
{"schema_version":1,"type":"published","unit_id":"demo-unit"}
```
Agent → application, after all outstanding publication:
```json
{"schema_version":1,"type":"finish"}
```
Application → agent, then successful process exit:
```json
{"schema_version":1,"type":"finished"}
```

The agent journals a start grant before sending `execute_unit`. A `unit_result` closes the application's result, not the agent's publication. Wait for `published` before another grant or finish. Publication is local durability, **not controller receipt or scientific acceptance**; issued work can continue through controller outages.

Unexpected messages, missing bytes, and unexpected process exit are operational failures. `finished`, EOF, or a successful signal is not process-exit proof. Hermes separately retains owned `Wait`, final inventory, delivery, and uncertainty. A lost controller or CLI does not authorize another execution.

## Candidate and validator

### Candidate fields

| Field | Type and contract |
|---|---|
| `schema_version` | Integer `1` |
| `unit_id`, `spec_digest` | Exact original pinned unit/spec |
| `assignment_id`, `attempt_id` | Both equal the original issued assignment ID in the current agent contract |
| `outcome` | Nonempty application-defined identifier; `complete` is an example, not Hermes scientific approval |
| `files` | Ordered array of 1–1024 `{path,artifact}` records; paths must be valid and unique |

Write the candidate manifest into the private output directory and name it in `unit_result`. Declare every result file consumed by validation; close files before publication. Candidate envelope validity alone is not acceptance.

Complete `candidate.json` for the exchange above:

```json
{
  "schema_version": 1,
  "unit_id": "demo-unit",
  "spec_digest": "3aa08c89a2d47e23eb293fd26b4290902f363f66af2fa0c010cad7509767617d",
  "assignment_id": "assignment-1",
  "attempt_id": "assignment-1",
  "outcome": "complete",
  "files": [{
    "path": "decision.json",
    "artifact": {"digest":"388df31433c97bb6c75d8062e88a0c59cd76d67a693e33e5c15f25082d85226a","size":19,"media_type":"application/json"}
  }]
}
```

Its concrete-record digest is `982d30e3351ddadaa0b48fc296a5869e20cfa3aaeef1ecad8d567071383db390`; that is not the hash of the indented block above.

### Validator protocol

Hermes appends `--manifest <candidate.json> --root <result-dir> --unit <pinned-unit.json>` to the controller-local approved validator argv. Check original pinned unit/spec identity and declared digest/size, not only the candidate's self-consistency. Check domain predicates independently of the application where the scientific contract requires it.

A successful validator invocation emits exactly one versioned JSON object on stdout and exits zero. These are complete alternative verdicts:

```json
{"schema_version":1,"valid":true,"reason":"declared bytes and domain predicates match"}
```

```json
{"schema_version":1,"valid":false,"reason":"well-formed result fails the application predicate"}
```

`valid` must be an explicit non-null boolean. `reason` is a string of at most 4096 bytes; an empty reason is allowed. A missing/invalid version, malformed verdict, corrupt/missing file, or crash is an operational failure, not `valid:false`.

Controller validation uses a five-second process limit and 64 KiB stdout/stderr bounds. There are at most three completed operational attempts by default; an explicit operator validation-retry grant is separate from execution-attempt allowance. Controller-interrupted validation is requeued without consuming a completed attempt. First valid acceptance commits canonically. A differing candidate remains a conflict; it neither replaces the winner nor stops unrelated work. RAW publication and FINAL ACKs are not numerical acceptance.

### Trusted original assignment context

The controller stages the exact original `assignment.json` beside pinned `unit.json`, **outside the result root**. A validator derives it with `Path(unit_path).parent / "assignment.json"`; argv does not gain a mode flag. Existing validators may ignore this context if their predicates do not use it.

The controller snapshots the original candidate-bound assignment with the pinned unit/child reservation, checks assignment/attempt/run/runtime/unit/spec membership, and charges staged bytes. A result-root file named `assignment.json` cannot replace the trusted sibling. Missing, corrupt, or mismatched required context is operational failure.

Match original identities before applying clock-dependent predicates. The complete original clock triple selects legacy checks; complete omission selects only an explicitly supported new form. Do not infer this from result text, global configuration, or an absent sidecar. A standalone legacy fixture may remain bounded-only; missing context never licenses an omitted-clock result.

## Completion and recovery planning

Bind observations to original unit/spec and assignment/attempt. There is no single “done” flag.

| Observation | What it establishes |
|---|---|
| Calculation finished | Computation ended; files may not be closed or published |
| Candidate closed / agent `published` | Closed application output / verified durable local publication, respectively; not controller receipt |
| Imported RAW | Controller retained the candidate; validation is separate |
| Canonical acceptance | Pinned validation passed and first-valid acceptance committed |
| Genuine member FINAL | Original execution reconciliation and final unit partition; not numerical acceptance or notebook termination |
| Exact-correlated provider terminal | Notebook-level terminal evidence; not complete retrieval or every member's FINAL |

Missing exit, publication, delivery, or FINAL evidence stays unknown. Preserve original identities, bytes, source pins, clocks, and recovery history. Do not clear owners, reset counters, or replay uncertain effects for a cleaner status. Read application status separately from [managed views](reference.md#managed-responses).

Count executions, charged attempts, sealed reservations, proven no-start/refunds, accounted overlaps, and validator attempts separately. A cap of two attempts is not two retries. Second-attempt acceptance does not establish what happened to the first calculation.

Agree bounded automatic recovery at study setup. The [standing retry policy](kaggle.md#ordinary-interrupted-retries-under-standing-policy) requires genuine original Interrupted FINAL, all owners released, no retained candidate or canonical acceptance, unchanged unit/spec, remaining allowance, and compatible approved capacity. Configure source scopes and any bounded exclusive/unknown-classification policy explicitly. It grants no extra attempts or resources. Pending candidates need delivery/validation, not recomputation.

Notebook OOM does not identify a culpable member, measured peak, or sufficient replacement RAM. [Memory diagnostics](kaggle.md#optional-worker-memory-diagnostics) observe boundaries and shared-cgroup evidence, not per-unit/tree peaks. Preserve unknown/partial values. Approved profile capacity is not measured available memory or proof of hard enforcement; exclusive placement remains a fit hypothesis. Diagnosis does not authorize held-out-data access or weaker scientific guards.

## Logs and progress

Write coarse preparation, phase, unit-start/completion, and failure messages to stderr; flush promptly. No Hermes-specific logger or percentage schema is required:

```python
import sys
print("phase=prepare state=start", file=sys.stderr, flush=True)
# Perform the application's preparation.
print("phase=prepare state=complete", file=sys.stderr, flush=True)
```

These field names are illustrative. Label the boundary reached: `calculation_finished` or `candidate_closed`, not `accepted` without canonical evidence. Exclude raw study values, held-out observations, credentials, signed URLs, and private paths.

Connected agents forward bounded best-effort stderr batches to the protected controller log; finite agents emit attributed batches for managed retrieval. Hermes does not invent application progress. Old private buffers cannot be recovered by upgrading the controller. Batches may drop, replay, or truncate; logs prove neither acceptance nor quiescence, cancellation, or reusable capacity. See [operator observation](operations.md#logs-and-progress) and [Kaggle logs](kaggle.md#bounded-exact-owned-kaggle-logs).

## Continuation adapters

**Every current-stage unit must have canonical acceptance before either adapter mode runs.** Acceptance of the designated decision alone does not open an early continuation path. Application-prescribed unavailable output can satisfy the barrier only as an actually validated, accepted result. RAW, rejected, and missing output cannot.

This is an acceptance barrier, not an execution-quiescence barrier. Older owners and delivery/finalization obligations remain separately accounted. An adapter chooses a successor or prescribed stop; it does not submit work or become another scheduler.

Use [workflow procedures](operations.md#workflow-continuation), [operator requests](reference.md#operator-requests), and [controller-local adapter approval](reference.md#application-and-validator-configuration). The [staged example](../examples/staged-workflow/README.md) implements designated-decision mode only.

### Registration

| `WorkflowRegistration` field | Type and contract |
|---|---|
| `schema_version`, `request_id`, `workflow_id` | Version `1`, stable request identity, and workflow identity |
| `contract` | Approved application adapter contract identifier |
| `runtime_digest` | Exact approved executable-byte digest; not submission-selected argv |
| `settings` | Published immutable `Artifact` |
| `initial` | Complete sealed `Submission` |
| `decision_unit`, `decision_path` | Designated current-stage unit and exact accepted result path; required in ordinary mode, optional together in reference mode |
| `application_state` | Optional published small catalogue `Artifact`; presence selects reference/carry mode |
| `max_submitted_units` | Optional positive integer; initial plus successor graph units count once, and the initial graph must fit |

Keep replay IDs and settings immutable. Publish settings and any initial catalogue before registration. Workflow control request fields/revision replay belong in the [command reference](reference.md#operator-requests), not adapter output.

### Ordinary adapter input

The controller invokes the approved pure leaf executable in a private directory. It reads one JSON object on stdin, writes one bounded JSON object on stdout, and uses bounded stderr for logs. It receives no controller credentials. It must not launch children or perform external effects. The controller verifies a protected private executable copy; its root must remain protected against outside mutation.

| `WorkflowAdapterInput` field | Ordinary designated-decision meaning |
|---|---|
| `schema_version`, `workflow_id`, `stage` | Version `1`, workflow identity, zero-based nonnegative stage |
| `contract`, `runtime_digest` | Exact approved adapter binding |
| `candidate_digest` | Canonical candidate supplying the designated decision |
| `decision`, `decision_file` | Exact selected accepted `Artifact` and its staged relative path |
| `settings`, `settings_file` | Immutable settings artifact and staged relative path |

All staged paths must be valid and distinct. Only the designated file is staged from the accepted candidate, not its entire output tree. A complete ordinary input for the synthetic candidate above is:

```json
{
  "schema_version": 1,
  "workflow_id": "demo-workflow",
  "stage": 0,
  "contract": "demo-continuation-v1",
  "runtime_digest": "341107e3d8454f3935f226ff381e3385fa0c5679d3b5ec2b7eba0b95621d68db",
  "candidate_digest": "982d30e3351ddadaa0b48fc296a5869e20cfa3aaeef1ecad8d567071383db390",
  "decision": {"digest":"388df31433c97bb6c75d8062e88a0c59cd76d67a693e33e5c15f25082d85226a","size":19,"media_type":"application/json"},
  "settings": {"digest":"ca3d163bab055381827226140568f3bef7eaac187cebd76878e0b63e9e442356","size":3,"media_type":"application/json"},
  "decision_file": "decision.json",
  "settings_file": "settings.json"
}
```

Here `runtime_digest` hashes the illustrative bytes `illustrative-adapter-identity`; it is **not** a runnable executable approval. Real registrations and invocations must carry the operator-approved executable's actual digest.

### Prescribed stop and successor

`WorkflowAdapterOutput` has integer `schema_version:1` and exactly one of:

- nonempty `stop_reason`, at most 4096 bytes, with `next` omitted;
- `next`, a complete `WorkflowNext`, with `stop_reason` omitted.

No empty output or implicit stop is allowed. A complete prescribed-stop output is:

```json
{"schema_version":1,"stop_reason":"application decision prescribed stop"}
```

A successor has `submission`, the next sealed graph, plus `decision_unit` and `decision_path` for that next stage. Reference mode adds fields described below. Use new successor request/run identities and new unit identities for new scientific work; reference accepted inputs/preparation instead of copying completed units into the new graph.

Complete ordinary successor output, as an **alternative** application decision rather than the outcome of the false decision above:

```json
{
  "schema_version": 1,
  "next": {
    "submission": {
      "schema_version": 1,
      "request_id": "demo-submit-next",
      "run_id": "demo-run-next",
      "units": [{
        "schema_version": 1,
        "unit_id": "demo-next-unit",
        "spec_digest": "15a8b58d5b5a3f57979b98041ac5fd05b41823c21ff48f52aaec4529c87985b2",
        "inputs": [{"digest":"388df31433c97bb6c75d8062e88a0c59cd76d67a693e33e5c15f25082d85226a","size":19,"media_type":"application/json"}],
        "operation": "demo-operation-v1",
        "runtime": "demo-runtime-v1",
        "validator": "demo-validator-v1",
        "dependencies": [],
        "required_capabilities": []
      }],
      "packages": [{
        "schema_version": 1,
        "package_id": "demo-next-package",
        "units": [{"unit_id":"demo-next-unit","spec_digest":"15a8b58d5b5a3f57979b98041ac5fd05b41823c21ff48f52aaec4529c87985b2"}],
        "preparation": []
      }]
    },
    "decision_unit": "demo-next-unit",
    "decision_path": "decision.json"
  }
}
```

The successor's sample spec bytes are `demo-next-spec-v1`. A real successor's spec must bind its complete scientific definition, including newly selected inputs.

Each input/output envelope fits the approved `max_metadata_bytes` ceiling, at most 1 MiB. Reference manifests/catalogues have the same individual ceiling. The approval also sets process timeout and bounded logs; staged bytes consume ordinary child scratch/storage. An operational adapter failure is not a scientific stop.

Hermes commits the exact adapter output as continuation intent before ordinary successor submission. Recovery reuses that intent and stable request; no chat agent or manual phase forwarding is needed. Only the successor transaction advances the stage. Explicit stop, prior acceptances, original creation time, and cumulative submitted-unit history survive restart. Workflow stop drains linked runs; resume permits future continuation but does not clear existing run drains. There is no implicit elapsed-time deadline or platform rollover guarantee.

## Reference/carry adapter contract

Reference mode starts with `WorkflowRegistration.application_state`, a published small catalogue artifact. It keeps the same all-current-stage acceptance barrier and output envelope. It does not recursively stage historical payloads.

### Input extensions and accepted references

| Additional input field | Contract |
|---|---|
| `accepted_results` | Artifact identity of the current stage's complete accepted-reference manifest |
| `accepted_results_file` | Staged relative path, normally `accepted-results.json` |
| `application_state` | Catalogue chosen when this stage was sealed |
| `application_state_file` | Staged relative path, normally `application-state.json` |

Both artifact/path pairs are required together in this mode. With no designated decision pair, omit `candidate_digest`, `decision`, and `decision_file`; settings remain required. All paths remain distinct. References inside the files do not fetch or stage their contents.

A complete metadata-only input, using the exact compact accepted manifest below and the sixteen catalogue bytes `{"catalogue":1}\n`:

```json
{
  "schema_version": 1,
  "workflow_id": "demo-workflow",
  "stage": 0,
  "contract": "demo-continuation-v1",
  "runtime_digest": "341107e3d8454f3935f226ff381e3385fa0c5679d3b5ec2b7eba0b95621d68db",
  "settings": {"digest":"ca3d163bab055381827226140568f3bef7eaac187cebd76878e0b63e9e442356","size":3,"media_type":"application/json"},
  "settings_file": "settings.json",
  "accepted_results": {"digest":"6a440870ad4bdbf6b1ac0fc1b609086a9154d31a09db79358499c1c754126852","size":594,"media_type":"application/json"},
  "accepted_results_file": "accepted-results.json",
  "application_state": {"digest":"951e74068ff87fc4a5da579d7205f8445eb726eccf64117855ec04d8d270c3b8","size":16,"media_type":"application/json"},
  "application_state_file": "application-state.json"
}
```

The following is the complete `WorkflowAcceptedResults` file, **one compact line without a trailing newline** for this byte-identity example:

```json
{"schema_version":1,"workflow_id":"demo-workflow","stage":0,"run_id":"demo-run","results":[{"candidate_digest":"982d30e3351ddadaa0b48fc296a5869e20cfa3aaeef1ecad8d567071383db390","validator":"demo-validator-v1","candidate":{"schema_version":1,"unit_id":"demo-unit","spec_digest":"3aa08c89a2d47e23eb293fd26b4290902f363f66af2fa0c010cad7509767617d","assignment_id":"assignment-1","attempt_id":"assignment-1","outcome":"complete","files":[{"path":"decision.json","artifact":{"digest":"388df31433c97bb6c75d8062e88a0c59cd76d67a693e33e5c15f25082d85226a","size":19,"media_type":"application/json"}}]}}]}
```

The envelope has version, workflow, zero-based stage, run, and `results`. Each result contains the exact canonical `candidate_digest`, accepted `validator` revision, and full `candidate`. There is exactly one entry per current-stage unit, ordered by unit ID. Candidate fields and file order stay exact. The entire manifest fits the metadata ceiling; Hermes neither truncates it nor accumulates all historical stages. Choose stage sizes accordingly.

### Carry and successor metadata

Every reference-mode `next` explicitly returns `application_state`:

- Return the identical incoming artifact to retain the catalogue.
- Return an exact artifact from this stage's canonical accepted files to replace it.

Initial approved publication is the sole bootstrap exception. Inline-generated or merely catalogued bytes cannot become accepted catalogue state. A catalogue accepted in the current stage is not automatically promoted: the input still carries the catalogue chosen when this stage was sealed. To read the new catalogue, designate that accepted file as the optional decision pair, then select its artifact in `next.application_state`. A metadata decision slot need not be a scientific verdict.

For a reference-mode successor, use the ordinary complete `submission` shape above, add `application_state`, and either supply both next-stage decision fields or omit both. This **fragment**, not a full output, shows retaining the incoming catalogue and publishing the exact two UTF-8 bytes `{}` as a small successor descriptor:

```json
{
  "application_state": {"digest":"951e74068ff87fc4a5da579d7205f8445eb726eccf64117855ec04d8d270c3b8","size":16,"media_type":"application/json"},
  "metadata_artifacts": [{
    "artifact": {"digest":"44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","size":2,"media_type":"application/json"},
    "data_base64": "e30="
  }]
}
```

`metadata_artifacts` is optional and has at most 1024 entries. Every entry must be referenced **directly and exactly** by the successor's `Unit.inputs` or package `preparation`. Duplicate digests, unreferenced entries, and size/SHA mismatches fail. The entire output—graph and base64 expansion together—shares `max_metadata_bytes`, at most 1 MiB. Normal artifact, transfer, and storage limits apply. This is not bulk payload transport or permission to alter accepted results.

Hermes commits inline bytes with the output intent, publishes through verified ingress, then submits the successor. Interrupted or capacity-blocked publication retries the same intent, bytes, and request without rerunning the adapter. Publication may precede successor creation; no filesystem/SQL atomicity is promised. The successor transaction alone advances the stage.
