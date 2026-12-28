# Application integration

Applications supply immutable units, compatible executables, result schemas, validators and deterministic continuation decisions. Hermes supplies execution, durable publication, resource admission and acceptance bookkeeping. Use installed commands and the versioned interfaces below; do not embed controller internals or controller-test overlays in an application's qualification harness.

Start with the [Python example](../examples/python-study/README.md). Use [operations](operations.md) for publication/submission and [Kaggle](kaggle.md) for backend configuration. [Design](design.md) owns architectural guarantees; this guide describes the implemented integration interface. Application compatibility requires its own qualification.

## Contents

- [Metadata and immutable identity](#metadata-and-immutable-identity)
- [Application stdin/stdout](#application-stdinstdout)
- [Validation](#validation)
- [Completion and recovery planning](#completion-and-recovery-planning)
- [Logs and progress](#logs-and-progress)
- [Continuation adapters](#continuation-adapters)

## Metadata and immutable identity

`internal/contracts` defines the implemented wire records. JSON uses `schema_version: 1`. `Decode` accepts at most 1 MiB and rejects unknown fields, duplicate keys (including case aliases), nesting beyond 64 levels and trailing values. Call the concrete record's `Validate` after decoding: decoding checks shape, not full semantic or execution authority. `ValidateGraph` checks the bounded sealed graph, duplicate IDs, missing dependencies and cycles before issuance. Graphs/packages/assignments have at most 1024 units; candidates have at most 1024 declared files. Never embed large data in metadata.

| Record | Meaning |
|---|---|
| `Artifact` | Lowercase SHA256, byte size and media type, not a mutable location |
| `Unit` | Application unit/spec identity, immutable inputs/operation, runtime compatibility, validator revision, dependencies and capabilities |
| `Package` | Immutable ordered unit references and reusable preparation artifacts; not an acceptance unit |
| `Assignment` | Placement and execution identity, assigned units, runtime/profile/policy and original clock form; not scientific meaning |
| `Candidate` | Original unit/spec and assignment/attempt identities, outcome and declared result files; not acceptance |

`CompatibleUnit` compares the whole immutable definition even if a supplied spec digest is reused. Exact re-registration is idempotent. Arrays remain ordered; retain a consistent representation, including nil versus empty. Placement or resource changes must not change the application's scientific spec.

`Digest` hashes Go JSON encoding of the concrete record; `Hash` hashes bytes. This is not a general cross-language canonical-JSON standard. The application supplies `SpecDigest` over its immutable scientific spec, not host/profile metadata. Treat retained records as immutable and reject incompatible re-registration transactionally.

Result paths must be clean relative paths, at most 4096 bytes, without traversal, backslash or NUL. Consumers bind candidates to original issued assignments/pinned units and verify bytes. Envelope validity alone is not scientific acceptance.

## Application stdin/stdout

Use newline-delimited versioned protocol JSON (maximum 64 KiB per line; Go helpers are `MessageReader`, `ReadMessage`, `WriteMessage`). Stdout is protocol-only; diagnostics belong on stderr.

1. The agent starts the approved executable/argv, appending `--manifest PATH --output DIR` for its local manifest and private output directory.
2. The application prepares once, then emits `ready`.
3. The agent journals a start grant and sends `execute_unit` with `unit_id`. Only one unit is outstanding.
4. The application closes its result files/candidate manifest and emits `unit_result` with `unit_id` and relative `manifest_path`.
5. The agent verifies and durably publishes locally, then sends `published` for that unit. This is local durability, **not controller receipt or domain acceptance**. Issued work can continue through controller outages.
6. Only after publication may another grant be sent. `finish` after any outstanding result is published elicits `finished` and successful exit.

The working directory contains `manifest.json`, `package.json`, verified inputs under `inputs/<sha256>` and private `output/`. Application manifests retain `{schema_version, assignment, units}`. Executable/argv are trusted local configuration, never selected by an untrusted submission.

Unexpected messages, missing bytes and application exit are operational failures. `finished`, EOF or a successful signal is not process-exit proof. Hermes retains owned `Wait`, final inventory, delivery and uncertainty independently; applications must not infer that a lost controller or CLI permits another execution.

### Assignment clocks

Preserve the original assignment's clock form. Legacy bounded work supplies positive ordered `stop_new_units_at`, `terminate_at`, `handoff_deadline`. Qualified new connected-native work omits all three under authenticated native admission; qualified fixed-Kaggle omission uses separate explicit profile/bundle/local approval. Null, zero and partial triples are invalid. Do not rewrite an old assignment or invent replacement horizons.

Applications must support coherent omission explicitly, removing hidden assignment-derived deadline/remaining-budget assumptions for that form while retaining independent scientific guards. Omission does not mean unlimited cloud capacity, checkpoint/resume, guaranteed output flush or permission to weaken scientific limits. See [native lifetimes](operations.md#native-assignment-lifetimes) and [fixed-Kaggle clock forms](kaggle.md#fixed-kaggle-execution-clock-forms).

## Validation

The validator uses `--manifest <candidate.json> --root <result-dir> --unit <pinned-unit.json>`. It must check pinned unit/spec identity and declared bytes, not just self-consistency of the candidate's claims. Success emits a versioned `Verdict` JSON object and exits zero, including `valid:false` for domain rejection. `valid` must be an explicit non-null boolean. Missing/corrupt files, malformed protocol and validator crashes are operational failures, not scientific negatives.

Controller validation is isolated, with a five-second process limit and 64 KiB stdout/stderr bounds. There are at most three completed operational attempts; controller-interrupted validation is requeued without consuming a completed attempt. First valid acceptance commits canonically; differing candidates remain conflicts without replacing the winner or stopping unrelated work. Raw-publication and final ACKs are not numerical acceptance.

### Trusted validation assignment context

The controller stages the exact original `assignment.json` beside `unit.json`, **outside the result root**. A validator derives it as `Path(unit_path).parent / "assignment.json"`. No new argv/environment/mode flag or database lookup is needed; existing validators may ignore it.

The controller snapshots the original candidate-bound assignment in the same metadata transaction as pinned unit/child reservation, verifies assignment/attempt/run/runtime/unit/spec membership, and charges the staged bytes. A result file named `assignment.json` cannot replace the trusted sibling. Missing/corrupt/mismatched context is operational failure.

A validator using clock-dependent predicates must match original candidate assignment/attempt and unit/spec first. The complete original clock triplet selects legacy checks; coherent complete omission selects only the explicitly supported new form. Do not infer this from result text, global configuration or an absent sidecar. Standalone legacy fixtures may remain bounded-only; missing context never licenses omitted-clock results.

## Completion and recovery planning

Design study status around separate evidence boundaries, bound to the original unit/spec and
assignment/attempt—not one “done” flag:

| Observation | What it establishes |
|---|---|
| Original calculation finished | Application computation ended; candidate files may not yet be closed/published |
| Candidate closed / agent `published` | Closed application output / verified durable local publication, respectively; not controller receipt |
| Imported RAW | Controller retained the candidate; validation and canonical acceptance are separate |
| Canonical acceptance | Pinned validation passed and first-valid acceptance committed; preserve that result |
| Genuine member FINAL | Original execution reconciliation and final unit partition; not notebook termination or numerical acceptance |
| Exact-correlated provider terminal | Notebook-level terminal evidence; not complete retrieval or every member's FINAL |

Report actual process exit/signal/protocol failure and notebook failure separately. Missing exit,
publication, delivery or FINAL evidence stays **unknown**, not presumed failed or complete. Keep
original identities, bytes/candidates, source pins, clocks and recovery history; do not clear
owners, reset counters or replay uncertain provider effects to obtain a cleaner status. Read
application status alongside the [managed metadata views](kaggle.md#managed-status-and-input-recovery).

Count first executions and charged attempts separately from sealed reservations, proven
no-start/refunds, accounted overlaps and validator attempts. A cap of two total attempts is not
two retries. A second-attempt acceptance does not identify what happened to the first calculation:
publication, delivery or drain may have intervened. A small selected check cannot establish
population failure rates or historical causation.

Notebook-reported OOM does not identify a culpable member, measured peak or sufficient replacement
RAM. Optional memory diagnostics are boundary-only owned-leader observations and shared-cgroup
evidence, not per-unit/tree peaks; retain unknown/partial values rather than substituting zero.
Profile budgets describe approved capacity/allowance, not measured available memory or proof of
hard enforcement. Exclusive one-unit placement removes Hermes neighbours, but remains a
**fit hypothesis**, not proof that the
allocation/environment is sufficient. See [diagnostic limits](kaggle.md#optional-worker-memory-diagnostics)
and [qualification](deployment.md#optional-worker-memory-diagnostics).

Agree automatic bounded recovery with the operator **at study setup**, rather than seeking
per-unit approval for routine eligible retries. The [standing retry policy](kaggle.md#ordinary-interrupted-retries-under-standing-policy)
requires genuine original Interrupted FINAL, all owners released, no retained candidate of any
state or canonical acceptance, unchanged unit/spec, remaining capped allowance and approved
compatible capacity. Configure exact source scopes and any bounded exclusive/unknown-classification
policy explicitly; it grants no new attempts/resources. Pending candidates need delivery/validation, not recomputation; uncertain
execution, exhausted allowance and no-fit remain honest blockers. Operational diagnosis never
licenses inspecting held-out data, changing unit meaning or weakening scientific guards.

## Logs and progress

Write useful coarse preparation, phase, unit-start/completion and failure messages to stderr and flush promptly. Do not print secrets or per-record noise. No Hermes-specific logging API or percentage schema is required:

```python
import sys

print("phase=prepare state=start", file=sys.stderr, flush=True)
# Perform the application's existing preparation.
print("phase=prepare state=complete", file=sys.stderr, flush=True)
```

Label the boundary actually reached—for example `calculation_finished` versus `candidate_closed`,
not `accepted` without canonical evidence. Bounded elapsed-time/phase/failure milestones help
locate the gap between computation, publication and delivery. Exclude raw study/result values,
held-out observations, credentials, signed URLs and private paths; flush coarse milestones rather
than per-record traces.

These are illustrative messages, not required field names. Hermes relays application text; it does not synthesize preparation/ready/publication/success progress from stdout. A quiet healthy application stays quiet. Qualify the application's emitted messages together with the relay before promising visibility.

Connected agents forward bounded best-effort stderr batches to the protected controller log; finite agents emit attributed batches to inherited stderr for managed retrieval. Updated agents are needed; a controller upgrade cannot recover an old agent's private stderr buffers. Queues may drop output and log observations may replay or truncate. Logs never establish acceptance, quiescence, cancellation or reusable capacity. See [operator observation](operations.md#logs-and-progress) and [Kaggle logs](kaggle.md#bounded-exact-owned-kaggle-logs).

## Continuation adapters

Applications submit fixed graphs and supply a trusted deterministic adapter for authorized successors or prescribed stop; Hermes does not choose scientific branches. Use [workflow commands/configuration](operations.md#workflow-continuation) and the [staged-workflow example](../examples/staged-workflow/README.md).

Registration/control use bounded strict `WorkflowRegistration` / `WorkflowControl` records from `internal/contracts/workflow.go`. Keep request IDs stable on replay. Settings remain immutable. The ordinary designated-decision contract stages the selected canonical accepted file, not an arbitrary member or raw result. Executable argv and adapter approval remain controller-local configuration.

### Reference/carry adapter contract

Optional `WorkflowRegistration.application_state` is an existing `Artifact` reference opting into reference/carry continuation. Publish the initial small catalogue through `artifact-put` before registration. Without it, legacy designated-decision behavior is unchanged.

In reference mode, `decision_unit` and `decision_path` are optional **as a pair** on registration and `WorkflowNext`. Omit both for metadata-only continuation; otherwise they identify one exact file from the designated unit's canonical acceptance. The internal deterministic member storage anchor is not a scientific decision or exposed payload.

After every current-stage unit is accepted, adapter input adds:

- `accepted_results`: artifact reference; `accepted_results_file`: staged relative path, normally `accepted-results.json`;
- `application_state`: current catalogue artifact; `application_state_file`: staged relative path, normally `application-state.json`.

`settings`/`settings_file` retain their meanings. With no designated decision, `candidate_digest`, `decision`, `decision_file` are omitted. All staged paths are distinct. Each manifest/catalogue fits `max_metadata_bytes` and the 1 MiB protocol ceiling; actual copies consume normal child scratch/storage. Referenced file contents are not fetched implicitly.

The accepted-reference manifest is strict bounded JSON:

```text
{schema_version: 1, workflow_id, stage, run_id,
 results: [{candidate_digest, validator, candidate: <existing Candidate>} ...]}
```

There is exactly one entry per current-stage unit, ordered by unit ID. Candidate fields/file order remain exact, so each digest preserves its original identity. Both available and application-prescribed-unavailable outputs require actual acceptance; raw publication, rejection or missing payload cannot fill a barrier slot. Bound producer stages to the complete metadata limit; Hermes does not truncate or accumulate all historical stages.

A reference-mode `next` explicitly returns `application_state`: the identical incoming artifact to retain, or an exact artifact from this stage's canonical accepted files to replace it. Initial approved publication is the sole bootstrap exception. Arbitrary catalogued or inline-generated bytes cannot become accepted catalogue state.

The carried catalogue is the one chosen **when the current stage was sealed**; a newly accepted catalogue is not automatically promoted. To read a current pack unit's new catalogue, designate that accepted catalogue as the optional decision pair, then select its artifact in `next.application_state`. A metadata decision slot is not necessarily a scientific selection verdict.

For small successor spec/input descriptors whose bytes depend on newly learned references, `next.metadata_artifacts` may contain:

```text
[{artifact: {digest, size, media_type}, data_base64: "<base64 of exact bytes>"} ...]
```

Each item must be directly referenced by that successor's `Unit.Inputs` or package `Preparation`; duplicate digests, unreferenced entries and size/SHA mismatches fail. The **entire** output graph/base64 shares `max_metadata_bytes` (at most 1 MiB). Normal artifact, transfer and storage limits still apply. This is not bulk payload transport or permission to change accepted results.

Hermes commits the exact adapter output, publishes committed inline bytes through verified ingress, then submits the ordinary successor. Interrupted/capacity-blocked publication retries the same intent/bytes/request without rerunning the adapter. Publication may precede successor creation; no filesystem/SQL atomicity is claimed. Only the successor transaction advances the stage. Explicit stop, prior acceptance and cumulative history survive restart; no live chat agent or manual phase forwarding is required.
