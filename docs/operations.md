# Operating Hermes

Use the normal installed `hermes`, `hermes-controller` and `hermes-agent` commands with approved application artifacts, resource policy, credentials and stable identities. Source-checkout examples below use `dist/local/`; those binaries come from the [development build](development.md) and are not automatically qualified deployment packages.

For the first Python calculation, use [Getting Started](getting-started.md). [Installation](installation.md) owns packages, credentials, and lifecycle; the [project README](../README.md#capabilities-and-evidence) owns tested coverage. [Reference](reference.md) defines commands, configuration, requests, and responses. [Application contracts](application-contracts.md) describe integration; [Kaggle](kaggle.md) adds managed procedures. Examples are supplied-synthetic usage, not authority to deploy, access data, or run cloud work.

## Contents

- [Start, observe, stop and recover](#operator-start-status-stop-and-recovery)
- [Resource policy example](#resource-policy-example)
- [Configuration and transport](#configuration-and-transport)
- [Logs and progress](#logs-and-progress)
- [Inspect and repair scheduling](#inspecting-and-repairing-scheduling)
- [Native assignment lifetimes](#native-assignment-lifetimes)
- [Drain and native recovery](#drain-and-native-recovery)
- [Retained-spool termination recovery](#retained-spool-native-termination-recovery)
- [Registered-host finite exchange](#registered-host-finite-exchange)
- [Workflow continuation](#workflow-continuation)

## Operator start, status, stop and recovery

1. **Choose mode and approved limits.** Connected-native work needs matching host/worker/session/runtime identities, resource policy and transport below. Kaggle additionally needs [planning approval and service configuration](kaggle.md). CPU count alone supplies no RAM/storage/session allowance. Check artifact sizes against both `--max-artifact-bytes` and approved ingress/storage reservations.
2. **Bootstrap the catalog before enabling new Kaggle planning.** Start the controller without its two Kaggle configuration flags. Publish the approved application, agent and inputs with `artifact-put`, retaining returned SHA256/size records. Submit a fixed [Submission](application-contracts.md) with stable request/run/unit/package identities. Publication is not runtime approval; submission is not a scientific result.
3. **Enable managed execution only if approved.** Stop/join the bootstrap controller through its authorized lifecycle. Restart the **same root** with verified Linux runtime references in planning configuration and explicit service files. New plans require `input_staging`; existing owners may use qualified supplied `input`. These files are startup snapshots, not hot reload. Use standing approval for successive finite batches, not an external plan generator.
4. **Observe application and owner separately.** `status RUN_ID` reports acceptance/quiescence; `managed-status OWNER_ID` reports managed staging/submission/collection and uncertainty. ACKs, notebook status and logs are not acceptance. See [managed status](kaggle.md#managed-status-and-input-recovery) before intervening.
5. **For a planned managed controller change, close and drain first.** Use [managed-preparation-handoff](kaggle.md#live-managed-preparation-drain-and-exact-owner-recovery), then separately authorized stop/join/replacement. Confirm the replacement remains closed before explicit resume. A raw SIGTERM is not remote cancellation or proof of old-operation drain. Establish any native/helper quiescence separately.
6. **Recover the same originals.** Preserve root/configuration/request IDs, source pins, hints, candidates, ACKs, private checkpoints and original clock form/cutoffs. Unknown Start/PUT/Create/Save effects cannot be repeated, rebound or bypassed with new state/IDs. Fresh approved planning is for genuinely eligible new work, not an escape from unresolved ownership or held capacity.

All uppercase variables below are **operator-supplied placeholders**, not defaults. Server and operator certificates are distinct. Protect the root, logs and configuration. The validator executable/IDs/arguments must match the application; for the Python example, use its persistent approved Python executable plus separate `--validator-arg=-B` and `--validator-arg=/absolute/path/agent_validator.py`. Never copy the interpreter into a zipapp.

```sh
umask 077
# First catalog bootstrap: no Kaggle flags.
dist/local/hermes-controller --root "$STATE_ROOT" --listen "$LISTEN_ADDRESS" \
  --ca "$CONTROLLER_CA_PEM" --cert "$SERVER_CERT_PEM" --key "$SERVER_KEY_PEM" \
  --workers "$APPROVED_WORKER_IDS" --resource-policy "$RESOURCE_POLICY_JSON" \
  --runtime-id "$RUNTIME_ID" --validator-id "$VALIDATOR_ID" --profile-id "$PROFILE_ID" \
  --validator "$VALIDATOR_EXECUTABLE" --max-artifact-bytes "$APPROVED_ARTIFACT_LIMIT_BYTES" \
  >"$PRIVATE_CONTROLLER_LOG" 2>&1 &
CONTROLLER_PID=$!

dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" artifact-put "$APPROVED_ARTIFACT_FILE"
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" submit "$SUBMISSION_JSON"
dist/local/hermes --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$OPERATOR_CERT_PEM" --key "$OPERATOR_KEY_PEM" status "$RUN_ID"

# Only in the owning shell, at an authorized safe stop seam.
# An active managed deployment needs the handoff procedure first.
kill -TERM "$CONTROLLER_PID"
wait "$CONTROLLER_PID"
dist/local/hermes-controller check-quiescence --root "$STATE_ROOT"
```

For the managed restart, add `--kaggle-cpu-planning-config "$CPU_PLANNING_JSON"` and `--kaggle-cpu-service-config "$CPU_SERVICE_JSON"` to the controller command. Repeat the service flag for additional approved files. The offline inspector concerns local controller authority/owned children, not Kaggle termination, output completeness or external capacity. Never discover/kill another owner's process or inspect a live root as though its lock/children were released.

## Resource policy example

The following is a **complete synthetic startup policy**, not a production allowance or a claim about the reader's host. It models one physical host shared by controller and worker `synthetic-local`, with one `synthetic-local` process profile. Use it only after approving these limits and confirming actual capacity. The same profile can run the supplied synthetic executable or the Python example; runtime and validator identities remain separate configuration.

Save as a protected `resource-policy.json` and pass it to controller `--resource-policy`. That flag reads the **bare policy**, not an update envelope:

```json
{
  "schema_version": 1,
  "revision": 1,
  "controller_host_id": "synthetic-host",
  "hosts": [{
    "host_id": "synthetic-host",
    "worker_id": "synthetic-local",
    "limits": {"cpu_milli": 4000, "memory_bytes": 1073741824, "spool_bytes": 268435456},
    "baseline": {"cpu_milli": 500, "memory_bytes": 134217728, "spool_bytes": 33554432},
    "max_assignments": 1
  }],
  "profiles": [{
    "id": "synthetic-local",
    "allocation": {
      "resources": {"cpu_milli": 1000, "memory_bytes": 134217728, "spool_bytes": 33554432},
      "exclusive": false,
      "requires_hard_tree_memory": false
    },
    "conservative": true
  }],
  "transfer_slots": 1,
  "validator_slots": 1,
  "transfer_reservation": {"cpu_milli": 100, "memory_bytes": 4194304, "spool_bytes": 1048576},
  "validator_reservation": {"cpu_milli": 100, "memory_bytes": 67108864, "spool_bytes": 4194304},
  "allow_synthetic_backend": false
}
```

For an independently authorized change from revision 1 to 2, this **complete update request** adds a second transfer slot within the same illustrative limits. Read `hermes [TLS flags] resource-policy` first; use its actual current revision, not a guessed value:

```json
{
  "schema_version": 1,
  "request_id": "synthetic-policy-update-2",
  "expected_revision": 1,
  "policy": {
    "schema_version": 1,
    "revision": 2,
    "controller_host_id": "synthetic-host",
    "hosts": [{
      "host_id": "synthetic-host",
      "worker_id": "synthetic-local",
      "limits": {"cpu_milli": 4000, "memory_bytes": 1073741824, "spool_bytes": 268435456},
      "baseline": {"cpu_milli": 500, "memory_bytes": 134217728, "spool_bytes": 33554432},
      "max_assignments": 1
    }],
    "profiles": [{
      "id": "synthetic-local",
      "allocation": {
        "resources": {"cpu_milli": 1000, "memory_bytes": 134217728, "spool_bytes": 33554432},
        "exclusive": false,
        "requires_hard_tree_memory": false
      },
      "conservative": true
    }],
    "transfer_slots": 2,
    "validator_slots": 1,
    "transfer_reservation": {"cpu_milli": 100, "memory_bytes": 4194304, "spool_bytes": 1048576},
    "validator_reservation": {"cpu_milli": 100, "memory_bytes": 67108864, "spool_bytes": 4194304},
    "allow_synthetic_backend": false
  }
}
```

Submit it with `hermes [TLS flags] resource-policy POLICY_REQUEST.json`. Existing controller-host and host-worker bindings cannot be changed. A lost response replays the identical body and ID; a stale revision requires a fresh read and a separately reviewed request, not an attempt to bypass the check. Issued budgets keep their original pins. An unchanged historical startup policy honors a newer persisted head. See [Resource policy](reference.md#resource-policy) for bounds and update semantics.

## Configuration and transport

Provision [trust files and absolute executable paths](installation.md#credentials-and-trust) before starting. The exact [controller](reference.md#hermes-controller), [agent](reference.md#hermes-agent), and [operator](reference.md#hermes) flags live in Reference.

- Put operator global `--url`, `--ca`, `--cert`, and `--key` **before** the subcommand: `hermes [TLS flags] status RUN_ID`. Here `[TLS flags]` is notation to replace, not a literal argument.
- Supply leading-dash literal arguments as `--runtime-arg=-B` or `--validator-arg=-B`. There is no shell evaluation. Executable argv stays trusted local configuration, not submitted work.
- Match worker, runtime, validator, and profile IDs across configuration and submitted records. An artifact cap limits individual transfers; it never enlarges spool or resource approval.

Use one agent authority and one approved aggregate budget per physical host, including controller overhead when co-located. Observed CPU/RAM/free disk can restrict approved resources, never enlarge them. Unknown required enforcement blocks admission. Cooperative Go/OpenMP/BLAS thread hints are not hard CPU/RAM quotas or arbitrary-descendant containment.

Worker/session identities persist in the spool. Retained cache, work, output copies and pending write intents remain charged, even after raw ACK. There is no automatic garbage collector. Do not hide old work behind another root/identity or count digest-equal physical copies only once. Native capacity/containment rules belong in [design](design.md#agent-host-and-build-contract); tested limits belong in the [project README](../README.md#capabilities-and-evidence).

Fresh worker registration requires `total_spool_bytes`, the full retained-ledger snapshot,
including terminal but unretired data. Explicit zero is valid for an empty ledger; omission/null
is rejected. An older stored observation without this total cannot admit new connected work or
finite export. Upgrade/re-register the real original host; do not fabricate zero, clear spool or
replace identities. Original cached registration/poll outcomes and retained-owner recovery remain
supported. A retained poll nonce alone proves neither an unresolved outcome nor an empty one:
a confirmed-empty request may be reused while inventory is unchanged. There is no read-only
operator request-cache lookup; normal same-root poll replay can return original work.

This fresh-admission check does not revoke exact old Kaggle source pins, preparation/submission
rights, collection, ACKs, or archives. Default-off diagnostics remain supported. Future notebook
software comes from its approved artifact/template; rollover never licenses deleting old history.

## Logs and progress

Read the existing protected controller log/service log. Native `job_log` records carry controller-bound run/assignment/worker/session/package attribution, agent capture time, controller receipt time and JSON-quoted stderr text. Shared process preparation is assignment-scoped; Hermes does not guess unit identity from text. Applications must [emit useful stderr](application-contracts.md#logs-and-progress).

Native forwarding requires updated agents but no extra logging flag. With configured CPU services, `--kaggle-log-interval=1h` is the automatic default; `15m` shortens it and `0` disables it. It grants no planning/submission rights. On-demand `managed-logs` is a **fresh upstream observation**, not access to retained controller history. Hermes exposes no retained-log read API.

Logging is bounded and best-effort, independent of acceptance. Overflow or unavailable delivery drops bytes, reporting gaps when possible rather than blocking calculation. See [job observability](design.md#unified-job-observability) for queue/flush bounds. Finite agents write attributed batches to inherited stderr; offline exchange has only that local sink.

Kaggle observations are bounded snapshots with in-memory prefix suppression, not durable cursors or archival backfill. Restart/eviction may replay; truncation/outages may leave gaps. Read the [Kaggle observation limits](kaggle.md#bounded-exact-owned-kaggle-logs). Protect application text as private content. Upgrade only through separately authorized lifecycle; replacing the controller does not update pinned/running agents.

## Inspecting and repairing scheduling

Use the same global operator mTLS flags:

```sh
dist/local/hermes [TLS flags] unit-status RUN_ID UNIT_ID
dist/local/hermes [TLS flags] resource-status HOST_ID
dist/local/hermes [TLS flags] resource-policy
```

These are localized metadata operations, not provider downloads/cancellation or scientific changes. `unit-status` reports spec identity, accepted candidate, **all** outstanding `owners`, charged attempts/effective allowance, validation, missing dependencies, resource floors, approved profile candidates, and blockers. Legacy `owner` is only a representative. Fit is not current admission; observations/reservations/capabilities still apply. Candidate history is bounded, but inspection tokens bind full candidate metadata, not payload bytes. A blocker is not a study stop; independent eligible work continues. See [command responses](reference.md#command-responses) for omission and truncation fields.

Native `status` and `unit-status` expose acceptance and candidate identity, not Candidate file manifests or numerical payloads. There is no generic operator accepted-result export/artifact-get command. Do not substitute private database/root inspection or managed archive commands for that missing public interface.

### Unit repair

Ordinary automatic resource recovery needs no manual nudge when a qualified path already exists. For an exceptional approved scheduling repair, copy `spec_digest` and `inspection_token` from a fresh inspection into a private request:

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

Run `hermes [TLS flags] unit-repair REQUEST.json`. `grant_attempts` is explicitly 0 or 1, not a counter reset. Optional `minimum` is a resource vector (`cpu_milli`, `memory_bytes`, `spool_bytes`) that cannot lower the current minimum. `require_exclusive:true` requires a fitting approved exclusive profile; it supplies no extra capacity or change to immutable placement. Update unapproved profiles first through ordinary revision-checked `resource-policy POLICY_REQUEST.json`, not database edits.

For routine standing fixed-CPU interruptions, an explicitly configured
[ordinary interrupted retry policy](kaggle.md#ordinary-interrupted-retries-under-standing-policy)
automatically reserves eligible work after genuine original FINAL and released ownership, with
no retained/accepted candidate, unchanged meaning and remaining capped **existing** allowance.
It does not need a fresh human `unit-repair` per unit and does not submit a fake operator repair.
Its absolute total cap cannot increase current rights; missing historic base pins are not claims
about original binary bytes. Optional bounded exclusive placement is configured over already
approved profiles; notebook memory reporting is not typed per-member OOM or additional budget.
Unknown execution remains blocked. Preserve original FINAL/ACKs/charges/candidates and history;
no SQL clearing, attempt resets, replacement roots or replayed provider effects. Explicit manual
repair remains the separate revision/token-checked operation above when actually needed.

New policy revisions require positive `validator_reservation.cpu_milli`; validators and continuation adapters share helper reservations/thread hints. Historical zero-CPU metadata remains readable but cannot admit new helpers. An unchanged historical startup policy honors a newer persisted head; do not edit historical revisions.

Ordinary repair rejects accepted work, unresolved owners, retained candidates and domain rejection. It preserves history and clears only recognized operational scheduling reasons. Stale inspection fails atomically: re-inspect, understand the change and use a new request ID. A lost response replays the **same body and ID**, never a second grant.

### Validation and uncertain helper cleanup

`hermes [TLS flags] validation-retry REQUEST.json` is for an exhausted **operationally failed** retained candidate, not rejection. Use the complete [operator request shape](reference.md#operator-requests): original identity/token/reason, exact `candidate_digest`, and explicit `grant_attempts` of 0 or 1. This is a validator-attempt grant, not permission to recompute the unit. All relevant owned validator claims need positive cleanup. Candidates with automatic attempts remaining need no manual retry.

Only a live owner can record its actual child `Wait`; ordinary metadata contention may delay that positive write, not discard it under a short helper timeout. `started_exit_not_observed` remains charged if proof was lost. Restart, missing PID or expired validator runtime is not exit proof; no operator command clears that uncertainty. A separately approved policy update may add helper slots within host limits while uncertain claims stay charged. Validation remains serial; adapters share those slots.

`reserved_never_launched` is different: after stopping/joining the old controller, same-root restart clears only prior-instance `started=false` claims and proven scratch. Positive no-start/failed-Start/returned-IO cleanup uses the joined controller lifetime; interrupted cleanup retains charges for safe startup handling. There is no watchdog, force-clear command or permission to clear an unknown started child.

### Explicit terminal-finite missing-only overlap

This is separate from [automatic demand-blocked recovery](kaggle.md#demand-blocked-recovery-and-redundant-cancellation-requests). After explicit duplicate-computation approval, use ordinary `unit-repair` with fresh original bindings, `grant_attempts:0`, no `minimum`, `require_exclusive:false`, and this **object-field fragment**, not a complete request:

```json
"terminal_finite_overlap": {
  "accept_duplicate_execution": true,
  "owners": [
    {"assignment_id":"<original-owner>","assignment_digest":"<exact-original-digest>"}
  ]
}
```

This fragment supplements the complete request; list **every** owner. All originals must have exact known fixed-CPU managed bundle/execution/input/source pins and no genuine SDK final. Conditional enrollment while originals still execute is not termination proof: only later persisted qualified logical terminal evidence and slot release permit a replacement seal. Retained candidates, rejection, acceptance, unknown/nonfinite ownership or exhausted original allowance refuse approval.

The ready independent run/current workflow stage supplies demand. Ordinary scheduling rechecks exact bindings, owner set, readiness, no candidates, terminal state, resources and original attempt allowance before one additional assignment. Old owners/charges remain. Status exposes `terminal_finite_overlap_request` and consumed `terminal_finite_overlap_assignment`. New request IDs cannot re-arm it; generic no-start/expiry/final refunds do not restore permission or automatic429 fallback.

Only the existing exact clean CPU capacity-refusal transaction can release consumption for its own positively never-admitted reservation. Explicit pre-submit retirement has a separate predecessor-bound [consent renewal](kaggle.md#live-managed-preparation-drain-and-exact-owner-recovery). Original pins/nonces/history remain. Configure the prospective CPU unit cap before fresh recovery seals. First-valid acceptance remains authoritative; all-original-members-accepted closure never invents SDK finals, complete collection or VM erasure.

## Native assignment lifetimes

Normal **new connected-native** work has no implicit framework execution expiry: `stop_new_units_at`, `terminate_at`, `handoff_deadline` are all absent. There is no synthetic 5/6/7-minute fallback, long substitute horizon, customer mode flag or watchdog. Removed `--native-stop-after`, `--native-terminate-after`, `--native-handoff-after` flags are not supported.

Omission is authorized only by synchronous authenticated `/v1/reconcile` for the original assignment/session/digest, with matching approved nonfinite native registration/admission. The agent persists `native_clock_assignment_digest`. Older/false attestation, stale digest, budgetless state and finite/Kaggle receive-crash prefixes fail closed; fixed-Kaggle approval cannot supply native permission.

Execution uses the caller lifetime, actual run/worker drain, owned signals/Wait, real resource/storage failures and independent scientific guards. Input/preparation/grants/exit observation acquire no assignment-relative expiry. HTTP/metadata bounds, the validator's five seconds and short failed-enforcement observation remain operation-specific. **The operator's scheduled drain must actually be delivered**; controller unavailability does not create a fallback expiry. Missing exit proof keeps uncertainty.

Compatible controller/agent upgrades require separate lifecycle authority. Old bounded assignments, replay, digests and controls retain their exact nonzero clocks, even after expiry. Registered-native finite export remains explicitly bounded. Applications and validators must handle original clock context without weakening scientific rules; see [application contracts](application-contracts.md#assignment-clocks).

## Drain and native recovery

Prepare the [run/worker control request](reference.md#operator-requests) with stable request ID, exact target, current revision, action, and finite drain termination time. It persists pause/assignment controls before `intent_persisted`; that ACK is **not completed drain**. Use `control-status run:ID` or `control-status worker:ID` for revision/barriers/live work/uncertainty. Unknown targets fail; a known uncontrolled target starts at revision zero.

Grant/drain serialize on the agent journal. The acknowledged boundary closes later grants; already granted work may finish under the earlier original/operator cutoff. Signals use owned handles and one `Wait`, not PID discovery/adoption. Resume permits future issuance, never reverses an issued drain. Barriers survive restart. Quiescence, raw delivery and final inventory remain distinct; unreachable agents and clock expiry alone do not release ownership.

A marker-free retained receipt reconciles before starting. A preparation/unit-start marker without positive quiescence stays uncertain after restart: retain journals/candidates and refuse new starts. Proven quiescent work republishes results/finals without recomputing an accepted prefix.

Use the [lost-spool request](reference.md#operator-requests) only for **positive exact termination or completed machine shutdown AND irrecoverable spool loss**, bound to original assignment/worker/session with evidence/reason. It is not an overlap override. Reconcile retained candidates/validation first, then record operational data loss and retry only missing units within original allowance. Late old finals cannot refund or rewrite a new owner's accounting; late candidates retain normal validation. Never use lost-spool for retained data.

## Retained-spool native termination recovery

Use only for original connected-native work (bounded or attested omitted clocks), retained spool, and **independently established exact execution termination or completed machine shutdown**. A planned reboot, signal request, absent PID, free lock or zero pending candidates is not proof. The command neither stops nor discovers a process. Without real proof, report the needed intervention.

1. Keep starts disabled; preserve original root/identity. Inspect current/postboot state:

```sh
dist/local/hermes-agent check-quiescence --root "$ORIGINAL_AGENT_ROOT"
```

It is read-only under the host lock, signals nothing and returns nonzero while uncertain. Retain stdout. It enumerates all indexed owners (maximum 64), with root worker/session/state/reason/pending-delivery and per-assignment IDs/digests/raw `journal_digest`, process/quiescence/uncertainty/start/candidate/delivery/final facts. No scientific payload is opened. Pending delivery includes each undelivered candidate **plus one unfinished FINAL ACK**, even for uncertain journals; it is not a lost-result or exit count. Invalid/mixed/legacy metadata blocks recovery.

2. Prepare one strict regular non-symlink JSON request (at most 1 MiB) per original owner:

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
  "reason": "Truthful completed shutdown evidence covering this original execution"
}
```

Allowed evidence kinds are `operator_exact_execution_terminated` and `operator_confirmed_machine_shutdown`; both need positive external evidence and explicit true assertion. Reason is required, at most 4096 bytes. Unknown force/renewal/spool-loss fields fail. Preserve exact ID/body.

For **one already-computed but unjournaled closed result**, optionally add both `closed_manifest_path` (exact relative original-work-output path) and `closed_candidate_digest` (`contracts.Digest` of decoded `Candidate`, not raw file hash). Never scan/synthesize output to guess a selection. It must be the single next already-started/unrecorded grant with original unit/spec/assignment/attempt and still-held admitted allocation. Aliases/nonregular/outside-root paths, byte/digest/metadata mismatches fail.

Selection is consumed durably with proof before ingestion. Each unfinished ingestion replays original reconciliation and reads the exact current own-host worker budget via `/v1/worker-budget?session=...&assignment=...`. Older controllers without that route cannot ingest a selection. Original quota, current/original host spool, all retained/pending bytes and actual total/free disk still apply; no CPU/RAM readmission or storage exception occurs. An interrupted selection must replay the **same full request** before FINAL; delivery-only replay cannot discard it. Once recorded, replay needs no source reopening.

3. Use compatible updated controller/agent binaries, original worker mTLS and artifact bound. Agent subcommand flags go **after** the subcommand:

```sh
dist/local/hermes-agent recover-terminated --root "$ORIGINAL_AGENT_ROOT" \
  --url "$CONTROLLER_URL" --ca "$CONTROLLER_CA_PEM" \
  --cert "$ORIGINAL_WORKER_CERT_PEM" --key "$ORIGINAL_WORKER_KEY_PEM" \
  --max-artifact-bytes "$ORIGINAL_ARTIFACT_LIMIT_BYTES" "$CONFIRMATION_JSON"
```

Recovery validates the initialized supported root/spool/journal bindings and rejects active, finite, stale, corrupt or unattested state. It does not initialize/migrate/clean a root, register, poll, admit, launch or resume. Only that owner receives durable confirmation/closed gate/external quiescence. It resolves controller uncertainty, then performs ordinary receipt/candidate delivery, independent validation, FINAL partition/ACK and archive. Confirmation alone releases nothing; only genuine never-started reservations refund. Started units remain charged and accepted work is never replayed.

Receipts include original identities/evidence, `final_acknowledged`, `archived`, candidate/delivery/completed/interrupted/never-started counts. Counts are inventory, not acceptance. Errors after proof emit partial receipt and nonzero exit. Default administrative timeout is 1m; positive `--timeout` bounds recovery/delivery, not old execution. Interrupted progress remains recoverable. Exact replay resumes despite subsequent journal-hash changes and is network-free once archived/acknowledged; changed bodies cannot replace consumed proof.

4. Repeat for every original uncertain owner, then re-inspect. A sibling's success is not proof. Recovery never resumes paused issuance; only the operational owner may authorize same-root normal starts, explicit resume and scheduled drain.

## Registered-host finite exchange

This mode requires actual registered native Darwin capacity and matching `darwin/amd64` `v1` or `darwin/arm64` `v8.0` runtime identity. It is not cold-host/Linux admission; [fixed-profile Kaggle](kaggle.md) is separate. Local synthetic real-mTLS exchange tests do not qualify physical hosts, scientific acceptance or hard quotas.

### Runtime approval

Provision the controller's versioned `--finite-runtime-config` approval with already verified catalog descriptors, then the agent's separate `--approved-runtimes` bindings; see [native-agent configuration](reference.md#native-agent-configuration). The controller approves descriptors, not argv or remote execution. An empty approval disables future exports. No file on restart means no restored future-export approval; old bundles/import/status remain usable. Bootstrap missing bytes without approval, publish, then restart with references.

The agent's `--approved-runtimes` file is a strict **array** of `agent.FiniteRuntimeBinding`: exact `reference`, approved absolute executable `argv`, and `support_paths` for every support digest. It is not the controller's versioned envelope. Deployment bytes/target/ISA/digests must match; protect external read-only sources throughout execution. Source bytes outside managed roots are deployment-storage responsibility, not SDK spool; every managed copy is separately charged.

### CLI sequence

Supply original registered host/session, graph/export request, runtime files, resource policy and mTLS. The illustrative request below uses bundle ID `synthetic-bundle`. The 32 MiB artifact cap is an example, not capacity approval. Register under the host root lock; stale inventory requires real re-registration, not fabricated observations.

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
  --approved-runtimes /absolute/synthetic/agent-runtimes.json --max-artifact-bytes 33554432

dist/local/hermes --url https://localhost:8443 --ca /absolute/tls/ca.pem \
  --cert /absolute/tls/operator-cert.pem --key /absolute/tls/operator-key.pem \
  finite-import /absolute/synthetic-host-state/exchange/synthetic-bundle

dist/local/hermes-agent finite-ack --root /absolute/synthetic-host-state \
  --ack /absolute/synthetic-host-state/exchange/synthetic-bundle/ack.json
```

Registration mutates actual inventory but never polls/executes. Export seals before returning. Agent finite subcommands use named flags; `finite-run` has no connected TLS client, and `finite-ack` consumes only original root/genuine ACK. `--max-concurrent` defaults to 64 but cannot enlarge approval. Preserve nonzero execution/import outcomes, partial bytes and ACKs; never repeat computation merely because a command failed.

### Sealed transport and ACKs

`FiniteExportRequest` contains version, stable request ID, safe bundle ID, registered worker/session/host, `member_limit` (1–64) and absolute ordered stop/terminate/handoff clocks, not runtime/argv selection. Returned identity/count/bounds are checked before destination writes. Same-request replay recovers the same sealed authority; bundles cannot be copied into a second execution.

Input transport contains `bundle.json` and `blobs/<sha256>`, in a dedicated exclusively owned cache. It is not SDK output and the CLI promises no local quota. No concurrent publishers/foreign replacement/mixed-use directory is supported. Verified files publish atomically; manifest is last. Transfer/ENOSPC failure retries the same request/bundle and original cutoffs, never releases owners or refreshes clocks.

Output defaults to `<hostRoot>/exchange/<bundle_id>/`: sealed bundle, `candidates/<digest>.json`, `blobs/<sha256>` and available `finals/<assignmentDigest>.json`. There is no global completion marker. Partial import preserves good members even when another is incomplete. Only fixed-Kaggle mode supports the separate [compact publication root](kaggle.md#bootstrap-and-publication-layout).

Finite-specific artifact ingress binds exact bundle/member/assignment and original output credit; ordinary operator PUT gains no credit override. Import durably updates genuine `ack.json` (`FiniteImportAck`) after each successful/recovered ACK: bundle identity and member `assignment_digest`, `raw_published`, `reconciliation_revision`, `final_digest`, `resource_stop_acknowledged`. Raw/final ACK is not scientific acceptance. Apply only the genuine controller ACK to the original host; local output, exit codes, elapsed time or empty inventories cannot manufacture one. Bytes remain retained/charged after ACK.

Finite work has no live refill/drain connection. Retained started work without positive exit stays uncertain; clock expiry/controller silence/PID absence never releases it. Reconcile final/retained results before missing-only retry. A pending connected poll or unresolved prior host work cannot be hidden by a new identity/root.

## Workflow continuation

`workflow-register FILE`, `workflow-control FILE` and `workflow-status WORKFLOW_ID` use normal operator TLS and strict versioned registration/control records. Preserve request IDs. Applications supply graphs/settings/decision identities, never executable argv or server approval. Every current-stage unit must be canonically accepted before either continuation mode invokes the adapter; an accepted decision alone does not pass this barrier. Execution quiescence is separate. See [adapter contracts](application-contracts.md#continuation-adapters).

Provision controller `--workflow-adapter-config FILE` through the [application and validator configuration reference](reference.md#application-and-validator-configuration). The trusted side-effect-free leaf adapter's protected runtime copy, scratch, and invocations consume controller storage/helper budget; failed partial copies remain charged. Timeout bounds one callback, not workflow lifetime.

Workflow metadata/status/control routes are always present. Without approval, registration returns 503 and no continuation loop runs. With approval, the controller verifies its private executable copy and continues asynchronously; insufficient capacity waits without consuming callback attempts. Shutdown cancels/joins validators/adapters before authority closes. Accepted-state references, successor request intent and explicit stop persist across restart without manual phase forwarding.
