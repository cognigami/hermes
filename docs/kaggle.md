# Managed Kaggle CPU sessions

Read the common [operator workflow](operations.md#operator-start-status-stop-and-recovery) first. This guide owns managed setup, observation, and recovery procedures. [Reference](reference.md#kaggle-planning) defines configuration and commands; [Kaggle adapter design](kaggle-adapter-design.md) owns provider lifecycle and recovery contracts. The [project README](../README.md#capabilities-and-evidence) owns tested coverage. Examples are not account entitlement or execution permission.

The current backend uses generated Python bootstrap, the Go finite agent and an approved application runtime. The controller stays on macOS. Execution needs no live controller connection; automatic collection does. Python applications may use a qualified image interpreter without copying it. Windows/GPU and live refill of running notebooks are unsupported. Successive **new finite batches** are supported through standing approval; real-account turnover/recovery remains unqualified.

## Contents

- [Planning approval](#planning-approval)
- [Fixed-Kaggle execution clock forms](#fixed-kaggle-execution-clock-forms)
- [CPU service configuration](#cpu-service-configuration)
- [Bootstrap and publication layout](#bootstrap-and-publication-layout)
- [Standing successive finite sessions](#standing-successive-finite-sessions)
- [Managed status and input recovery](#managed-status-and-input-recovery)
- [Planned handoff and live preparation recovery](#live-managed-preparation-drain-and-exact-owner-recovery)
- [Stopped pre-submit recovery](#stopped-pre-submit-preparation-recovery)
- [Exact-owned logs](#bounded-exact-owned-kaggle-logs)
- [Saved-output requests and archive retrieval](#operator-local-saved-output-download-requests)
- [Demand-blocked recovery and cancellation](#demand-blocked-recovery-and-redundant-cancellation-requests)

## Planning approval

The fixed profile supplies **4000 milliCPU**, not inferred RAM/storage/process/session allowances. The issued `HostBudget` remains the sole resource/baseline/process/storage authority. Members share that snapshot; reservations must fit approval and actual environment capacity. Planning is not provider dispatch.

Before enabling `--kaggle-cpu-planning-config FILE`:

1. Approve a worker-free host template in the resource policy, an explicit fixed CPU profile, and the Linux `amd64` / ISA `v1` runtime artifacts. Publish their exact bytes into the verified catalog while planning is disabled.
2. Choose the global session ceiling and per-session process ceiling. They are separate limits; adding service files does not multiply the global allowance.
3. Choose bounded or omitted execution clocks coherently. The [service skeleton](#service-configuration-skeleton) below uses qualified omission throughout.
4. Start the same root with the approved planning file and service file after its separately authorized lifecycle seam. Use [Reference](reference.md#kaggle-planning) for every field, bound, and restart effect.

`max_units_per_assignment` caps units in each new assignment, not `member_limit` (assignment/process members). It is not a clock, request/profile/SDK field, or additional budget. For example, four members may each receive one unit with cap 1. It affects only fresh fixed-CPU selection, not existing packets/replay, connected-native or registered-finite work. Unselected tails remain eligible. It is not part of the frozen standing configuration digest; tightening it can govern the next fresh standing seal without changing old owners.

Planning approval is applied once before HTTP serving. It contains runtime descriptors, not argv; there is no hot reload or remote approval endpoint. Bootstrap missing artifact bytes without planning, publish with adequate approved ingress/storage, then restart with verified references. No file means no future planning approval on a new instance; existing bundle GET/import/ACK/status and original request replay remain available.

`KaggleCPUPlanRequest` supplies `schema_version`, stable `request_id`, safe `bundle_id`, `member_limit` (1–64), and its coherent clock form. It cannot select profile/runtime/argv/worker/session/host/policy/capacity. Owner ID is `managed-` plus lowercase SHA256 of exact bundle-ID bytes; worker/session/host derive from that owner, not notebook/dataset slug. Selection is global: there is no run/workflow filter. Accepted work, retained candidates and unresolved owners are not new remainder.

### Ordinary interrupted retries under standing policy

Routine positively finalized interrupted units need no per-unit operator prompt when this explicit
server-local approval covers them. It applies only to fresh **standing** fixed-CPU reservations;
manual/direct plans, uncertain execution, retained/rejected/accepted candidates, exhausted
allowance and ordinary resource-stop/overlap recovery retain their separate contracts.

Example fragment in the planning approval (replace placeholders with exact approved identities):

```json
"ordinary_interrupted_retry": {
  "enabled": true,
  "scopes": [{
    "service_id": "ORIGINAL_FAILED_STANDING_SERVICE",
    "configuration_digest": "EXACT_ORIGINAL_TEMPLATE_DIGEST",
    "run_ids": ["OPTIONAL_EXACT_RUN"],
    "max_total_attempts": 2
  }],
  "memory_isolation": {
    "profile_ids": ["ALREADY_APPROVED_EXCLUSIVE_PROFILE"],
    "max_isolated_seals_per_unit": 1,
    "unknown_classification": "isolate"
  }
}
```

The absolute TOTAL-attempt cap only restricts each unit's current effective allowance and any
known stricter first-base pin plus existing explicit grants; it adds no attempt, resets no counter
and does not claim historical binary proof for legacy rows. The example permits at most a second
charged execution after the first. Genuine original FINAL.Interrupted/released ownership and
**no** retained candidate remain mandatory, with unchanged unit/spec and normal approved
placement. Source service/digest scope is exact; optional nonempty `run_ids` narrows it. Scope,
run/profile lists and positive caps are bounded; required/approval-bearing nulls and unknown
fields fail strict decoding. A disabled policy grants no approval; use the [retry configuration reference](reference.md#kaggle-planning) for its exact omission and null rules.

`memory_isolation` is optional. With it, safe notebook-reported memory selects an already approved
fitting exclusive profile, one unit in one member of a **new** notebook. It neither measures
per-member demand nor manufactures typed resource evidence. Missing/unspecified ERROR
classification defaults to `hold`; explicit `isolate` conservatively covers that uncertainty, not
unknown original execution. Known COMPLETE/cancellation and policy without memory isolation
use ordinary eligible placement. No-fit or consumed isolation cap never falls back to shared.

The isolated-seal cap is per run/unit, **not** a global concurrency cap. It counts committed seals
even after genuine no-start/refusal/pre-submit refunds; those restore the interruption blocker,
including after disabling policy. Normal global `managed.max_sessions` counts **all** fixed-CPU
slot-held owners across original/recovery-only/future identities and uncertain phases: adding a
second entry grants no second session allowance. `workers_per_session` remains its frozen upper
bound, not changed to implement isolation. Existing monotone floors/immutable requirements win.

An old source can retry into a different already approved future standing template. Include both
original and future source identities/digests if later future interruptions should be covered;
there is no inherited scope enlargement. Use the [pure template digest preview](#optional-worker-memory-diagnostics)
before startup, never seal merely to discover a digest. Admission/no-fit/cap/unknown-classification
blockers remain visible through ordinary unit status while independent work continues. Restart
re-evaluates original metadata; no asynchronous clear/requeue or new request IDs mimic human repair.
Disabling approval affects only future standing reservations; retain compatible code and history for old receipts.

### Manual plan and input transport

```sh
dist/local/hermes [TLS flags] kaggle-cpu-plan REQUEST.json PRIVATE_INPUT_DIRECTORY
```

This calls operator-only `POST /v1/finite/kaggle-cpu-plan` and emits the sealed bundle/artifacts; it does not contact Kaggle or register a notebook. Before artifact GET/writes it verifies canonical bundle/profile/budget/runtime, requested count/identity and no extended original bounds. Use the dedicated exclusive [finite transport cache](operations.md#sealed-transport-and-acks). Copy failure retries the same request/bundle; never create substitute identities. Managed execution normally uses the configured caller below, not manual forwarding.

Use supported operator commands and frozen service configuration. Internal controller entrypoints are not application integration interfaces.

## Fixed-Kaggle execution clock forms

Choose a coherent form for **new work**; never rewrite issued plans/profiles/bundles. Registered-native finite export remains bounded. Connected-native omission has [separate authenticated authority](operations.md#native-assignment-lifetimes).

| Field group | Legacy bounded form | Qualified omission form |
|---|---|---|
| CPU request / issued assignments | Positive ordered `stop_new_units_at`, `terminate_at`, `handoff_deadline` | All three keys absent |
| Approved CPU profile | Positive `max_session_seconds` | Key absent in a new approved profile |
| Standing approval | Positive ordered `stop_after_millis`, `terminate_after_millis`, `handoff_after_millis` | All three keys absent |
| SaveKernel request | Original positive `sessionTimeoutSeconds` | Key absent |

```json
{"schema_version":1,"request_id":"future-request","bundle_id":"future-batch","member_limit":1}
```

That omission example is not permission by itself: the configured profile, all members, standing template and independent SDK local approval must match. Null, zero, partial/mixed triples fail, including service DTOs. Old canonical bytes/digests/replay/source retain exact meaning. Older agents reject omission; update future agents, never a running notebook or old root.

No hidden stage/grant/supervisor/handoff deadline or inactivity watchdog replaces omitted execution clocks. Original `issued_at` remains identity metadata. Without a start cutoff there is no timed pre-submit-expiry refund. Optional standing `dispatch_until` limits only fresh seals. Provider/network bounds and the validator's five-second limit remain independent. Applications must support coherent omission while preserving scientific guards and [trusted original validation context](application-contracts.md#trusted-original-assignment-context). Platform expiry can still lose an atomic unit/output without SDK finals; no unlimited-cloud, checkpoint/resume or successful-flush guarantee follows.

## CPU service configuration

Select exactly one service mode and one input mode:

| Selection | Use |
|---|---|
| `owner_id` | Recover/advance one existing sealed owner without granting new planning rights |
| `plan_request` | Issue one explicitly approved plan using automatic `input_staging` |
| `standing` | Issue successive finite batches using automatic `input_staging` |
| Supplied `input` | Exact prequalified private dataset/version/inventory for an existing owner, not live readiness proof |
| `input_staging` | Stage original verified bytes and create private input; positive input identity alone cannot skip persisted readiness |
| `recovery_only:true` | Standing-only: retain the original template for old-owner recovery without fresh ordinals |

Read the absolute service path once at startup with `--kaggle-cpu-service-config FILE`; repeat only for approved additional entries. No hot reload or credential reload exists. Empty flags construct no CPU client/cadence and read no CPU/auth/CA files. Every entry must pass startup checks before any runner starts. Exact fields, file rules, defaults, and bounds belong in [Kaggle service configuration](reference.md#kaggle-service-configuration).

Controller owner, notebook owner/slug, and dataset owner/slug are distinct. None is inferred from credentials. Agent build version must match the approved artifact, not a descriptive label; do not execute a Linux binary on macOS to guess it. The application runtime is not the agent. Configuration cannot change an issued profile or enlarge its memory, spool, process, or lifetime approval.

### Service configuration skeleton

These paired objects show **complete configuration shapes**, not usable live files. Replace every angle-bracket placeholder and illustrative byte count with approved values. Reuse the exact runtime descriptor in both files, and its `<RUNTIME_SHA256>` in the mounted path. `<AGENT_SHA256>`, size, and version must come from the approved Linux agent artifact. No synthetic digest stands in for a catalog record.

Prerequisite policy addition: approve a worker-free host `synthetic-kaggle-template` with explicit capacity, baseline, and process count. For this illustration, its limits are 4000 milliCPU, 1 GiB memory, and 256 MiB spool; baseline is 500 milliCPU, 128 MiB memory, and 32 MiB spool, with `max_assignments:1`. The existing `synthetic-local` profile from the [common policy example](operations.md#resource-policy-example) fits. Add the template through the ordinary revision-checked policy procedure; do not alter an existing worker binding or fabricate a host observation. These numbers are examples, not inferred Kaggle RAM/storage.

Planning file:

```json
{
  "schema_version": 1,
  "profile": {
    "schema_version": 1,
    "id": "synthetic-kaggle-cpu",
    "revision": 1,
    "capacity": {"cpu_milli": 4000, "memory_bytes": 1073741824, "spool_bytes": 268435456},
    "goarch": "amd64",
    "isa_baseline": "v1"
  },
  "policy_host_template_id": "synthetic-kaggle-template",
  "approved_runtimes": [{
    "runtime": "synthetic-v1",
    "goos": "linux",
    "goarch": "amd64",
    "isa_baseline": "v1",
    "executable": {"digest": "<RUNTIME_SHA256>", "size": 1048576, "media_type": "application/octet-stream"}
  }],
  "managed": {"max_sessions": 1, "workers_per_session": 1},
  "max_units_per_assignment": 1
}
```

Service file, saved at an approved absolute path:

```json
{
  "schema_version": 1,
  "plan_request": {
    "schema_version": 1,
    "request_id": "synthetic-kaggle-request",
    "bundle_id": "synthetic-kaggle-batch",
    "member_limit": 1
  },
  "interval_millis": 1000,
  "http": {
    "origin": "https://api.kaggle.com",
    "owner": "<APPROVED_NOTEBOOK_OWNER>",
    "slug": "<APPROVED_UNIQUE_NOTEBOOK_SLUG>",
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
      "owner": "<APPROVED_DATASET_OWNER>",
      "slug": "<APPROVED_UNIQUE_INPUT_SLUG>",
      "title": "Approved synthetic Hermes input",
      "license_name": "other"
    },
    "upload_origins": ["https://www.googleapis.com", "https://www.googleapis.com:443"]
  },
  "bootstrap": {
    "input_root": "/kaggle/input/datasets/<APPROVED_DATASET_OWNER>/<APPROVED_UNIQUE_INPUT_SLUG>",
    "agent_path": "/kaggle/input/datasets/<APPROVED_DATASET_OWNER>/<APPROVED_UNIQUE_INPUT_SLUG>/hermes-agent",
    "agent_artifact": {"digest": "<AGENT_SHA256>", "size": 10485760, "media_type": "application/octet-stream"},
    "agent_version": "<APPROVED_AGENT_BUILD_VERSION>",
    "runtimes": [{
      "reference": {
        "runtime": "synthetic-v1",
        "goos": "linux",
        "goarch": "amd64",
        "isa_baseline": "v1",
        "executable": {"digest": "<RUNTIME_SHA256>", "size": 1048576, "media_type": "application/octet-stream"}
      },
      "argv": ["/kaggle/input/datasets/<APPROVED_DATASET_OWNER>/<APPROVED_UNIQUE_INPUT_SLUG>/blobs/<RUNTIME_SHA256>"],
      "support_paths": {}
    }],
    "private_root": "/kaggle/temp/hermes-private",
    "saved_working_root": "/kaggle/working",
    "publication_root": "/kaggle/working/hermes-publication",
    "metadata_directory": "/kaggle/temp/hermes-metadata",
    "deployment_budget_bytes": 16777216,
    "max_artifact_bytes": 20971520
  }
}
```

The profile and request omit execution clocks together; local SDK approval must match. Diagnostics are off by omission. The runtime uses the supplied synthetic executable, not a Python launcher. All example paths require independent mount/writability qualification. Runtime support artifacts, when needed, require matching references and paths too.

Cadence, byte caps, and the 240-second **per-HTTP-call** timeout are illustrative, not defaults or throughput guarantees. Deployment metadata and executable copies must fit the original baseline spool; verify actual serialized metadata and artifact sizes, not just these example numbers. For bounded work, use the complete original clock forms throughout. A longer HTTP timeout never renews execution cutoffs or authorizes another effect. Existing-owner supplied mode instead uses `owner_id` plus exact `input`; never invent a ref for an uncreated dataset or unsealed bundle.

### Credentials, origins and startup

Keep origins distinct: authenticated API `https://api.kaggle.com`; observed upload origin `https://www.googleapis.com`; qualified output origin `https://www.kaggleusercontent.com:443`. Literal `:443` variants are separate exact entries. No wildcard/suffix/scheme relaxation or automatic fallback. An unexpected origin is unresolved, not permission to widen an issued attempt. Upload/download capability **paths as well as query values** are credentials; never paste full locations into logs/prompts/reviews.

The authorization file is strict JSON `{"schema_version":1,"authorization":"<complete Authorization header value>"}`, at most 16 KiB, regular, non-followed, owned by the current service UID or root, and exactly mode `0400` or `0600` without special bits. Empty/edge-whitespace/control values fail with static safe diagnostics. It is read once into API-origin-confined memory, never notebook source/environment/cookies/signed-download headers. The bounded regular public CA file supplies TLS1.3 roots/hostname verification; no insecure/default-root fallback. All entries/auth/CA/client/duplicate identity checks finish before any runner starts, as does parsing the server certificate/key. There is no account discovery, config upload or credential reload.

New-plan callers wait only for exact no-work, held-capacity or controller-admission conditions; identity/SQL/postcommit errors stay fatal. Expired unissued bounded entries log once and idle; cached issued replay wins before expiry checks and reloads current owner state. Exact-owner runners cannot claim another owner's work. Shutdown cancels/joins loops/transports before root authority closes; independent fatal errors are not hidden by cancellation.

## Bootstrap and publication layout

For a sealed bundle containing `kaggle_cpu`, `hermes-agent finite-run` requires
`--approved-kaggle-cpu-profile FILE`: the exact independently provisioned profile object,
plus the normal independent `--approved-runtimes` bindings. This mode requires Linux;
the flag cannot convert a native bundle and is rejected by `register`. Generated notebooks
supply the approved profile file through this same path; a received bundle is not its own approval.

Automatic manifest paths are `hermes-agent` and `blobs/<digest>`. Under approved `input_root`, `agent_path` selects the former and runtime `argv[0]` its original digest path. The observed `/kaggle/input/datasets/OWNER/SLUG` mount is qualified only for the exercised setup. Verify writable parents independently; no temporary-path fallback, hidden download or interpreter relocation exists.

The renderer verifies regular mounted agent/runtime/support bytes. Executables deploy upfront to exclusive mode `0500` `exec-<digest>` leaves in `metadata_directory`, outside input/private/publication/SavedWorking roots. Existing targets may be reused only with exact bytes/size/mode; partial, foreign or aliased paths fail without overwrite/chmod/alternate copies. Runtime location compatibility is application-owned; relative libraries/support are not inferred relocatable.

That directory contains four bounded files: `sealed-bundle.json`, `approved-profile.json`, `approved-runtimes.json`, `input-manifest.json`. Final rewritten metadata plus every distinct executable copy must fit `deployment_budget_bytes`, an explicit **portion of original baseline spool**, not extra capacity. All verify before build/target/protocol check and one finite-run. Child environment is allowlisted; credentials/controller registration/refill/installers are absent.

The **entire rendered UTF-8 notebook**, including stamp/base64/JSON, is at most 1 MiB. Embedded configuration is zlib-compressed then base64-encoded, but reconstructed metadata bytes/digests/budget remain exact. `PreparedSource` is published/charged/pinned before submit intent and Save; recovery uses those opaque original bytes, never rerenders for changed configuration. The exact source/private input/bundle/profile/publication binding must correlate before execution becomes verified. Unverified positive version hints permit only exact-version resolve; never latest lookup or blind Save.

### Compact output

Fixed-Kaggle `finite-run --publication-root ABS_DIR` publishes directly to an existing real canonical dedicated empty root physically disjoint from the private root. Default remains `<hostRoot>/exchange/<bundle_id>/`. The compact root contains `bundle.json`, `blobs/`, `candidates/`, `finals/`, reserved `pending/` and `.hermes-publication.lock`; genuine `ack.json` may later appear. Explicit v1 adds only the [bounded memory sidecar](#optional-worker-memory-diagnostics); legacy mode adds no directory. The held zero-length regular lock/root device/inode binding persists before payload writes. Recovery must explicitly supply the same bound root, never recreate its missing guard. It is exclusive local ownership, not copied-root/backup rollback forensics.

All retained/output/pending physical copies are charged in the existing spool ledger, including transient copies and acknowledged bytes. Actual destination free disk also restricts writes. Missing/reinitialized/mismatched ledger/root/guard fails closed. External approved read-only sources remain deployment-storage responsibility; managed copies are not free.

Profile-only `--bundle-metadata FILE` changes only the bounded regular sealed metadata source; `--bundle` still selects read-only blobs. It adds no identity/clock authority or input-mount write. `finite-ack` resolves original publication/ACK binding from the private root without a new publication flag.

One immutable saved-root-relative `PublicationPrefix` binds source and collection. List strips only that exact prefix plus `/`; open prepends it once. Only exact lock and `pending/<64 lowercase hex>` housekeeping is skipped. Adjacent/outside names are ignored; foreign paths **inside** the subtree fail without discarding good prefixes. Optional listing size remains unknown when absent; supplied lengths must match bounded reads. Listing EOF never proves a complete snapshot. Exact opens use fresh signed locations, only implemented 301/302 handoff and explicit origins, without API auth/cookies. Source/metadata/stream errors retain original uncertainty and progress.

## Standing successive finite sessions

To adapt the [service skeleton](#service-configuration-skeleton) for at most two successive seals, replace its entire `plan_request` object with this **fragment**; do not retain `plan_request` or add `owner_id`:

```json
"standing": {
  "service_id": "approved-synthetic-service",
  "member_limit": 1,
  "max_sealed_batches": 2
}
```

Keep the matching omitted-lifetime planning profile. Set `http.capacity_refusal_cooldown_millis` to an explicitly approved positive value (for example, illustrative `60000`), `http.slug` to `synthetic-notebook-{sequence}`, and `input_staging.dataset.slug` to `synthetic-input-{sequence}`. Set `bootstrap.input_root` to `/kaggle/input/datasets/<APPROVED_DATASET_OWNER>/{dataset_slug}`, `agent_path` to that root plus `/hermes-agent`, and runtime `argv[0]` to that root plus `/blobs/<RUNTIME_SHA256>`. Keep the same approved account, artifact records, literal remaining argv, and budgets. These substitutions form one standing template, not a shell expansion.

For bounded approval instead, include all three positive ordered `stop_after_millis`, `terminate_after_millis`, and `handoff_after_millis`, with a matching bounded profile. Partial triples, nulls, and zeros are invalid. Optional UTC `dispatch_until` restricts **new seals**. Optional positive `max_sealed_batches` counts every committed seal, including refused/unsubmitted-expired; absence means no lifetime seal cap, not unlimited attempts. Neither setting revokes original execution/collection rights.

Use exactly one `{sequence}` in notebook and dataset slugs, with disjoint service namespaces. Use `{dataset_slug}` in `bootstrap.input_root` and bind agent/runtime paths beneath it. Tokens are supported only in notebook/dataset identities/title, explicit bootstrap paths, runtime `argv[0]` and support-path values. Other argv, credentials/CA/origins/account/license/service ID/agent version/saved-working root are literal; no whole-file/shell templating.

Startup validates all files and longest sequence rendering. Original template digest/approval freeze in owner metadata; changed restart templates are rejected, not used to rewrite old work. Fresh ordinals seal once transactionally; empty-ready/capacity/cooldown waits consume none. Lost replies recover original cached owner/bounds. One issuer and bounded advancer pool reuse existing metadata, not per-owner permanent goroutines or a second ledger.

Observation and collection share bounded scheduling opportunities; incomplete collection resumes its original pending page rather than restarting good prefixes. Cadence and width are not per-owner status deadlines or a guaranteed recovery latency. See [lifecycle and collection](kaggle-adapter-design.md#lifecycle-and-collection).

### Execution-slot release policies

Use these outcomes to interpret status, not to clear state manually. Full proof predicates belong in [release and refund evidence](kaggle-adapter-design.md#release-and-refund-evidence).

- **Exact logical terminal:** verified `COMPLETE`, `ERROR` or `CANCEL_ACKNOWLEDGED`, followed by fresh exact-version/source/private/input/CPU/internet correlation. Requested cancellation, missing/unknown/numeric/default statuses, hints and failed correlation do not qualify. A can remain collection-pending with members protected while independent B uses approved capacity.
- **Clean CPU refusal, when enabled:** only decoded application error exactly `Maximum batch CPU session count of 5 reached`, zero/omitted kernel/version, empty ref/URL and no invalid-source identity. Five is not configured quota. HTTP429, timeout/lost reply, independent read/decode/Close failure stay uncertain. Qualified refusal closes the original attempt and refunds only its positively never-admitted charge once; original absolute cooldown survives restart. Fresh ordinal is new work, never re-Save of the refused owner; input metadata remains retained.
- **Bounded pre-submit expiry:** original start cutoff expired **before durable submit intent**, with fenced exact membership/resource/no-execution proof. Closure `cpu_unsubmitted_start_expired` refunds/releases only never-admitted reservations, preserving unknown input effects/checkpoints/source/history. Old seal still consumes cumulative cap. Submitting/legacy-unresolved owners without positive provenance remain held; nil execution refs prove nothing.
- **Explicit original pre-submit retirement:** separately approved and proven through the live/offline interfaces below, not inferred from elapsed time or deletion.

These settle logical execution accounting, not physical VM destruction, complete collection, member finals, science or guaranteed next admission. SDK finals independently settle original member ownership/reservations; retained bytes remain charged. Missing results/free slots never justify clearing members. All-original-members-accepted closure may settle redundant original accounting only after canonical acceptance; it invents no SDK final, full retrieval or refund.

## Managed status and input recovery

```sh
dist/local/hermes [TLS flags] managed-status MANAGED_OWNER_ID
```

One read-only operator-mTLS GET returns the safe identity-checked `ManagedSession`. It needs no new planning/service approval to read original metadata and exposes no upload capabilities/private checkpoint. This legacy JSON shape remains unchanged for strict existing clients.

For qualified terminal kind/time, use the separate opt-in metadata view:

```sh
dist/local/hermes [TLS flags] managed-terminal-status MANAGED_OWNER_ID
```

Use this to distinguish a freshly correlated terminal kind from legacy terminal accounting with unknown kind. It reads retained metadata, not the provider, and changes no claims or queue priority. The local observation time is not a new execution deadline. For safely classified notebook failure, read the separate view:

```sh
dist/local/hermes [TLS flags] managed-failure-status MANAGED_OWNER_ID
```

The failure view returns allowlisted classification/static wording, never raw provider reason text. Legacy owners may have no recorded reason. Notebook memory reporting is **not** measured member OOM, required allocation, or retry/resource approval. ERROR text, a released slot, or remaining attempt allowance alone cannot authorize replacement, escalation, or clearing members.

Use [managed response definitions](reference.md#managed-responses) to interpret known/unknown fields and compatibility. These opt-in views do not change legacy `managed-status` JSON. Read them alongside application `status`:

| Observation | Meaning |
|---|---|
| Run accepted/quiescent | Pinned validation and execution reconciliation; distinct from notebook state |
| `collecting`, `slot_held:true`, `execution_terminal:false` | Preserve ownership; no qualified terminal yet |
| `execution_terminal:true`, `slot_held:false`, collection pending | Logical execution slot released; original members remain protected |
| Closed `provider_logical_terminal_all_accepted`, incomplete collection | Accepted original members plus qualified logical terminal settled redundant bookkeeping, not complete retrieval/finals |
| Closed `cpu_unsubmitted_start_expired` or `cpu_operator_abandoned_pre_submit`, terminal false | Proven never-submitted reservation release; input effects/history still retained |
| `candidate_execution` without `execution` | Unverified exact hint; preserve source/IDs, never repush |
| Positive `input` while `stage_intent` | Identity observation, not readiness; source must remain absent |
| Unknown effect/unqualified HTTP429/unapproved origin/held cap | Preserve originals; no replacement effects or accounting reset |

### Optional worker memory diagnostics

Future notebooks can opt in with trusted bootstrap `"memory_diagnostics_version":1` and an
explicitly approved matching agent artifact. Omitted/zero mode is legacy/off. The producer flag `finite-run --memory-diagnostics-version 1`
is Kaggle-only; the original source and fixed-session marker pin the mode. Do not edit/rerender
already issued sources or flip an existing finite root. The one optional sidecar is
`diagnostics/memory-v1.json`, bounded to 64KiB/64 original members and existing spool headroom.
Read its last validated controller-cached prefix with:

```sh
dist/local/hermes [TLS flags] managed-memory-status MANAGED_OWNER_ID
```

The operator-only `GET /v1/managed-sessions/{id}/memory-status` reports `unsupported`,
`not_prepared`, `disabled`, `not_collected` or `recorded`, with original terminal/execution and
prepared-source identity. It makes no provider request. A recorded prefix is not necessarily a
final snapshot: sampling is boundary-only and observation/collection can stop before the final
update. Leader-only PID/start-bound RSS/observed process-lifetime VmHWM is **not** per-unit/tree
peak or a required allocation. Shared-cgroup current/events can include others; unknown/partial,
baseline intervals, migration and counter reset remain explicit. No hard memory enforcement,
member-OOM proof, additional attempts/resources or automatic retry follows from these values.
Raw proc paths/environment/argv/provider prose are not exposed.

Optional bad/missing diagnostics do not block scientific page entries or create missing-result
replacement evidence; actual independent read/Close/store failures and provider backoff remain
real errors. Ordinary candidate/final/ACK bytes are unchanged. Explicit `download-output`
negotiates only the original pinned v1 namespace, charges its bytes to the existing aggregate
archive limits and preserves a bounded protected sidecar. Generic `finite-import` does not
acknowledge/import that diagnostic; managed collection validates and records it separately.

For a prospective template/agent change, keep the original standing entry's identity/template
unchanged and set controller-local `"recovery_only":true`: existing owner observation/collection
continues but no new ordinal/state/Issue operation is attempted. That switch alone is excluded
from the standing template digest; mode/agent/template fields remain digest-bound. Use a
separately approved new standing identity/template for future v1 notebooks, with distinct
notebook/dataset slug templates and existing resource/session/attempt limits. A new service ID
alone does not change upstream slugs; never collide with old namespaces or reuse them as a retry. Recover-only is standing-only and is not permission to change
old input/source bytes, reset capacity or drop original owners. Configuration is installed only
through the released operator-owned same-root handoff, not an ad hoc live mutation.

Before enrolling a future exact template scope, obtain its digest without starting/sealing:

```sh
dist/local/hermes-controller cpu-template-digest /protected/FUTURE_SERVICE.json
```

This prints only the digest using the daemon's strict typed parser/hash, reading only the named
bounded regular config. It opens no root, credential contents or provider connection. It is not
full startup/target qualification; ordinary configuration/artifact/approval checks still apply.

Failed PUT diagnostics expose static/numeric facts, not capability locations or a reconstructed cause. Consumed source bytes are **not network delivery or server commitment**. Status 0 means no observed response, not non-dispatch; an unconfirmed finish commit is not rollback/no-effect proof. Do not unwrap capability-bearing errors, infer error order from concurrent records, or diagnose timeout from generic unresolved failure. See [safe PUT diagnostics](kaggle-adapter-design.md#safe-put-diagnostics) for exact fields and error-origin rules.

Recovered started upload without handle or known incomplete PUT remains unresolved: no probe/retry/resume/new upload/dataset/rebind/expanded allowlist. Only an original valid checkpoint proving **all uploads complete before create intent** permits exact-original-namespace read-only readiness inspection after lost create reply. Exact private version 1 metadata/history/raw READY/full name-size inventory must pass; 404, 429, errors, nonready state, or mismatch remain unresolved. No Start/PUT/Create replay or manufactured create ACK occurs.

A clean incomplete response or qualified transport-origin failure may leave the owner operationally unresolved after its finish commits. Neither is readiness, upload completion, or a diagnosed network cause. Independent unknown read, local/Close/checkpoint/SQL/finish failures remain fatal. Use the [upload-effect contract](kaggle-adapter-design.md#upload-effects-and-error-origin), not a generic HTTP status, to interpret it. No retry, probe, ownership, resource, attempt, or clock permission changes.

Normal finish persists Ready/input and advances staging; only that protected owner/checkpoint/manifest/revision-bound post-stage claim permits source preparation. Input pointer or create ACK alone is insufficient. Original cutoffs/pins stay fixed. Bootstrap still verifies mounted artifact type/size/SHA before numerical execution; metadata READY is not a remote checksum guarantee. No override or automatic-to-supplied switch exists. Activate repaired binaries only at an authorized safe seam; local stop never stops remote execution.

## Live managed preparation drain and exact-owner recovery

**Planned changes use closed-and-drained handoff, not bare controller stop.** The [shared gate contract](design.md#managed-preparation-handoff-and-scoped-administration) defines its scope; the [adapter administration contract](kaggle-adapter-design.md#preparation-administration-and-handoff) defines provider-specific recovery. Explicit managed closed/open intent survives same-root restart. Absent legacy intent is normally open. `--managed-preparation-closed` can force closed startup even over retained open intent. Closed pauses **managed lifecycle advancement, collection and fresh CPU seals**, not native work/validation or lower artifact ingress. Independent scheduled/on-demand log reads and explicit archive transfers are outside this managed-action gate; closed/drained is not a general provider-read drain. Already admitted managed actions finish original nested IO/checkpoints/finish uncanceled. Request/ordinal replay is lookup, not a fresh seal.

```sh
dist/local/hermes [TLS flags] managed-preparation-status
dist/local/hermes [TLS flags] managed-preparation-control CONTROL.json
dist/local/hermes [TLS flags] managed-preparation-handoff CLOSE.json
dist/local/hermes [TLS flags] preparation-inspect EXACT_ORIGINAL_OWNER_ID
dist/local/hermes [TLS flags] preparation-retire RETIRE.json
```

Status reports `generation`, monotone `revision`, `closed`, `active_operations`, `drained`, scope `all_managed_advancement_and_fresh_cpu_seals`. Drained means closed plus zero admitted managed actions, not root/native/unknown-child quiescence or external termination. Lost control reply/timeout neither cancels actions nor proves drain. No watchdog is installed.

Control copies current generation/revision:

```json
{"schema_version":1,"request_id":"new-local-control-id","generation":"CURRENT_GENERATION","expected_revision":0,"closed":true}
```

Required explicit non-null `closed`/revision; resume uses fresh ID/current fence and `closed:false`. Exact latest replay is idempotent; stale/superseded intents cannot undo newer control. Counts/generation describe only the current process; old process-local receipts are not migrated into durable intent.

### Planned handoff

1. Read status, create fresh `closed:true` request and run `managed-preparation-handoff CLOSE.json`. It commits close, polls every 250 ms for **that exact** generation/revision drained, then (after waiting) reconfirms the same receipt against latest intent. Waiting goes to stderr; final JSON is emitted only on verified drain. Low-level control ACK alone is not this seam, even if an earlier status was closed.
2. After success, perform separately authorized compatible stop/join/change/start with **same root**. Replacement inherits closed intent; no automatic resume. Check native/helper/root obligations independently.
3. Verify replacement generation, configuration and closed/drained state. Explicitly resume using fresh current-generation/revision control.

Interruption/malformed/changed status/lost reply fails closed with no successful drain JSON or automatic reopen. Preserve original nonce/body; retry only while its generation/latest fence are valid. Zero new-process actions cannot retrospectively prove old IO drained. Introducing this capability into an older binary needs an independently safe stop or separately approved one-time interruption retaining unknown effects; boot flags/PID absence/free locks cannot manufacture proof.

### Exact-owner inspection and retirement

Live inspection returns `{schema_version, admission, owner}` with safe metadata/inspection token, origin-only upload facts, dataset-create/ACK facts, operation revision/state (`idle`, `current_instance`, `prior_instance` or conservative recorded state). It validates only bounded original input-manifest/catalog metadata, never scientific/runtime/source payloads, raw checkpoints or capability paths/query. Active/invalid proof remains visible.

After closing/draining, inspect the exact owner again and copy its token/fence:

```json
{"schema_version":1,"request_id":"new-original-preparation-retire","owner_id":"EXACT_OWNER","expected_inspection_token":"EXACT_64_HEX_TOKEN","reason":"Explicitly approved original never-submitted retirement","managed_generation":"CURRENT_GENERATION","managed_revision":1}
```

The fence is held through atomic proof/refund/closure against resume/seals/claims. Current active operations, submit intent/legacy uncertainty, execution hints, member receipts/grants/reports/finals/candidates, contradictory reservations and target-bound unknown children refuse. Only prior-instance **local Go** ownership can undergo metadata reconciliation; unrelated positively bound nonmember validator claims stay charged, while missing candidate bindings/unexited adapters/unsupported roles block. Shape alone is not proof of unrelatedness. Offline commands retain global proof gates.

Original source/checkpoints/unknown input effects/acceptances/old child claims remain. Retirement never cancels uploads, replays effects, fabricates terminal/finals/data loss or adds numerical allowance.

### Consumed overlap consent renewal

A pre-submit refund does not automatically re-arm explicit overlap permission. A separately approved new `unit-repair`, with grant 0, a fresh token, and the unchanged original owner set, may include this **object-field fragment**, not a complete request:

```json
"terminal_finite_overlap": {
  "accept_duplicate_execution": true,
  "owners": [{"assignment_id":"ORIGINAL_OWNER","assignment_digest":"EXACT_DIGEST"}],
  "renewal": {"predecessor_request_id":"PRIOR_CONSENT","consumed_assignment_id":"EXACT_RETIRED_ASSIGNMENT","retired_owner_id":"EXACT_RETIRED_MANAGED_OWNER"}
}
```

This supplements the complete repair request. Require exact persisted operator-retirement/refunded-charge proof, original pins and unchanged used/allowed attempts. Wrong predecessors, generic no-start/expiry refunds, changed pins/allowance or candidates/acceptance fail. Preserve old permission snapshots/history. Only explicit resume opens fresh cap-bounded seals.

## Stopped pre-submit preparation recovery

Offline commands require protected access to the **original stopped root**, exclusive lock, supported committed schema and positive local-child quiescence. No initialization/migration/scratch cleanup/controller startup or application execution occurs. Mutation also rejects retained active managed operations; process absence does not erase them. No live-stop/provider authority follows from this guide.

Inventory reads bounded metadata and the original checked input-manifest artifact (at most 1 MiB), not scientific/runtime/source payloads. Each page holds at most 64 current nonclosed CPU owners and 1 MiB; `next_after` is an opaque tuple cursor, not an owner ID. Exact lookup also reads closed history:

```sh
dist/local/hermes-controller preparation-inspect --root "$STATE_ROOT"
# Only when the preceding page returns next_after:
dist/local/hermes-controller preparation-inspect --root "$STATE_ROOT" --after "$NEXT_AFTER"
dist/local/hermes-controller preparation-inspect --root "$STATE_ROOT" --owner "$ORIGINAL_OWNER_ID"
```

Each owner has bundle/phase/token/`can_retire`/static blocker and uploads (index/path/digest/size/started/complete/handle-present/**origin only**). A missing/invalid checkpoint is not permission to reconstruct one. Strict regular non-symlink request files are at most 1 MiB; reason is required human text up to 4096 bytes, not a closure enum.

### One original upload cancellation

Separately approve a conclusively identified started incomplete upload with retained handle. If inventory cannot establish identity, stop. Example request:

```json
{"schema_version":1,"request_id":"approved-original-upload-cancel","owner_id":"EXACT_OWNER","expected_inspection_token":"EXACT_TOKEN","upload_index":0,"expected_origin":"https://www.googleapis.com","reason":"Explicit cancellation of this original interrupted upload"}
```

Copy the actual index and origin; index is mandatory even when 0. Only original Google origins `https://www.googleapis.com` and `https://storage.googleapis.com` are supported here; this does not widen staging approvals.

```sh
dist/local/hermes-controller preparation-cancel-upload --root "$STATE_ROOT" "$CANCEL_REQUEST_JSON"
```

It revalidates no-submit/snapshot proof, journals one intent and internally consumes the retained URL for **one DELETE**. No redirect/proxy/cookie/API-auth/probe/PUT/resume/retry. The network bound is 30 s, headers/body each 64 KiB, and metadata completion has an independent 2 s context. Only HTTP 499 with clean read/Close and uncanceled observation acknowledges cancellation. HTTP 404, 429, other statuses, errors, and timeout remain uncertain.

Safe receipt has original request/owner/upload/digest, method DELETE, state `intent`/`acknowledged`/`uncertain`, numeric status (0=no observed response), `cancellation_acknowledged`, `remote_effect_uncertain` and optional static reason. Uncertainty emits receipt and nonzero exit; precondition failure emits no apparent effect receipt. Once intent exists, identical replay returns retained outcome without another DELETE; changed body **or new ID for that original slot** fails. Cancellation changes no phase/checkpoint/readiness/ownership/resource claim.

### Separate original retirement

Retirement needs its own approval/current token; it does not require successful cancellation or infer no-submit from it:

```json
{"schema_version":1,"request_id":"approved-original-preparation-retire","owner_id":"EXACT_OWNER","expected_inspection_token":"EXACT_TOKEN","reason":"Explicitly abandon this original never-submitted preparation"}
```

```sh
dist/local/hermes-controller preparation-retire --root "$STATE_ROOT" "$RETIRE_REQUEST_JSON"
```

Only sealed/stage-intent/staged originals with exact bundle/member/no-submit/reservation/unrefunded-charge proof qualify. Submitting/legacy uncertainty, active operations, hints or contradictory member evidence stays held; missing legacy proof is not reconstructed. Closure `cpu_operator_abandoned_pre_submit` refunds/releases only never-admitted reservations once, preserving checkpoints/source/history/acceptances. Terminal/collection-complete stay false. Replay returns original receipt before fresh token checks; another ID cannot refund twice. It creates no replacement/standing cap reset/clock.

Keep root stopped, inspect only needed pages/exact owner, issue separately approved once-only cancellation if needed, retain uncertainty, re-inspect and separately retire only with proof. Blockers mean stop/report, not SQL edits, new clocks/IDs, payload inspection or service start. These paths have synthetic qualification, not actual-account cancellation/capacity evidence.

## Bounded exact-owned Kaggle logs

```sh
dist/local/hermes [TLS flags] managed-logs MANAGED_OWNER_ID
```

This is a fresh read, not retained controller history. Existing frozen CPU service config and durably **verified exact execution** are required, including original standing service/digest/ordinal, not newest notebook/hint/latest identity. No config means unavailable; do not enable planning merely for logs. Credentials remain controller-side.

The read uses original bundle/input/source metadata and joined transfer admission without opening scientific/source payloads. It never advances the owner/cursor, imports, releases slots, or grants retries. The [response reference](reference.md#managed-responses) defines its provider/network and client bounds; they are not hard bounds for an arbitrary blocked stdout sink. Ctrl-C stops observation, not the notebook.

Read the [managed-log NDJSON framing](reference.md#managed-responses): a successful HTTP prefix without the explicit terminal event is incomplete. Preserve good records on a nonzero/error outcome, but do not treat them as a complete response. EOF/END_OF_LOG never establishes notebook termination or complete history; a limit end is bounded observation only. Read/Close errors remain errors even beside an apparent end. On-demand reads do not silently reconnect/deduplicate; repeats may replay.

Automatic observation uses `--kaggle-log-interval` ([common logging](operations.md#logs-and-progress)), immediately and then after each pass. Admission/read delays mean the interval is not a receipt SLA. It covers nonclosed owners and at most 64 recent closed owners, stopping after a successful bounded final read. In-memory prefix suppression can reset or evict; restart may replay. Truncation and missed closed-owner windows may permanently hide tails. There is no durable cursor, retained history, backfill, or exactly-once promise.

Gap/error records use static/numeric safe diagnostics, never raw provider bodies/headers/full URLs. Logs are private advisory text, never result/termination/capacity authority. Synthetic integration and historical upstream transport evidence do not qualify a production logging deployment.

## Operator-local saved-output download requests

For an explicitly selected verified CPU owner still needing collection:

```sh
dist/local/hermes [TLS flags] request-download OWNER_ID PRIVATE_DESTINATION_DIR PRIVATE_ACTION_FILE
```

Supply an existing operator-owned private directory and canonical absolute action-file path with private owned parent. Files and the stable `.lock` are regular mode `0600`; directories have no group/other access. Unsafe/symlink/malformed/full/conflicting/locked paths fail without replacement/permission repair. Identical request/destination preserves advisory state.

The command reads only original owner/bundle/final-ACK metadata, never provider data or new server work. Exact verified execution/source/bundle are required; full final ACKs suppress needless requests. Aggregate schema1 `actions` retains deterministic identity, plain unsigned notebook-page URL, **exact numeric execution version**, original source/bundle/destination and `human_state`. `inventory_known:false`, `needed_outputs:null` truthfully mean unknown saved names, not input inventory.

A current exactly bound clean collection HTTP429 may automatically project the same legacy download identity into controller-account `STATE_ROOT/operator-actions.json`, with destination `STATE_ROOT/operator-downloads/OWNER_ID`, reason `collection_http429`. This performs no provider read. Accepted work, usable candidates, full final ACKs, stale failures and hints do not request downloads. First advisory reason/state persists; conflicting source/destination stays visible. This file is not automatically copied to an operator workstation.

Human states `outstanding`, `downloaded`, `resolved` are advisory. Retrieve the exact version preserving finite layout, then separately use normal `finite-import`; markers never prove ingress/acceptance/finals/release or authorize missing-work recomputation.

### Explicit original-version archive retrieval

After separate finite retrieval approval, select **one download action** (not cancellation):

```sh
dist/local/hermes [TLS flags] download-output ACTION_FILE ACTION_ID LIMITS.json
# Only after success, and separately authorized:
dist/local/hermes [TLS flags] finite-import COMPLETED_PUBLICATION_DIRECTORY
```

The operator account must access the original private action/destination; controller-account files are not automatically transferred. The command rereads original metadata, rejects changed source/execution, and streams operator-mTLS `POST /v1/managed-sessions/{id}/output-archive`. It uses numeric **original version** `DownloadKernelOutput` with no `filePath`, never unversioned page/latest/setup/rerender/provider retry. It does not import, resolve actions, start work or release attempts/owners.

All limit fields are mandatory; this is a **synthetic example, not a live budget/default**:

```json
{"schema_version":1,"max_archive_bytes":1073741824,"max_expanded_bytes":4294967296,"max_entries":10000,"timeout_seconds":600}
```

Approve actual whole-archive/time limits. Archive cap counts identity-encoded entity bytes. Expanded cap counts all decompressed payloads including ignored working files, TAR headers/PAX/padding. Entry cap counts all logical file/directory entries including outside publication; structural TAR extensions consume bytes, not additional logical entries. Timeout covers this invocation, not execution/old clocks; frozen provider timeout still applies. Peak disk includes raw archive **plus** extracted bytes/metadata. Per-file caps/candidate counts/shared digests are not aggregate approval.

Supported archives are single-disk ZIP Store/Deflate with base ZIP64, TAR, and single-member gzip TAR. Unsafe paths, links/devices, unsupported encodings, collisions, wrong bundle, corruption, truncation, or exceeded bounds reject completion. Even ignored entries are checked and charged. See the [archive contract](kaggle-adapter-design.md#explicit-original-version-output-archive-retrieval) for format and completion rules.

Only the source-pinned exact publication prefix is selected, without guessed wrapper stripping. Allowed subtree is canonical bundle/candidates/finals/blobs/genuine pending/empty guard; archive `ack.json` and unknown selected entries fail. Only subsequent real import creates ACKs. Ignored working entries are checked/accounted, never extracted. Pending bytes remain pending; guard proves no exit; missing finals remain missing. Success is not complete collection/acceptance/termination.

Fresh private `.hermes-download-*` staging retains raw `notebook-output.archive`. Actual EOF **and clean response Close**, plus explicit controller completion trailer, are required even if a prefix parses. Failure emits no completed path and retains stage; do not import it. Success publishes `DESTINATION/ACTION_ID/` with unchanged archive and `publication/`, printing versioned original identities/counts/`archive`/`directory`. Use returned `directory` for authorized import. Existing completed destinations are refused, never merged. Serialize writes and protect raw archive's unrelated private content from prompts/reviews/logs.

Source/synthetic qualification establishes the transport/extractor, not real private-version availability/layout/performance/new origins. Ordinary import may reupload already-ACKed bytes; never automatically benchmark an accepted whole directory.

## Demand-blocked recovery and redundant cancellation requests

Automatic recovery uses existing planning/poll paths, not a reset command. A correctly bound **clean CPU collection HTTP 429** records inaccessible results. When that blocks otherwise-ready dependent work (or completion of an active workflow stage), approved resources and original attempt allowance may admit the **same unit** while old owner A stays owned/charged. A progressing replacement prevents another copy. Validate usable candidates first. Input/staging/status errors, lost Save, domain rejection or a free slot alone do not qualify.

Inspect **all** `unit-status ... owners` plus each resource/managed status. Preserve identities/pins/windows. First actual valid acceptance wins, not raw arrival. Normal native drain/ACK/positive exit/final stops only redundant assignments; any still-needed shared member must continue. An ordinary all-self winner is not needlessly drained; last-winning mixed-source assignments drain only once all their members are accepted. Late finals/refunds remain original-reservation-specific.

When every unit a verified outstanding notebook would stop is canonically accepted, the CPU service may project `manual_cancel_execution` into the same controller-host private action file. Distinct `cancel-` identity, reason `all_members_redundant`, plain unsigned page/exact version and original owner/bundle/source omit download fields. `outstanding`, `cancel_requested`, `resolved` are advisory and survive restart. Shared notebooks with needed members, hints/raw/pending validation never qualify.

One joined bounded metadata/file loop retries pending notifications independently of provider advancement. File locking/mode/corruption/full errors log safe pending state, never change accepted science/release capacity or auto-chmod. SQL/authority failures remain fatal. Requests may become stale after natural completion: verify the **exact version** before intervention.

Use the notebook UI only under separate cancellation authority for that redundant execution. The API requires an internal cancellation-session ID not established by observed submit/status responses; kernel/version IDs are **not** that ID. Never guess/scrape/repush. Direct identifier discovery/API cancellation remains separately scoped, unqualified follow-up.
