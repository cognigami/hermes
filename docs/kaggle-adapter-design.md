# Kaggle adapter design

A notebook can finish while its results remain inaccessible. Its slot may be released while member assignments remain owned. A received file may still fail application validation. The adapter records those facts separately.

This guide owns Kaggle-specific lifecycle, provider interactions, recovery, and failure-origin rules. [Design](design.md) owns shared execution, storage, ownership, finite ingress, and acceptance. [Kaggle operations](kaggle.md) owns procedures; [Reference](reference.md) owns command/configuration shapes and response fields. Tested coverage belongs in the [project README](../README.md#capabilities-and-evidence); significant trial observations belong in [project history](archive/project-history.md). None grants provider authority.

## Contents

- [Identities and independent state](#identities-and-independent-state)
- [Lifecycle and collection](#lifecycle-and-collection)
- [Release and refund evidence](#release-and-refund-evidence)
- [Input staging and immutable prepared source](#input-staging-and-immutable-prepared-source)
- [Retry and overlap](#retry-and-overlap)
- [Preparation administration and handoff](#preparation-administration-and-handoff)
- [Diagnostics and failure status](#diagnostics-and-failure-status)
- [Logs and output archives](#logs-and-output-archives)
- [Known limits](#known-limits)

## Identities and independent state

One managed owner binds one sealed CPU bundle, every original member assignment and charge, input identity, prepared-source digest, submission intent, and exact external execution. The member unit/spec/runtime/validator identities remain application and finite-assignment authority. Source preparation, input readiness, execution terminal state, collection progress, and closure are not interchangeable.

A Save response supplies at most an unverified creation hint. Only exact-version/private/source/input/CPU/internet correlation establishes the retained execution used for observation and retrieval. Never select latest, substitute another version, or resubmit to discover what happened.

| Dimension | Durable fact | Does not establish |
|---|---|---|
| Preparation | Original upload/create checkpoint and persisted ready/input binding | Acknowledgment of a lost effect, mounted-byte integrity, or submission |
| Execution slot | Held reservation or separately qualified release | Member quiescence, collection completion, or guaranteed next provider admission |
| Member ownership | Original receipt/start/grant/candidate/final history | Provider terminal state or canonical acceptance |
| Delivery | Ordinary finite raw-publication and genuine ACK progress | Scientific acceptance or execution exit |
| Acceptance | Canonical application-valid result committed by the controller | Notebook termination or redundant-owner release |
| Closure | Explicit closure reason plus its exact proof | A fabricated SDK FINAL or complete collection |

## Lifecycle and collection

### Sealing and service scope

The operator/service configuration selects exactly one supplied-input or automatic-input mode.
Automatic mode supplies only static dataset identity and approved upload origins; its agent comes
from the existing bootstrap identity. Dynamic upload state/callbacks are never request/config data. A service entry can instead name one
explicit preapproved planning request, using existing planning approval limits and absolute bounds.
A bounded set of repeated service files is frozen before any caller starts; each independently
resolves that same request through existing selection/request replay, reloads current owner state
and enters the ordinary fixed-owner service. Hard setup/identity errors cannot masquerade as
capacity waits. Actual unissued expiry idles only that entry; issued replay never renews cutoffs.
All callers join before transport/controller close. This adds no scheduler, planning ledger,
account discovery, generated request windows or external-slot reuse.

The CPU service uses the [shared managed owner/claim/finish lifecycle](design.md#managed-finite-sessions). CPU owners retain the planned CPU provider kind for capacity accounting; a fixed owner-kind/protocol pairing does not retag them or relax native fake validation. Service activation freezes explicit controller-local fixed-owner or finite preapproved planning-request entries. Each resolves to one sealed owner; supplied mode uses upfront-qualified input, while explicit automatic mode uses the checkpointed staging contract below. Missing configuration constructs no CPU client or runner and reads no credentials. The service scopes both stale-owner recovery and due selection to that exact owner; it must not claim other owners merely to reject them in setup. Its cancellable advancement and joined lifetime use the shared lifecycle; independent SQL, authority, and invariant failures remain errors. Protected explicit authorization remains on the controller, separate from generated source. Supplied-input mode creates no datasets; automatic mode may stage its specified private dataset. Neither configuration qualifies mounts or termination, replenishes external capacity, or authorizes live provider operations. One controller-database owner references one sealed bundle; membership, attempts, resources and original deadlines remain the existing finite-assignment authority. Creation seals ownership and reserves a session slot transactionally before staging. `max_sessions`, declared `workers_per_session` and bundle member count are distinct; a stage-plan process setting is not itself evidence that a remote runtime enforces it. There is no provider credential/configuration endpoint. Optional cadence and finite planning requests come only from explicit local configuration, not live capacity discovery or refill.

The server-owned CPU planning approval optionally limits `max_units_per_assignment` to 1–64;
absence retains the existing 64-unit bound. This is a prospective assignment-size bound, separate
from notebook/member/process concurrency and scientific unit identity. Small assignments let
individual members finish naturally within a finite provider session; they are not a runtime
estimate, guaranteed fit or a new execution deadline. Unselected package tails stay unowned and
eligible for other assignments under normal admission. The cap is not request-selected, part of
SDK/profile bytes or part of the frozen standing-service digest. Tightening current local approval
therefore affects only fresh CPU seals, including the next ordinal of an unchanged standing
service; exact old request/ordinal replay and all issued clocks/membership remain unchanged.
Connected-native and registered-native finite assignment sizes are unaffected.

A session may group eligible independent assignments under one durable owner. Do not cross unresolved dependency barriers or wait indefinitely to fill a session; seal the eligible fixed membership under the approved limits.

### Bootstrap and compact publication

The Kaggle path uses the Go finite agent. Its generated Python bootstrap
launches the agent and an approved application runtime. The controller stays on the Mac;
the issued batch needs no live controller connection while running. The agent is a Hermes implementation choice, not a Kaggle requirement or a requirement that application code be Go. An interpreted application can use the image's existing interpreter when that environment is qualified.
A notebook-only backend is neither implemented nor selected. No blanket support for arbitrary Kaggle-supported languages or ordinary study notebooks is established.

The current renderer requires executable sources inside the supplied input root and always
copies runtime `argv[0]` into the deployment directory. It cannot bind a preinstalled Python
interpreter directly as that executable without relocating it. An interpreted application's
approved executable can instead be a standard Python zipapp with a qualified absolute shebang:
the renderer then deploys the code archive, while the platform's interpreter and libraries stay
in place. This is an application packaging option under the existing contract, not a new backend. Interpreter/library compatibility remains a deployment qualification.

The finite runtime reference verifies the declared executable and explicit support files;
it does not discover or reconstruct a complete Python environment. Interpreter paths, library
availability and compatibility still need qualification; copying an interpreter alone establishes
none of them. The native agent's stdin/stdout protocol requires an application adapter around
an ordinary study function or CLI. No arbitrary Python dependency or application compatibility is implied.

Kaggle planning uses a known, upfront-qualified environment profile, not a permanently connected worker advertising free slots. The fixed CPU profile targets four cores; GPU execution is unsupported. Provider/account time allowances must be verified and supplied as deployment budgets rather than assumed to be a fixed entitlement. Memory, writable-storage allowance, process/session concurrency and lifetime budgets must be supplied and qualified upfront, not invented from the CPU count. Seal a fixed batch against that profile before notebook creation; no per-notebook inventory report or controller approval handshake is required. A lightweight local startup check verifies the expected environment/runtime/inputs and writable space without turning the notebook into a live capacity-reporting or refill service. Profile capacity is explicit provisioned authority, not a fabricated native observation. Unknown required enforcement capabilities still do not qualify. This planning contract does not authorize live cloud execution. 

The Kaggle CPU publication contract additionally permits one explicitly bound compact-publication directory, separate from private state so notebook-saved outputs do not contain caches, runtimes, journals or logs. This is a single provider-required placement, not arbitrary external output or a generic multi-root store: direct publication, session/root binding, shared aggregate accounting, destination-filesystem space checks and safe recovery must cover every output and intent. It does not rely on symlink following, cross-filesystem rename or uncharged mirroring.

An explicit compact publication binding retains the canonical root and held guard identities; resume never recreates a missing bound guard. Missing/nonregular private ledgers, a reinitialized ledger without its bound publication domain, or lost root/guard identity fail closed without releasing ownership. Deliberate replacement or rollback of a populated SQLite ledger with an older coherent copy is outside the trusted exclusive-storage recovery contract; these checks do not establish forensic rollback detection.

Kaggle-only separate bundle metadata does not change the read-only blob root or sealed authority. The bootstrap always deploys the approved agent and runtime executables to exact digest-derived targets alongside its four bounded metadata files in the existing dedicated `MetadataDirectory`, outside SDK-owned roots, inputs and saved outputs. Mounted paths remain source bindings, not executable-permission guarantees. Read-only support/data paths and other argv elements remain unchanged; only the agent command and approved runtime argv[0] use the derived executable targets.

One explicit `DeploymentBudgetBytes` allocation covers all four final serialized metadata bodies plus every distinct physical executable destination. It must fit within the original sealed baseline spool allowance, not add capacity or imply the rest of the baseline is free. The complete checked sum is established before any write. Each executable is copied and hashed from its held regular source descriptor into an exclusive owner-only executable target, then synced before execution. Existing targets may be reused only with exact original bytes, size and mode; partial, foreign or changed targets fail without replacement, alternate names or extra pending/mirror copies. Failed or partial deployment retains its full allocation until positively removed. Ordinary SDK cache/work/output reservations remain independent; deployment does not reduce their charges. This is upfront provisioning, never a chmod/copy fallback after execution fails. All deployment files must verify before agent-version or finite execution. Old pinned source is neither rewritten nor upgraded to this behavior.

Input and saved roots must already be canonical real directories. The bootstrap may create only its explicitly configured private, metadata/deployment and publication leaf directories with owner-only permissions, under existing canonical real parents; it never creates missing ancestors, chooses fallback locations or changes existing permissions. Existing SDK roots remain subject to ordinary identity/journal checks; creating a directory grants no new execution, storage or refill authority. The renderer derives the compact saved-output relative prefix from the configured saved/publication roots and binds it into the prepared source. Transport strips only that exact prefix for collection and restores it for downloads; collector-relative finite paths remain unchanged.

The [shared spool contract](design.md#registered-host-exchange) still charges SDK-managed physical bytes and pending copies; the separate deployment budget grants no extra baseline capacity.

### Qualified fixed-Kaggle execution clock omission

A newly approved fixed-Kaggle finite batch may instead omit **all three execution clock keys**.
Its new profile approval must omit `max_session_seconds`; a standing approval must omit all three
relative execution clocks. A plan/member/profile combination must be uniformly bounded or uniformly
omitted. Partial triplets, explicit null/zero/exact zero timestamps and mixed forms are invalid,
including direct JSON decoding and locally constructed records. All legacy nonzero JSON ordering,
canonical digests, source pins, request replay and timer semantics remain unchanged. This is a new
formerly invalid shape under the existing version, not permission to reinterpret old issued work.

Omission is authorized only by the original sealed `kaggle_cpu` bundle/profile, exact independent
local runtime/profile approval and persisted fixed-session owner/bundle/profile/journal bindings.
Structural `Assignment.Validate` acceptance alone grants nothing. Connected native work requires its
separate original native attestation and registered admission; it cannot accept a fixed-Kaggle/finite
prefix merely because that prefix has `Finite=nil`. The SDK rechecks the appropriate original
native or fixed finite context at actual execution/grant. The application manifest stays
`{schema_version,assignment,units}` with absent keys, not a new flag or synthetic disabling value.

For that qualified form there is no framework execution, input-fetch, start-grant, supervisor or
handoff expiry, nor a seal-relative/launch-relative replacement clock or inactivity watchdog.
`issued_at` remains issuance identity, not a new zero-duration horizon. SaveKernel omits its optional
`sessionTimeoutSeconds`. Explicit caller cancellation, resource/storage failure, owned process
signals/Wait and uncertainty rules still apply. A missing handoff is never passed as a year-1
observation deadline: natural completion/cleanup uses the caller lifetime without fabricated exit
proof. Explicit bounded native/legacy enforcement, independent bounded network/metadata operations
and the validator's five-second limit remain unchanged.

Omission means finish the sealed work subject to actual stop/failure and the external platform,
not unlimited entitlement or guaranteed output flushing. Platform termination may lose an atomic
unit without a final inventory; no checkpoint/resume or safe automatic replacement is inferred.
Unknown upload/create/submit effects stay unknown and charged. With no original start cutoff there
is no timed pre-submit-expiry retirement/refund. `dispatch_until`, when supplied, controls only new
standing seals, not execution of old members. Existing ownership/attempt/result policies still
apply. Application-owned budgets/guards must adapt explicitly to absent framework clocks without
changing their scientific rules; this contract alone does not qualify a customer runtime.

### Submission and observation

A Save response may identify the planned notebook by the original `owner/slug` reference or by
the observed exact `/code/owner/slug` reference paired with its exact canonical HTTPS Kaggle URL.
An explicit positive version and kernel ID are still required, and this supplies only an unverified
creation hint. Missing/foreign/conflicting references and URL variations remain unresolved; no
latest lookup or resubmission is inferred. Exact-version metadata correlation accepts only the
legacy empty or observed `None` CPU machine-shape sentinel, still requiring explicit private,
GPU/TPU/internet flags, original input and byte-identical source. Other shape strings and absent
false flags do not become CPU evidence.

The official status response defaults to queued, so a valid empty status object is allowed.
Hermes preserves an omitted status as raw unknown and nonterminal; it does not synthesize a
queue state, completion or capacity release. Invalid/non-object envelopes and remote HTTP
errors remain errors. This lets ordinary collection continue while a newly created session
has not yet emitted a status field.

Only an already durably known exact version can resolve an ambiguous submission through ordinary correlation. A missing hint remains unknown; no latest-version discovery or repeated Save is permitted.

### Collection progress and scheduling

Collection uses ordinary bound artifact/candidate/final ingress and genuine acknowledgments, preserving usable siblings across errors/rate limits; page progress cannot skip failed entries. Provider entries retain canonical paths and an optional payload length: absence remains unknown, never zero or an inferred listing value. Metadata reads remain bounded by the existing metadata limit, and any supplied length must also match. Canonical candidate references retain their independent exact blob digest/size authority and ordinary pre-transfer reservations; an absent listing length neither grants credit nor relaxes stream verification. The CPU adapter uses the exact-version session-output path inventory, not the basename/size UI listing; downloads still obtain a fresh exact-version redirect and send no API credentials to the allowed download origin. Only exact reserved SDK housekeeping paths are ignored; an absent housekeeping length is not evidence of a zero-byte file. Exact provider-terminal release follows the separate [release policy](#release-and-refund-evidence), not collection EOF. Synthetic provider outcomes do not establish Kaggle idempotency, readiness, cursor stability, or environment termination.

CPU collection retains one bounded pending page in a private column of the existing managed
owner row. Its local round-robin position addresses that exact saved inventory, not a fresh listing
or a fabricated offset within an opaque provider token. Successful entries are removed only after
ordinary ingress/ACK and applicable local block clearing; failed siblings remain pending. The
provider's page-end token is installed only after all pending entries succeed. A turn attempts at most
eight new output stream opens, including nested candidate/final dependencies, then cooperatively yields
before another open. Already-open streams and owned metadata completion are joined, never cut off
or range-restarted by this scheduling quantum. This is a work bound, not a wall-clock latency SLO.
Current original-member RAW/positive-final ACKs suppress remote metadata and payload rereads;
uncertainty-only reconciliation must still permit a later positive final. In-flight candidate
metadata may be reread, but verified linked blobs retain their existing scope/size authority.
The private continuation contains only bounded logical paths/sizes/tokens, not payloads or download
capability fields, and cannot bypass original setup/source/execution validation. Useful entries accompanying a
listing error may progress, but that real error is returned in its originating turn; a resumed page
never invents a new clean HTTP429 or fresh listing-success fact. Private continuation state remains
outside the legacy owner manifest/status JSON; a scheduling yield is not cancellation, collection
completion, terminal proof or permission to retry work.

Collection metadata uses the [shared cancellation/transaction durability rule](design.md#managed-collection-metadata-durability). Its one-second context is not a hard driver/commit/fsync bound, and commit error proves neither rollback nor replay safety.

Typed cursor expiry durably resets only the cursor before returning the recoverable error, preserving acknowledged data and partial progress.

Collection retry scheduling preserves the longest listing or per-entry HTTP `Retry-After` hint
in durable `NextDue`, including joined failures, without losing independent operational or cleanup
causes. Durable private page progress wins over an older aggregate callback result. Future due
hints survive vanished-local-claim recovery; saved durations are not reapplied on each resumed
page turn. Partial-candidate retries skip a blob only when the verified artifact catalogue and the
original assignment's existing output link both match its exact digest/size and the local store
confirms its presence. An unlinked local artifact is reusable only when it exactly matches an
`Inputs` digest/size of the candidate's original sealed unit/spec. It then passes unchanged ordinary
finite artifact ingress, including admission, streaming digest verification, output linking and
accounting. Mere local presence or another unit's reference is insufficient; unrelated candidate
bytes still come from the exact remote execution. These optimizations change neither source/path,
member/assignment, first-valid-result, raw-publication nor final-inventory authority.

### Standing turnover

Reuse compatible persisted preparation through supported saved outputs and next-session inputs. Container-local scratch alone is not durable recovery. Successor sessions preserve workflow cumulative history and any actual configured allowance; a fresh identity is not a fresh budget.

**Successive finite sessions and live refill are different capabilities.** Autonomous turnover
from finished/refused or positively proven unsubmitted-expired batch A to eligible finite notebook B within standing approved
limits is implemented through explicit standing approval. Live refill of a running notebook remains outside scope. New seals use the existing finite selector, reservation transaction and request cache; no running bundle is extended.

Standing approval freezes a service identity, template digest, per-batch duration/member bounds, optional dispatch cutoff and optional cumulative seal cap. The seal transaction chooses time once; empty/capacity waits consume no ordinal/window. Every committed seal, including a subsequently refused, unsubmitted-expired or explicitly abandoned one, consumes the explicit seal cap if supplied; this cap is separate from unit execution-retry accounting. Without a cap there is no default lifetime notebook limit. One issuer and a fixed approved transfer-width advancer pool use existing indexed due claims and joined lifetimes, not a goroutine per historical owner. A terminal A can retain collection/member ownership while B seals other eligible work. Completing standing approval stops only new seals, never recovery of old original rights. Missing-output reexecution is not inferred from terminal status; [demand-blocked recovery](design.md#demand-blocked-result-recovery) explicitly accounts for overlapping attempts rather than abandoning A. The recovery policy below is separate from turnover; tested scope is recorded in the project README.

Each standing advancer alternates its preferred due-work class after admitted work: running-owner
observation, then other managed work (including collection), with work-conserving fallback if the
preferred class has no eligible owner. Due order remains within each class, and bounded lost-claim
re-selection/admission/fencing remain unchanged. Empty claims do not consume a class opportunity.
This gives both classes service opportunities under sustained backlog; it neither preempts active
IO, overrides `NextDue`/RetryAfter nor promises a per-owner wall-clock SLO. The approved width and
configured cadence are unchanged, not new polling/resource authority or another scheduler.

## Release and refund evidence

Logical slot release, member release, attempt refund, and acceptance require different evidence. The table summarizes the policies below; it is not another unified “done” state.

| Evidence | Execution slot | Member ownership/resources | Execution-attempt refund | Scientific acceptance |
|---|---|---|---|---|
| Exact correlated logical terminal | Release that original slot | Retain until separate reconciliation | No | No |
| Genuine SDK final and reconciled partition | Not by FINAL alone | Release the reconciled member reservations | Only exact never-started reservations | No; candidates validate independently |
| Qualified clean CPU capacity refusal | Release exact refused slot | Release exact never-admitted reservations | Once, exact bound charges | No |
| Positively proven pre-submit expiry or operator abandonment | Release exact unsubmitted slot | Release exact proven reservations | Once, exact bound charges | No |
| Logical terminal plus every original notebook unit accepted | Release/retain prior release | Release redundant original ownership/resources through fenced logical settlement | No | Already established elsewhere |
| Raw publication or accepted candidate alone | No | No automatic release | No | Raw: no; pinned valid commit: yes |
| Unknown effects, timeout, nil execution reference, or human marker | No | No | No | No |

### Exact logical terminal

Execution-concurrency bookkeeping concerns the exact owned logical provider execution, not
physical destruction of Kaggle's VM. A qualified exact-version/source/input-correlated provider
terminal observation may release that session's execution-slot reservation independently of
pending collection, numerical acceptance and member final receipts. Terminal is not scientific
success, complete output retrieval or generic descendant-exit proof. Ordinary uncertain-member,
retained-candidate and retry authority are separate; external slot release cannot fabricate any
of them. Unknown identity, submission or terminal observation stays held. Log EOF/disconnect,
member acceptance, elapsed deadlines, deletion or an RPC cancellation acknowledgment alone do
not settle that identity/policy. A provider terminal **status** and a cancel-request acknowledgment
must not be conflated. Kernel/version numbers are not cancellation session IDs.

For the CPU HTTP protocol, only exact pinned SDK status strings `COMPLETE`, `ERROR` and `CANCEL_ACKNOWLEDGED` qualify after a fresh successful exact-version/private/source/input/CPU/internet correlation against the durable verified execution. Missing/numeric/default/other strings, `CANCEL_REQUESTED`, hints and failed correlations remain nonterminal. The fenced finish monotonically releases execution-slot accounting without releasing member ownership.

A cancellation-request ACK is not a terminal status observation. Logical execution accounting does not require proof of physical VM erasure and does not claim generic descendant exit.

### Clean capacity refusal

A subsequent provider capacity refusal is possible even after honest local accounting release.
Only the qualified decoded refusal below, with no conflicting execution identity, may retire a rejected attempt and permit a new batch after a durable cooldown. Generic HTTP429,
timeout, missing reply, absence or an empty listing are not non-dispatch evidence. Do not repush
an uncertain Save or reuse/renew its original rights. New genuine batches receive new fixed finite
identities/windows under explicit standing work/resource/concurrency and any actual cumulative
budget approval; there is no invented default lifetime notebook cap. Accelerator quota metadata
neither grants CPU allowance nor guarantees admission. Collection retains good data/ACK prefixes
and may continue while independent eligible work uses available approved execution slots.

The opt-in refusal predicate is the exact decoded application error `Maximum batch CPU session count of 5 reached`, zero/omitted kernel and version, empty ref/URL and no invalid-source identities, with no transport/read/decode/Close failure and an explicitly positive cooldown. The number five is not quota authority. This is an operational non-admission policy, not proof that input/notebook metadata was never created. A distinct reconciled no-execution record binds the original submission/source/bundle/members. One fenced atomic finish checks there is no contradictory receipt/start/grant/final/candidate evidence, refunds only that never-admitted reservation attempt once and releases only its owners/resources. It fabricates no worker final, loss, domain verdict or physical termination. Any SQL/callback failure rolls back the whole finish transaction. The maximum original absolute cooldown across refused owners gates fresh seals, not cached recovery; it is never rebased on restart or a slow finish.

### Positively unsubmitted expiry

If the original start cutoff expires while a CPU owner is still durably `sealed`, `stage_intent` or `staged`, **before submit intent**, a fenced metadata transaction may close it as `cpu_unsubmitted_start_expired`. Original sealed identity/membership/resources and absence of contradictory execution evidence must positively establish that no notebook submission was attempted. It records distinct terminal evidence, refunds only the exact never-admitted reservations once and releases only their ownership/resource/slot accounting. It retains source, input-upload/dataset checkpoints and history, including uncertain input effects; it does not fabricate SDK finals, loss, scientific verdicts, `ExecutionTerminal` or complete collection. Already expired qualified owners retire before setup/source/provider I/O. A fresh standing batch receives distinct identities/windows within actual approval; replay of the old seal retains its original owner identity and issued rights. Reload current managed status to observe durable closure rather than relying on the cached issuance snapshot. A `submitting` owner, ambiguous Save or legacy `unresolved` owner without positive provenance stays held even with nil execution references. Expiry is never permission to renew old rights or repeat unknown input/submission effects.

Clock-omitted work has no original start cutoff and cannot use timed expiry. Explicit pre-submit abandonment has a separate proof path under [administration](#preparation-administration-and-handoff).

### Redundant all-accepted settlement

A redundant whole CPU notebook may lack a retrievable SDK final even after its result was accepted from another attempt. Only an already qualified exact logical execution terminal plus canonical acceptance of **every original notebook unit** permits the distinct controller closure `provider_logical_terminal_all_accepted`. One fenced atomic transaction records reconciled original-member terminal evidence and releases only those redundant ownership/resources. This is not a worker final, lost-output/NoExec assertion, physical descendant-exit proof, attempt refund or complete collection. `CollectionComplete` remains false when collection was incomplete; `ClosureReason` explains an honestly closed owner. A still-needed member, unknown/unqualified terminal observation or human cancel marker cannot authorize this closure. Known fully redundant unresolved owners may perform exact read-only status recovery; general unresolved work gains no staging/submission rights. If qualified terminal was already persisted, closure is metadata-only before any setup/source/provider I/O.

## Input staging and immutable prepared source

Stage only authorized inputs in a unique session-scoped namespace. Keep inputs, notebooks, and outputs private; provider credentials stay on the submitting host, outside generated source. Signed downloads do not inherit API authorization.

### Original source binding

Before submission, the CPU owner pins the exact prepared source in the charged, verified artifact catalog. Restart loads that immutable source and binding rather than rerendering issued work. A retained exact-version candidate is only an unverified hint until ordinary source/version correlation succeeds; it proves no privacy, readiness, or terminal state. Missing correlation stays unknown without latest-version discovery or resubmission.

Source preparation stays inside the managed-operation lifetime but outside the provider transfer-slot hold. Ordinary artifact admission therefore does not require two simultaneous slots. Supplied-input readiness needs explicit upfront-qualified private-input authority; automatic mode needs persisted readiness under the rules below. Neither mode proves immutable mounted versions or universal attachment/layout behavior.

### Automatic input checkpoints

Automatic input staging is an explicit opt-in service mode, mutually exclusive with supplied input.
Its preparation uses a nonsecret immutable manifest derived from the sealed CPU plan and approved
catalog agent. An existing managed owner may retain one private `input_stage` checkpoint in protected controller
SQLite storage; upload capabilities never enter public owner JSON, the artifact catalog, generated
source or ordinary progress/errors. Saves are fenced by the original CPU owner/staging phase,
instance and operation revision, preserve the public owner and issued rights, and allow only
monotonic intent/handle/completion progress. A missing handle after a recorded start remains
unknown; it does not permit another start. A dataset create acknowledgment is not version,
privacy or readiness evidence. Callers retain the existing managed-operation lifetime through
short metadata checkpoints and closure; no second scheduler or upload store is introduced.

An explicit Go-library `InputStaging` configuration composes these helpers with the existing
managed owner. The controller overwrites dynamic manifest/checkpoint/persistence/file callbacks
with original catalog authority, prevents source preparation during staging (even if an input
identity is already known), and pins source only on the later ready/staged claim before submission.
Supplied-input behavior remains separate; switching mode or changing original agent/dataset
bindings is rejected. Pending staging errors cannot mask independent persistence/cleanup failures.

An automatic-input provider snapshot is single-use: another `Stage` on that instance fails closed.
Each managed claim constructs a fresh provider from its protected current checkpoint; a stale
snapshot or an idempotent checkpoint write is not permission to repeat an external effect.
Automatic staging checkpoints intent before each new blob/create effect and handles before byte
transfer. Only a handle created in the current owned call is sent once; a previous started or known
incomplete upload remains unresolved without probes or qualified resume. An unacknowledged create
intent is never repeated. If its original validated checkpoint proves every upload completed before
that intent, a fresh staging step may instead perform existing read-only inspection of the original
namespace. Exact private-v1 metadata/history/status and complete versioned file-name/size inventory
must all pass before the normal fenced stage finish persists Ready/Input and advances the phase.
The create ACK remains false; this is observed input availability, not a claim about the unknown
Create effect. Unknown/incomplete uploads never acquire this observation path. A mere Input hint
without successful stage readiness cannot authorize source preparation. The protected post-stage
binder retains original owner/bundle/manifest/dataset/operation checks and accepts the persisted
readiness without inventing an ACK or converting automatic input to supplied mode.

Positive acknowledgments do not manufacture privacy, version or readiness. Original context and
execution cutoffs guard new effects; read-only inspection does not renew issued rights. Metadata
readiness does not prove remote bytes: the unchanged notebook bootstrap verifies all declared
mounted artifacts as regular files with exact size and SHA256 before any numerical executable runs.

### Dataset acknowledgment and readiness

Dataset-create acknowledgment accepts the exact legacy `owner/slug` reference with absent or exact
canonical URL, or the observed exact `/datasets/owner/slug` reference paired with the required exact
`https://www.kaggle.com/datasets/owner/slug` URL. Empty, foreign, URL-only and variant references do
not acknowledge creation. Nonempty error/invalid-tag fields still reject; an opaque `Ok` status
is not readiness. A valid acknowledgment survives an independent response-close failure, while
that failure remains an error.

Readiness separately requires explicit positive dataset ID, exact owner/reference, private=true,
current version 1, a unique version-1 history entry with exact string `Ready`, the separate status
RPC's exact raw `"READY"`, and the exact complete paged relative-path/known-size manifest inventory.
Case folding and absent/default values are not positive evidence. No ZIP fallback, unknown-session replacement,
latest-version selection or automatic upload resume is introduced. Required finite-session turnover is a separate managed-lifecycle contract, not an input retry mechanism.

### Upload effects and error origin

Local wire codecs describe explicit private dataset creation and blob upload fields from the
pinned SDK, but perform no RPC. Decoded HTTPS targets still require independent exact-origin
approval before use; request reconstruction is not permission to repeat an ambiguous effect.
The HTTP plumbing makes one blob-initiation or private-dataset-create attempt
without following returned capabilities or retrying ambiguous effects. A separate whole-file PUT
helper requires an explicitly approved exact HTTPS origin, sends no API authorization/cookies,
and does not follow redirects or resume. Its owned body guard joins source reads before releasing
the catalog file; a response arriving before the authorized bytes were consumed remains an error.
PUT completion requires HTTP 200/201, all authorized source bytes consumed and no error, including
independent cleanup failures. It does not establish dataset readiness.

A PUT `Do` failure whose entire error tree consists only of EOF/UnexpectedEOF is an operational
incomplete reply only after the full authorized source was consumed without a local read failure.
The request-body guard records local failures independently of what `Do` returns, including an
error returned alongside the final bytes or replaced by a later transport error. Early source EOF,
local file/response-close, checkpoint failures and unknown joined siblings remain fatal; ordinary
original-context cancellation remains operational. Local failures retain a separate non-cancellation
error leaf, so standing/main cancellation filters cannot discard their origin even when the original
cause is `context.Canceled`; public error text stays sanitized and structured causes remain available.
A committed unresolved owner may therefore keep
the CPU service alive without treating the upload as complete, granting replay, probing an unknown
upload, releasing its ownership or asserting a network root cause. Unmarked EOF and arbitrary
`Do`/`net.Error` wrappers do not acquire that qualified EOF origin.

The normal command constructs its CPU client through `kaggle.NewCPUHTTPClient`, which privately
owns a fresh standard transport and internally parsed PEM roots. Its TLS1.3, HTTP1/empty-ALPN,
no-proxy/no-custom-dial profile and configured positive client timeout are unchanged. The mutable
transport/TLS configuration and alternate-protocol registration are not exposed. General explicit
`CPUHTTPConfig.Client` implementations keep the conservative policy; replacing or decorating the
actual RoundTripper loses construction qualification even if it returns a buried private origin.
Only this constructed standard transport can attach a private intermediate operation origin to
an actual PUT `RoundTrip` failure with no response, exact helper-owned body binding and a live,
untraced request context. That intermediate origin is not globally operational.

The PUT helper separately qualifies a non-EOF operation origin only for a nonempty artifact whose
entire authorized source was consumed cleanly, its exact fresh body/ContentLength binding with
no caller GetBody/Cancel/auth/jar/redirect callback, no returned response, live original context
and no inherited `httptrace.ClientTrace`. It joins body reads and closes the owned file before
promoting only the isolated original transport-error branch. Independent file/response-close,
source, checkpoint, metadata, rejected/stale proposal, SQL, Commit and unknown outer siblings
remain fatal. Zero-byte inputs acquire no new untyped-transport qualification; existing EOF and
cancellation policy is unchanged. Inherited tracing is preserved, not stripped, and arbitrary
caller cancellation causes are not relabeled. A timed standard client may add its own internal
Cancel/deadline context; its cleanup cancellation is not cancellation of the original bound context.

This is a qualified **operation-origin uncertainty** contract, not a leaf whitelist,
network-root-cause attribution, assertion of delivery/commit or claim that remote protocol errors
are transient. A positively accepted and committed managed finish is still required for the service
to continue. The original incomplete checkpoint, held ownership/resources, attempts, clocks and
source pins remain unchanged; a later claim makes no Start/PUT/Create/probe. No global service
error catch, new operating/degraded mode, watchdog or lifecycle policy is introduced.
Read-only dataset metadata/status and exact-version file-page helpers preserve optional identity,
privacy and version presence plus raw status without turning omissions/defaults into observations.
Input Start/Create and read-only inspection HTTP response decoding uses the existing remote-read
origin: an empty/incomplete response with direct EOF/UnexpectedEOF is operational, including on
HTTP200. Actual response-body read errors retain their structured causes; an unknown joined read
cause is not made operational by the marker. Semantic JSON, size/identity checks and independent
local, response-close, checkpoint and metadata failures retain their existing classification. Only
the remote decode is marked, not subsequent decoding of retained local JSON bytes. A lost Start
reply still permits no replay/probe; a lost Create reply still permits only the original qualified
readiness recovery, without fabricating its acknowledgment.
The inspection helpers fetch one bounded page/request, retain independent response-close failures and never infer
READY, follow cursors automatically or select a file version from current/latest metadata. 

### Safe PUT diagnostics

A failed one-shot PUT emits
one static-format numeric/boolean diagnostic: response presence/status, local source bytes consumed,
expected bytes, typed timeout/cancellation/deadline flags and the original context state. Its
`do_error`, `eof_qualified`, `source_error`, `file_close_error` and `response_close_error` booleans
are recorded directly at the owning boundaries, after joined request-body and response/file cleanup.
EOF qualification can coexist with a later independent file-close failure; it does not make that
sibling operational. A transparent sanitized PUT error carries those five facts without changing
its original cause tree or classification.

The ordinary managed finish emits one additional `operation=input_upload_put_finish` event only
for that fresh failed PUT, after its transaction cleanup. It attributes the original claimed
`owner_id` (only `managed-` plus 64 lowercase hex digits, otherwise static `invalid`) and numeric
`operation_revision`, repeats the five owning facts, and reports `put_expected_cause`,
`finish_committed`, `expected_cause`, `service_pending`, `canceled` and `context_canceled` booleans.
`put_expected_cause` describes the original operation error; `expected_cause` describes the whole
returned error including finish failures. False can mean a known fatal local origin or an
unclassified origin, not a diagnosed remote cause. `service_pending` is the existing committed
operational-error disposition, not a new retry policy. `finish_committed:false` means commit was
not positively confirmed; it proves neither rollback nor absence of remote effects. Finish
cancellation facts are sampled at return. The finish event is independently attributable; the
stage-only line has no owner identity, and concurrent log order/cancellation does not prove which
worker initiated shutdown. Neither event is persisted as another authority or replayed from a
checkpoint.

Local consumption is not network delivery or server commitment. No error text, target, token,
filename, headers, response body or dynamic type payload is logged; diagnostic facts never change
classification or checkpoint policy. Unresolved checkpoint replay makes no new PUT and emits
neither a duplicate PUT diagnostic nor a PUT-finish diagnostic.

Full capability URLs—including capability-bearing paths without queries—are credentials; never log, unwrap for display, or distribute them as diagnostic evidence.

## Retry and overlap

Shared demand, accounting, validation, and cancellation rules belong in [demand-blocked recovery](design.md#demand-blocked-result-recovery). The policies here supply Kaggle-specific evidence; none retires an uncertain original merely to free capacity.

### Automatic inaccessible-output qualifier

Automatic eligibility must use a concrete inaccessible-output observation, not arbitrary LastError text, healthy execution merely taking time, an unknown submission, rejected science or retained candidate awaiting validation. The initial supported qualifier is a correctly bound CPU **collection HTTP429** whose complete error tree has only that clean remote origin after owned I/O closes. HTTP500, timeout, EOF, empty listings, status-read failure or an independent SQL/read/Close/cancellation branch does not grant overlap. This is not a universal unavailable-output classifier. Record scope explicitly: a listing failure covers that original owner, a particular result failure only its unit/assignment; successful unrelated retrieval cannot clear another scope's blocker.

Dependency and current-stage demand are checked transactionally as specified in Design. A successful unrelated retrieval does not clear another unit/assignment or owner scope. All original charges and retrieval/late-result rights remain.

### Explicit terminal-finite overlap consent

A separate **explicit operator** terminal-finite overlap approval uses the existing `unit-repair`
operation for one exact missing unit. This is direct current-unit demand for an independently
submitted active, ready, non-drained run; it does not invent a dependent graph or workflow. A
workflow-associated run must still be its active workflow's current stage. The request pins the
original unit/spec, inspection token and complete original assignment/digest set, explicitly
accepts possible duplicate computation and grants **zero** additional attempts/resources. Every
current owner must be an original fixed-Kaggle CPU member with an already-known exact execution,
input and prepared-source binding and no genuine member final. The operator may record this
conditional terminal-only permission while that exact execution is still running; approval is
not a claim that it terminated and can never admit a replacement before already-qualified exact
logical terminal evidence and released execution-slot accounting are persisted. This is limited
to the exact enrolled originals, not a global policy for future owners. An authentic uncertain
inventory or no lifecycle inventory are both permitted; neither becomes quiescence, never-started
proof or a refund. Any candidate (including rejection), canonical acceptance, unready/paused
unit, unknown/nonfinite owner or exhausted original attempt allowance refuses approval.

The separately typed one-shot approval retains the exact original managed owner/bundle/execution/
source bindings, original used/allowed attempts and every old owner/resource charge. The normal
seal transaction rechecks these bindings, the complete current owner set, qualified logical terminal state, current-unit demand,
candidate absence and ordinary resource/capability constraints, then consumes the approval for
one additional assignment and records its demand witness atomically. Original rights/seals remain
immutable; request replay does not issue twice, and a generic SDK no-start refund cannot
re-arm a consumed approval or restore automatic429 fallback. The sole exception is the existing
qualified **clean CPU capacity refusal**: its fenced atomic never-admitted retirement/refund
releases only the exact refused reservation's consumption, preserving the same approval nonce,
original pins and all refused/replacement witness history. This does not authorize another
computation: that provider-qualified reservation never executed. A fresh seal still waits for
the original refusal cooldown and rechecks every ordinary approval/admission condition. Replaying
an old refusal cannot release a newer reservation's consumption. No generic refund/final/expiry
path can perform this re-arm. A progressing replacement does not authorize a third copy. Shared first-valid acceptance and [all-original-members-accepted logical settlement](#redundant-all-accepted-settlement) apply. This explicit-risk branch does not broaden the automatic HTTP429 classifier or
its dependent/workflow demand requirements.

### Renewing consent after explicit pre-submit retirement

After a positively proven operator pre-submit retirement refunds an exact consumed replacement,
its explicit overlap permission remains consumed. Only a **new** exact `unit-repair` risk consent
may renew it: bind the predecessor request/consumed assignment/retired owner and the persisted exact
`cpu_operator_abandoned_pre_submit` plus refunded charge. Recheck current spec/token/original owner
pins/readiness/candidate absence, with unchanged original used/allowed numerical attempts and grant0.
Keep all predecessor approval snapshots and request/witness/retirement/charge history. Generic SDK
no-start refunds/expiry do not renew consent or restore automatic429 fallback; the qualified clean
capacity-refusal exception remains distinct. No new scientific identities, resource allowance or
retry budget is created. Normal fresh seals still obey the configured assignment cap and capacity.

### Standing ordinary interrupted retry

The optional server-local CPU planning `ordinary_interrupted_retry` approval enables unattended
ordinary retries during **fresh standing fixed-CPU reservation**, not a provider PUT/Start retry
or worker rerun. Absent/disabled configuration preserves the ordinary interruption blocker.
Approval is an owned once-per-instance startup snapshot, outside old request/template digests;
requests/application payloads cannot supply or enlarge it. Scope matches the exact original
failed standing service/configuration digest, optionally exact runs. A separately approved
future target may differ; later failures in that target need their own explicitly covered source
scope, not inherited widening.

Eligibility rechecks in the same reservation transaction: latest non-refunded original charged
member and genuine stored FINAL containing this unit in `Interrupted`; released **all** owners;
no acceptance and no retained candidate of **any** state (including rejected); unchanged original
unit/spec/runtime/validation/placement; and remaining approved allowance. Provider terminal,
quiescence-only reconciliation, stale older failures, absent charge/FINAL or raw reason text is
insufficient. Typed resource-stop, overlap, native/direct finite planning and explicit manual
repair retain their existing separate contracts. Selection never reads scientific payloads.

The scope's positive `max_total_attempts` is an absolute restrictive TOTAL cap, not added retries
or proof of historical binary defaults. It is bounded by current effective allowance and any
known stricter original-base pin plus existing explicit grants. First-ever finite issuance may
record an original base only with no prior member/charge/attempt history; zero after refund is
not first-issuance proof. Legacy missing pins can use an explicitly approved scope/current cap
without inventing history. The policy never increments extra grants, resets counters, or refunds executed
work. For a two-total cap, a charged first attempt leaves at most one further execution attempt.

No eager clear/requeue gap exists: the private decision passes through normal approved profile,
capability, resource/backoff/spool and host admission; only successful atomic reservation clears
the blocker and writes owner/charge/receipt. No-fit leaves it blocked and independent work can
continue. Original FINAL, request/cache replay, source/bundle bytes, clocks, unit/result identity
and accepted/retained results remain unchanged. Restart or later configured approval naturally
re-evaluates original metadata; no ephemeral retry queue or one-shot callback is required.

Optional memory isolation is explicit policy over already approved **exclusive profile IDs**,
not typed per-member OOM, measured demand or a new allocation. Only the safe notebook-level
reported-memory code selects known-memory isolation. Unspecified ERROR, missing/unqualified
classification follows `unknown_classification`: default `hold`, or explicitly conservative
`isolate`; no implicit shared fallback. Known COMPLETE/cancellation follows ordinary placement.
Without memory-isolation configuration the approved ordinary path remains available. Optional memory observations grant no retry/escalation authority.

An isolated retry seals one unit in one member of a new notebook without changing the frozen
`workers_per_session` upper bound. Existing immutable requirements and monotone operational
floors still apply. `max_isolated_seals_per_unit` counts committed isolated seals per run/unit,
including later genuine no-start/refusal/pre-submit refunds; it is **not** a global concurrency
limit. The normal shared fixed-CPU held-session ceiling remains global across old/future service
identities and all slot-held phases, including uncertain submissions. No-fit or isolation-cap
exhaustion cannot fall back to shared placement. A destination receipt is atomic with successful
reservation; normal request/owner/charge guarantees provide replay/concurrency idempotency.
Exact refunds/launch-no-start restore the relevant interruption blocker even when policy is now
disabled, so a refund neither re-arms isolation nor leaks permission into ordinary shared work.
Disabling policy prevents future standing retry reservations, not old sealed execution/collection/replay;
compatible receipt/refund-aware code and history must be retained after issuance.

This is a prospective standing controller policy, not autonomous retry inside a running notebook. Memory observations do not create typed per-member resource evidence.

## Preparation administration and handoff

The [shared managed-action admission fence](design.md#managed-preparation-handoff-and-scoped-administration) owns close, drain, exact generation/revision replay, closed replacement, and explicit resume. Closing admission pauses collection as well as preparation. It neither cancels admitted actions nor proves old-process/provider quiescence. Scheduled/on-demand logs and explicit archive transfers use lower transfer admission and remain separate reads.

### Stopped-root inspection

Stopped-root preparation administration uses the existing exclusive controller authority lock and local child-quiescence proof, without starting a controller, restoring services, creating a root, migrating SQLite or initializing the artifact store. It accepts only an existing supported schema. Bounded keyset inventory exposes original owner/bundle identity, phase, an inspection token and upload index/path/digest/size/progress/handle-presence/HTTPS-origin metadata, never private tokens or complete upload URLs. The one permitted CAS read is the original digest/size-pinned input-manifest metadata (at most1MiB); application/runtime/scientific payloads are not opened. Mutations also reject any retained active managed operation rather than clearing it on the assumption that stopping the controller completed it.

### One-shot original upload cancellation

An explicitly approved upload cancellation consumes exactly one retained original started/incomplete resumable-upload handle internally. It requires the original validated checkpoint/manifest and the same positive pre-submit proof used for retirement, a matching inspection token and explicit origin/index selection. It sends one bounded unauthenticated DELETE to that original approved Google upload URL, without redirect, probe, PUT, replacement, retry or provider credentials. A durable intent in the existing request journal precedes the effect; per-original-owner/upload-slot accounting prevents another request ID from bypassing an unresolved intent. A same-body replay returns its recorded outcome without network I/O. Only observed HTTP499 with clean response consumption/Close acknowledges cancellation; other statuses, failures and lost replies stay uncertain. Neither acknowledgment nor uncertainty changes the checkpoint, proves non-submission, or releases ownership. This is upload cancellation, not notebook termination.

### Live exact-owner retirement fence

An exact-owner live preparation projection reuses the bounded original metadata proof and exposes
only safe upload/create/progress flags, origin-only handle presence, inspection token and admission
status. It reads the verified small original input manifest, not scientific/runtime/source bytes;
no tokens, capability URLs, bodies or raw checkpoint are returned. Inspection can report blockers
while an operation is active. Live retirement requires closed/drained admission held through the
entire existing proof/mutation commit against resume, fresh seals and claims. It retains exact
original bundle/member/no-submit/receipt/grant/report/final/candidate/charge/reservation checks and
refuses current-instance active operations or target-bound uncertain children. A prior-instance Go
operation marker may use only the existing metadata-only local recovery, never a combined new claim
through the closed gate. An old validator is positively unrelated only when its retained candidate
resolves to a nonmember assignment; missing/unresolved bindings and unsupported continuation roles
conservatively block retirement. Positively unrelated unproven children remain charged and untouched.
Generic offline root-quiescence and SDK proof gates are unchanged. Upload history/unknown effects remain
retained; this is neither upload cancellation nor permission to replay Stage effects.

### Explicit pre-submit abandonment

Separately, explicit operator abandonment may close an original bounded **or clockless** preparation as `cpu_operator_abandoned_pre_submit`. It reuses the original sealed-bundle/member/no-submit/reservation/refund proof and additionally requires the original exact unrefunded unit-charge records. It rejects submitting/legacy-unresolved owners, execution hints and contradictory receipts/grants/reports/candidates/finals/ACKs. Cancellation evidence is neither required nor sufficient. One fenced idempotent metadata transaction records the honest distinct closure/evidence, refunds the exact never-admitted charges once and releases only that owner's member/resource/slot accounting. Accepted results, original manifests, private input checkpoints, source pins and history remain unchanged; no deadline, SDK final, data loss, provider terminal state or complete collection is fabricated. These commands neither plan replacement work nor reset standing seal counters or original rights. 

Retirement changes only proven local ownership/accounting. It retains uncertain input effects and does not authorize Start/PUT/Create/Save replay. [Operations](kaggle.md#stopped-pre-submit-preparation-recovery) specifies the bounded inspection/cancellation/separate-retirement procedure.

## Diagnostics and failure status

### Issued-feature compatibility

Once v1 diagnostic source has been issued or an ordinary-interrupted-retry receipt exists, pre-feature binaries are not a validated rollback. Retain compatible diagnostic readers, receipt/refund guards, and original source, receipt, charge, and recovery history even when optional configuration is disabled. Disabling configuration does not revoke existing sealed execution, collection, replay, or refund obligations, or authorize rewriting issued source or history.

### Terminal and notebook failure projections

After successful exact correlation, the first known terminal kind (`COMPLETE`, `ERROR` or
`CANCEL_ACKNOWLEDGED`) and local observation time are retained atomically with the terminal/slot
finish in private owner columns. These are operational evidence, not member outcomes or an OOM
retry/resource diagnosis; arbitrary provider failure text is not persisted or logged. Existing
terminal owners with no kind remain honestly unknown, not backfilled from their terminal bool.
Legacy `ManagedSession` JSON is unchanged for strict clients. The read-only opt-in
`/v1/managed-sessions/{id}/terminal-status` projection exposes original identity, terminal bool,
`status_known`, qualified kind and observation time without another provider request or advancing
any owner. It records the first qualified terminal observation, not a fresh status or execution
clock, and grants no replacement/overlap/resource authority.

The first qualified terminal `ERROR` also retains one private allowlisted notebook failure code.
Only the exact trimmed provider sentence `Your notebook tried to allocate more memory than is
available.` within an original 4096-byte input becomes `provider_reported_memory_exhaustion`;
every other ERROR reason becomes `provider_error_unspecified`. Arbitrary prose is discarded,
not copied into metadata, logs or errors. COMPLETE, cancellation and uncorrelated observations
carry no reason. Old owners without a captured code stay unavailable; no inference from text,
a terminal bool or application outcomes backfills them. The separate operator-only
`/v1/managed-sessions/{id}/failure-status` returns the original terminal projection, a
`reason_recorded` flag, optional code and static summary. Both legacy owner and terminal-status
JSON remain unchanged. This is notebook-level provider reporting: not a measured peak, member
OOM, required allocation, typed resource-stop or authority to retry/escalate.

Supported projection fields and omission meanings are in [Reference](reference.md). These cached reads make no provider request and advance no owner.

### Optional fixed-worker memory observations

Trusted bootstrap `memory_diagnostics_version:1` explicitly enables one evolving operational
sidecar, `diagnostics/memory-v1.json` (at most 64KiB/64 original members). Zero/omitted mode
preserves the legacy source/stamp/marker/publication shape. Mode is pinned in both prepared
source and the fixed-session marker; unsupported modes or flipping an issued root fail closed.
Diagnostics mode is not an agent-version floor: current approved software can render mode0.
Fresh unpinned owners use the current notebook renderer and approved agent artifact; source reuse
is restricted to that exact original owner's verified pin. Retained pins may still need lawful
original staging/submission recovery as well as collection/archive access. Recovery-only standing
configuration prevents new issuance by an old service without altering those original rights.
It requires an explicitly approved matching agent artifact and reader, never rewriting an old
issued source or scientific bundle/candidate/final/ACK. The original source stamp, not today's
configuration, enables the exact diagnostic path.

Sampling is **boundary-only**: runtime initialization, owned process start, durable grant/result
boundaries and synchronized owned completion. There is no periodic observer or delivery SLO.
PID/start-tick checks bind numeric `/proc` samples to the owned leader only; no descendant scan,
retained-PID adoption, wait4 attribution or process-tree total is claimed. `VmHWM` is the leader
process-lifetime high-water actually observed at a boundary, not guaranteed final/max-ever or
per-unit peak. Grant indices mean the last durable grant when sampled, not causal attribution.
A long unit or whole-notebook death can leave only an earlier prefix.

The memory-only cgroup-v2 observation reuses bounded mapping and physical-root/ancestry proof.
Only established effective limits are known; hidden/delegated/v1/unsupported/missing controls
remain unknown/partial rather than the approved profile. Current memory and OOM/event deltas
are scoped shared-cgroup observations which may include siblings/unrelated processes, not
member-OOM proof. Baseline time/identity, unavailable reads, migration and sticky counter reset
are explicit; unavailable is never zero. No raw proc/cgroup paths, argv, environment or errors
are exported. Fixed-worker admission and `HardTreeMemory:"unknown"` remain unchanged.

Publication uses the existing guard, pending/atomic replacement/fsync and original spool ledger,
prospectively admitting both bounded copies. Missing existing headroom disables only this
optional writer; it grants no extra allocation, kills or retries. Real diagnostic infrastructure
failures retain their independent causes under static wording and are deferred until ordinary
scientific candidate/final publication completes. Restart preserves the validated sequence,
observed peaks and baseline prefix, marking previous observations interrupted without adopting
processes. A saved observation is neither a FINAL nor exit/ownership proof.

The managed collector counts diagnostic opens in its normal quantum, validates original owner,
bundle/export/member/grant identity and attaches the fenced original execution/source. One
private latest record accepts exact sequence/byte replay, rejects conflicts/older/regressing
peak documents and never creates a finite ACK. Bad/missing optional contents do not pin saved
scientific pages; independent transport/Close/cancellation/SQL causes and real provider backoff
remain visible, without inaccessible-member/overlap facts. The operator-only
`/v1/managed-sessions/{id}/memory-status` exposes cached metadata, not a provider refresh or
promise of a last snapshot before settlement. Legacy status views remain unchanged.
Explicit archive export negotiates the exact v1 namespace in an authenticated response header;
the strict extractor permits only that bounded file/directory. Its protected raw sidecar bytes
are not diagnostic acceptance; generic finite import still imports only scientific records.

## Logs and output archives

Shared [job observability](design.md#unified-job-observability) binds native text to original assignments and keeps stdout protocol-only. Finite stderr becomes provider log content until retrieved. Observations, advisory actions, and retrieval never replace ordinary import/validation or exact terminal reconciliation.

### Automatic log observations

Automatic Kaggle observation uses frozen configured transports, durably verified exact notebook
versions and existing joined transfer admission. It starts immediately and repeats after each pass
with a default one-hour interval (`--kaggle-log-interval`, zero disables). It runs independently of
managed execution/collection; sequential observations each retain the existing 60-second network
cutoff. The cadence is not a promise of receipt every hour. Current owners and a bounded tail of
64 most recently sealed closed owners are considered; one successful bounded closed observation
is enough to stop polling that owner. Execution-terminal owners still collecting/unresolved remain
observable. Hint-only/pre-submit owners never authorize a log request. Logging never stages input,
pins source, advances an owner, imports results or changes execution rights.

Provider snapshots are byte/time/entry bounded;
unchanged-prefix suppression uses bounded in-memory metadata, with explicit replay/reset/limit
markers. Restart/cache eviction may replay output; provider truncation, long outages, or more than
64 closed owners between observations can leave gaps. No archival backfill or durable log cursor
is promised. Controller receipt/deployment-log retention, not an additional Hermes log store, owns
retained observations. Operators read that ordinary log through existing service/file tools;
Hermes exposes no retained-log read API. On-demand `managed-logs` is a fresh upstream observation,
not history retrieval, and is not needed for automatic collection. See the
[operator logging guide](operations.md#logs-and-progress) for emission, activation and upgrade steps.
Ordinary OS log-sink writes are not a hard wall-clock filesystem/device containment guarantee.
Both native and provider customer output can contain secrets: protect the combined log and do not
treat raw text as safe transport diagnostics. Retrieval failures expose
static reasons/numeric statuses, never credential-bearing provider error bodies or URLs.

### Advisory exact-owned Kaggle logs

An explicit operator request may observe logs for an already verified exact private CPU
execution through its existing frozen service transport. Log access uses the original sealed
owner/bundle/source/input metadata and exact notebook version, not candidate hints or latest
lookup. It does not reread payloads, discover credentials, enter effect-capable setup, or
introduce a provider registry. Ordinary joined transfer admission bounds the read; only its
temporary accounting changes. Managed phase/slot/cursor, results, execution rights and scientific
acceptance remain untouched.

Live SSE and persisted JSON logs share bounded parsing and explicit operator-facing log/end/error
records. An end marker or EOF is not notebook exit; limit termination is not complete history.
Keep raw/encoded record and total-byte limits, caller/controller cancellation, response-close
provenance and bounded observation/write deadlines. Ordinary CLI interrupt behavior remains
unchanged; arbitrary stdout pipes are not hard-bounded by the network timeout. The on-demand
command adds no reconnect, deduplication or durable log cursor/archive. Automatic observations
into the controller log follow [automatic log observations](#automatic-log-observations), including bounded in-memory prefix suppression and explicit gaps/replays; no numerical progress API
is required. Repeated on-demand observations can replay records. Provider errors are safe static
status/protocol facts, while the intentionally exposed notebook log text is private operator
content that may contain application secrets. See the [operator command and fixed limits](kaggle.md#bounded-exact-owned-kaggle-logs).

### Advisory download and cancellation actions

`request-download OWNER_ID DESTINATION_DIR ACTION_FILE` creates or preserves a bounded operator-local advisory action from original verified execution/bundle/source and final-ACK metadata only. It contains a plain unsigned notebook-page URL, exact version, private local destination and human resolution state; unknown output inventory stays unknown. Full final ACKs suppress the action. Stable locking, strict private-file validation and atomic replacement preserve concurrent/other actions. It grants no provider execution, result acceptance, member release or retry authority. Human `downloaded`/`resolved` markers do not bypass ordinary finite import, integrity checks or validation. The command itself introduces no automatic trigger or server task ledger. Automatic clean-429 notifications follow the rule below.

For a redundant exact Kaggle execution whose supported API cannot cancel without an unavailable internal cancellation-session ID, use the operator-action file with a distinct cancellation action: plain unsigned notebook-page URL, exact execution/version, original owner/bundle/source identity, reason and advisory resolution state. Do not substitute kernel ID/version for session ID, guess identifiers or invent a cancellation endpoint. Automatic cancellation requests are projected to `operator-actions.json` in the controller's protected state root, on that controller's host and account. Reuse the existing bounded private-file/lock/atomic-replace mechanism and the same schema-1 action aggregate as manual download requests; cancellation has a separate kind/identity and omits download-only destination/inventory fields. Do not repair an unsafe existing root or silently use another directory. One joined cadence retries from durable accepted/member/execution and current clean-429 access facts, not a new notification ledger. It also projects inaccessible-output download requests, without waiting for demand or another provider operation: exact unaccepted/unretained missing results use `reason_code=collection_http429` and a validated private `operator-downloads/OWNER_ID` leaf under the controller root. Current fact owners are keyset-paged with bounded metadata; file failure retains the page cursor for retry, and restart reconstructs requests idempotently from the same facts. Needed unresolved executions are not reopened, resubmitted or released to deliver a notice. Manual/automatic download reasons are advisory first-write-wins for the same legacy identity; source/destination bindings remain immutable. A local notification-file failure remains visibly pending and does not roll back accepted science or release resources; database/authority failures remain failures. Notification or an edited human marker does not prove termination or release capacity; ordinary qualified terminal observation/reconciliation remains separate. Automatic recovery therefore does not depend on automated Kaggle cancellation. Identifier discovery/direct cancellation is a separate follow-up, not an account-operation grant.

### Explicit original-version output archive retrieval

`download-output ACTION_FILE ACTION_ID LIMITS.json` is an explicit companion to the advisory
request, not an automatic collector/importer. It revalidates the original owner, sealed envelope,
prepared-source digest and private execution reference. Operator-mTLS `POST
/v1/managed-sessions/{id}/output-archive` proves the original pinned source/input/profile/submission
binding and takes its saved-root-relative publication prefix without re-rendering or setup. The
existing startup-frozen read-only CPU client supplies authentication and approved origins. A
separate CPU archive operation requires the exact retained `KnownExecution`, sends its numeric
version with **no filePath**, and reuses the authenticated API followed by one unauthenticated,
cookie-free, no-follow approved HTTPS download. The unsigned notebook-page URL is not retrieval
identity. No provider claim, observation/collection advancement or execution mutation occurs.

Explicit whole-archive entity-byte, expanded-byte, all-logical-entry and transfer-time budgets are
required; per-file artifact/output bounds do not imply aggregate allowance. Identity HTTP encoding
keeps archive entity bytes distinct from decompression. Existing frozen provider transport bounds
still apply. The proxy uses joined root transfer ownership and a completion trailer emitted only
after actual EOF and clean independent Close; an apparently parseable prefix is insufficient.

A fresh private operator stage retains the unmodified original archive. Content-detected single-disk
ZIP (Store/Deflate, base ZIP64), TAR and single-member gzip TAR use bounded standard decoders;
unsupported formats/features fail rather than trigger another route. ZIP central inventory is
bounded before standard-reader allocation, with local/data/descriptor-region checks and full-member
CRC/size consumption. TAR requires both terminal zero blocks and aligned zero tail; gzip requires
its checksum/footer and raw EOF. Total decoded TAR framing/extension bytes also consume the expanded
budget. All logical entries, including ignored working files, are checked for unsafe paths, links,
unsupported types, sparse/encrypted forms, duplicates, parent/type/case collisions and resource
bounds before selection. Only the exact original publication prefix is emitted, using exclusive
regular-file creation; no path cleanup, wrapper guessing, archive permissions or link restoration.

Selected names are limited to original `bundle.json`, canonical candidates/finals/blobs and genuine
`pending/<digest>` plus the empty publication lock. Blob contents must match their filenames; the
bundle envelope must equal the original. Pending bytes are never promoted, and the lock proves no
quiescence. **Archive `ack.json` is rejected**: only ordinary finite-import may obtain/write trusted
controller ACKs. Canonical metadata/payload bytes are preserved, not reconstructed. Only whole-archive
success publishes an import-ready directory; failure retains private partial staging and emits no
completed path. Completed destinations are never overwritten. The operator separately invokes
ordinary finite-import/validation/ACK handling; no advisory marker, acceptance, final, ownership,
attempt allowance or external accounting is changed by retrieval. Retrieval correctness does not guarantee private-provider availability, live snapshot/layout, throughput, or installed/live qualification.

## Known limits

The adapter is not a general cloud manager. Configured CPU capacity, cooldown, and local slot release do not guarantee account entitlement or next admission. Provider-terminal observations concern the exact logical execution, not physical VM erasure. Unknown cancellation-session identity cannot be replaced with a kernel/version number.

Running-notebook refill, automatic upload resume, latest-version recovery, and generic uncertain-effect clearing are unsupported. Input readiness metadata does not establish immutable mounts; the bootstrap's exact regular-file size/SHA256 checks remain required. A platform may kill an atomic unit without saving a FINAL or diagnostic snapshot.

Adaptive dedicated execution and unexpected-shortfall retry inside a notebook are not implemented. Controller-side approved placement and standing retry/isolation do not grant an offline worker extra attempts, memory, bounds, or work. GPU execution is unsupported. Source/synthetic tests, compilation, and a fixed example's provider trial are different evidence; use the README for tested scope.
