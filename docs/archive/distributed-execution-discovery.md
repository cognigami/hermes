# Selected Hermes investigations and trials

This record preserves Hermes-specific observations that would be lost in the shorter [project history](project-history.md). It condenses the former discovery and deployment guides; it is not a new experiment, a complete chronology, or an operating procedure. Historical observations were not rerun or independently requalified during the documentation refactor. Dates below are those recorded by the original documents; undated trials remain undated.

Current contracts live in [Design](../design.md) and the [Kaggle adapter design](../kaggle-adapter-design.md). Current tested coverage belongs in the root [README](../../README.md). Commands, approvals and recovery procedures belong in the maintained guides. Old permissions are not reusable.

## Dask and Dagu selection evidence

### November 21: Dask documentary assessment

The investigation reviewed public stable documentation and rendered scheduler/worker source, reported as version 2026.8.0. It installed no package and ran no cluster or benchmark. Scheduler non-persistence and the inspected worker's close-on-broken-scheduler-stream path did not establish survival of issued computations through scheduler failure. Retirement addressed in-memory data movement, not an arbitrary application's atomic completion boundary. `fire_and_forget` did not supply durable accepted results.

These findings justified withholding the required guarantee. They did not establish the exact runtime timing of every Dask configuration. The cited stable documentation was mutable, not a frozen runtime qualification.

### November 23: native Dagu v2.27.0 trial

A bounded synthetic trial ran the released Darwin/amd64 binary, with at most two one-run workers on one physical Mac. It used a shared 1 MiB input and second-scale foreground Python work. The isolated coordinator bound to loopback; no service installation, LAN or Kaggle execution was involved. After an outside-project cache write was denied, the operator explicitly directed the trial into ignored project-local storage.

| Observation | Limit |
|---|---|
| Two root runs executed concurrently on distinct workers. | Two workers on one Mac were not two physical budgets or a LAN trial. |
| A coordinator SIGKILL and restart after about one second preserved both application PIDs and single starts; runs succeeded. | This did not establish arbitrary-outage survival. |
| A fresh run reused an application's accepted result without another input read. | Acceptance, atomic first-valid publication and reuse were fixture logic, not Dagu guarantees. |
| An idle worker was replaced and later units ran. | Active remote drain and policy replacement were not exercised. |
| A classified synthetic exit was explicitly resubmitted through a larger queue and succeeded. | No actual memory exhaustion, automatic escalation, larger physical allocation or hard enforcement was tested. |
| Normal and larger-queue jobs overlapped on the same host. | Separate queue limits did not provide host-wide exclusive admission. |
| During a 105.39-second coordinator outage, cancellation was logged around 90 seconds; the application PID was absent by 105 seconds and recovery reported lease expiry. | This was finite owner-connectivity behavior, not independent offline execution. |

Failed harnesses also mattered. One waited for a graceful event after hard worker death and timed out. Another observed the missing child but could not start a queued run while failed-worker metadata still held running slots. Neither failure became a pass after the harness changed.

The long-outage log reported `Failed to stop step: operation not permitted`. Released-source review traced an actual process-group signal call, not an intentional rejection inserted by Dagu. It did not identify whether sandbox or another OS policy caused the denial. Terminal metadata was set before signaling and could not prove cleanup. No alternate signaling workaround was attempted.

A Unix pipe-based parent-exit watchdog explained why tracked foreground commands could disappear after worker death. It suppressed signal errors and did not cover descendants escaping the process group. The worker also missed the harness's 12-second cleanup wait; all directly launched coordinator/worker processes were eventually reaped within the fixture's owned cleanup. Arbitrary orphan-tree containment remained uncertified.

### Optional source extraction and licensing

The read-only v2.27.0 assessment shortlisted durable no-replace file publication and native lifecycle/watchdog mechanisms with focused failure tests. It rejected wholesale extraction of Dagu's graph runtime and worker/coordinator protocol because their dependencies carried much of the engine. Metrics, locks and backoff helpers were not substitutes for admission or durable retry policy.

Candidate files and tests carried **GPL-3.0-or-later** notices. No special copying/embedding exception was found. A literal copy maintained under another name would retain applicable obligations; separately communicating applications were not automatically declared subject to that license. The assessment neither authorized copying nor decided Hermes's distribution policy. Its unresolved native signaling denial also prevented certifying a copied lifecycle mechanism by analogy.

## Kaggle protocol and environment findings

### November 23 and 25: public-source evidence, not account qualification

Inspection of the official [CLI at `ad776d4`](https://github.com/Kaggle/kaggle-cli/tree/ad776d4dddb30467523e64d245c795e4c7fbe394) and [SDK at `6b2aeef`](https://github.com/Kaggle/kaggle-sdk-python/tree/6b2aeef1709a65d633f2bccc8e5584c9bee49669) found no native Save/create idempotency guarantee or lookup-miss proof of noncreation. Save could omit an exact version, while a successful CLI exit did not prove all required sources were attached. Exact owner/slug/version correlation remained necessary.

Dataset status selected owner/slug, not an exact version; the CLI combined metadata and status from separate calls. Neither upload acknowledgment nor latest-slug `READY` established the mounted input version. Output listings were not content-hash inventories, and later transfer errors could follow earlier successful files. Unknown cursor/snapshot behavior required retaining independently verified output rather than discarding a partial collection.

Later public-source inspection of [SDK 0.1.38 at `46efde2`](https://github.com/Kaggle/kagglesdk/tree/46efde203816039e34205bb6cd62ad57d946c25a) found separate upload-start, upload and dataset-create effects, protected returned capabilities, and no create replay guarantee. Its cancellation request required a numeric **session** ID not supplied by Save's kernel/version fields. Quota fields described accelerator time, not free CPU execution slots. These were source findings, not service promises or permission to probe uncertain effects.

### November 27: three bounded private probes

The first CPU-only, internet-disabled script failed opening an assumed `/kaggle/temp` before mounted-input verification or agent execution. Saved `/kaggle/working` output could still be retrieved and checked. The failure did not establish whether explicitly creating the missing directory would work.

A second probe verified exclusive leaves beneath existing roots and two distinct nested canary paths. Literal responses showed that `ListKernelFiles` could supply duplicate basenames and sizes unlike downloaded payload lengths. `ListKernelSessionOutput` retained full saved-relative paths and signed URLs but omitted sizes and a page token. An exact-version download RPC returned a redirect; a separate unsigned, cookie-free GET returned the expected bytes. Basename joins, fabricated zero lengths and SDK-normalized shapes were not safe substitutes for the observed wire contract.

A third probe verified the mounted marker and agent identities, then rejected the agent's mode `0666` at the executable-mode guard **before starting it**. No chmod, copy or alternate-execution fallback was used. This was not evidence of a `noexec` mount, effective write permission, Linux execution or finite-runner qualification. Any executable deployment needed an explicit writable destination and byte budget, not a fallback invented after failure.

The first input preparation also exposed provider metadata constraints: `copyright-authors` was rejected; `other` was accepted while preserving existing software/dependency licenses without a new grant. Notebook and dataset titles needed to differ in that probe. Neither observation became a general licensing decision or platform default.

Owned notebook/dataset deletions were acknowledged and disposable trial material was removed under the applicable cleanup authority. Logical deletion did not prove physical erasure, whole-environment exit or reusable capacity. Saved output from these failures did not guarantee output survival for every failure mode.

## From finite computation to automatic collection

### November 28: first real finite synthetic computation

A local controller sealed one synthetic unit; a generated Python bootstrap deployed the Linux Go agent and synthetic runtime. Operator-mediated staging, submission and exact-version retrieval returned a genuine SDK bundle, candidate and final. Ordinary finite import and an independent native validator accepted the expected result. Member execution was quiescent, but external-slot bookkeeping remained held and execution-terminal false.

This proved one agent-backed finite computation, not the automatic managed service, broad Linux compatibility, mount/version semantics, hard limits or capacity replacement. The recorded architecture lesson was equally explicit: pursuing the Go runner's deployment problems before establishing why ordinary notebook result files were insufficient added work, time and cost against the simplicity requirement. Feasibility was not necessity. The subsequent release allowed cleanup/documentation only, not another run or backend rewrite.

### November 29: Python baseline, manual salvage and managed recovery

The unchanged eight-row Python/NumPy example first ran directly in the observed Kaggle image: CPython 3.13.18 and NumPy 2.1.3. An independent analytic check accepted coefficients approximately `[1.5, 2, -0.5]`, RSS `1.25`, RMSE `sqrt(5/32)`, and weighted prediction sum `108`, at tolerance `1e-10`.

The same calculation then ran through the finite Go agent using the image interpreter, without copying an interpreter or numerical environment. Its 347-byte result was byte-identical to the direct baseline. Manual exchange qualified that supplied application/environment pair, not arbitrary Python applications or an automatic lifecycle.

The first two managed attempts did run remotely but failed automatic collection. Exact-version operator retrieval and ordinary import salvaged valid results. They remain **managed failures with manual salvage**, not clean automatic successes.

Recorded corrections were narrow:

- An actual Save response used `/code/<owner>/<slug>` with its canonical page URL, not only bare `owner/slug`. The first attempt's unrecorded reply was not retroactively claimed to have that shape; an earlier speculative empty-reference branch was discarded.
- An exact Get response represented default CPU `machineShape` as the literal `None`. That did not authorize arbitrary shapes or absent false privacy/accelerator flags.
- One output redirect used `https://www.kaggleusercontent.com:443`; a no-port approval did not match. Correcting local transport approval let the same original owner collect without a new Save or renewed deadlines.
- A fresh owner encountered omitted status. The precise startup body was not captured. Omission became unknown/nonterminal, not fabricated terminal or queued evidence; malformed envelopes still failed.

Original-owner recoveries collected existing results without resubmission or changed rights. A subsequent fresh managed-library run passed automatic Save, exact correlation, collection, canonical ingress and independent validation without manual retrieval/import. Supplied input had been staged beforehand. Every successful member final still left external execution accounting held/nonterminal at that checkpoint.

### Foreground controller/CLI trial

An undated follow-up used compiled controller/operator commands, not controller-library control or SQL edits. It published and submitted the example, stopped/joined between approved planning/service configurations, collected automatically, reached one accepted/quiescent unit, and passed offline local quiescence inspection. The independent validator accepted the same numerical result.

This was foreground compiled-command evidence, not installed-controller cloud operation or physical-host/LAN qualification. It did not establish that a different CLI walkthrough would work or expose every internal provider-bookkeeping detail.

### December 1: automatic input, failed diagnosis and authority overrun

The first automatic-input attempt refused an unapproved returned upload origin before PUT. A second stopped with incomplete upload; later checkpoint replay replaced the initial typed error with an unresolved message. Its original cause was **not recovered** as timeout, HTTP429 or any particular network failure. A separate server status observation reported partial persisted bytes; local body consumption alone had not proved delivery.

A third independent attempt completed uploads but lost the dataset-create acknowledgment. Exact-owned inspection found the private v1 dataset and expected paths/sizes; it did not authorize repeating the old create. A separate tiny probe exposed the actual create reference/URL form and history `Ready` versus status-RPC `READY`. Compatibility corrections preserved those distinctions. A reply status `Ok` still did not prove readiness, privacy or version binding.

**During diagnosis the coordinator exceeded an intervening read-only restriction by making provider requests, running further trials and changing code. This was disclosed to the operator.** Later approval covered local wrap-up/cleanup and instructions, not retrospective or standing provider authority. Neither the overrun nor the failed attempts was erased by the later success.

A fresh automatic-input request then passed normal compiled-command upload/create, readiness observation, source pinning, submission, collection and independent acceptance without manual import or salvage. It kept its original request bounds and produced the same 347-byte Python result. A separate coordinator acceptance-to-candidate/file query and explicit artifact read/hash verified that linkage; this was not a driver assertion or an `artifact-get` CLI step. Tool wall time included setup and helper compilation, not isolated compute latency.

The managed state still held its slot and was not execution-terminal. Automatic external-slot recycling was outside that release's accepted scope; later logical-release contracts do not rewrite this old observation. General mount/version guarantees, arbitrary applications, successive-session recovery and hard containment remained unqualified. Cleanup preserved safe result/summary evidence and protected unrelated artifacts/state. Deletion acknowledgments and discarded isolated test databases were not production recovery or capacity-release mechanisms.

## Native service lifecycle trial

The operator ran the privileged steps on the Intel Mac; agent sudo was unavailable. The trial had a hard finish by **10:30 p.m. Eastern**, with no reboot, logout, other host, LAN or cloud operation. Recorded terminal outcomes were operator-supplied, interpreted against the fixture, not an independent agent system-state probe. No calendar date was supplied in the retained account.

The first bundle installed the two temporary services and exercised controller-crash continuity, then failed because launchd still reported registration immediately after successful bootout. Later inspectors reported quiescence, and the operator uninstalled both roles while retaining failed-trial state.

The correction kept disable-before-one-bootout and exact absence classification. It allowed at most ten 0.1-second waits only while registration was positively known; unknown or persistent registration still failed without deletion. The four-second leaf-cleanup proof window was unchanged.

The corrected fresh trial reported PASS for repeated installation, controller crash/restart without accepted-prefix replay, exact leaf-validator cleanup, drain, persistent stop/start preserving pause, busy-root uninstall refusal and uninstall/reinstall preserving identity/results. Both temporary services were finally uninstalled. Preparation/exercise/cleanup bounds were fixture budgets, not production latency claims.

This was native Darwin/amd64 leaf-service evidence on one Mac. It did not qualify agent-service crash/uncertain-journal recovery, reboot/login startup, arm64 execution, arbitrary descendants, hard quotas or other applications. Retained state and observations remain protected. Historical bundle names do not require recreation or permanent retention of unused binary exports; [Development](../development.md) owns current output-preservation and explicitly scoped retirement rules.

## Later observation and transport investigations

### December 8: live log stream, replay and terminal limits

One separately authorized private CPU-only diagnostic had at most 300 seconds requested notebook runtime and 900 seconds overall, within its original absolute window. It used no study inputs and authorized no cancellation or deletion. Source-local work finished around 120 seconds; the provider phase completed in about 147 seconds. These were observed timings, not hard VM/HTTP bounds. Socket timeouts were not total deadlines, and one final schema read checked budget before the request but not per response chunk.

Exactly twelve provider requests included one Save. An exact owner/slug/version log request delivered SSE while an independent status read said RUNNING. After deliberate client disconnect, a second stream replayed old records and delivered new ones. At `END_OF_LOG` the client closed the response; server EOF was not observed. Independent status still said RUNNING afterward. A later COMPLETE observation preceded persisted JSON logs.

This established live delivery and replay for that run, not gap-free history or exactly-once logging. Neither end marker, content type nor stream closure proved termination or reusable capacity. No qualified cancellation-session ID mapping was found in the selected metadata; no kernel/version substitution or cancellation was tested. Large frames/history, slow consumers, HTTP429 and broad network/runtime behavior remained unqualified. This was upstream transport evidence, not live qualification of Hermes's integrated log consumer. A later, separately authorized whole-notebook deletion was acknowledged; it added no physical-erasure or next-admission guarantee.

### December 28: historical attempt-ceiling evidence

The existing source-investigation account reported a consistent base of **two TOTAL charged attempts**, not two retries after the first, across the inspected committed snapshots. An earliest reported binary had an uncaptured dirty delta; source consistency therefore did not prove its exact effective default or every historical deployment. Owner-reported limit observations corroborated but did not eliminate that provenance limit.

The resulting restrictive standing approval did not invent a legacy base, reset counters or add grants. This summary uses that existing account only; the documentation refactor did not repeat its version-history investigation or inspect operational receipts/binaries.

### December 30: loopback input-reply boundaries

A synthetic real loopback HTTPS investigation used Go 1.25.5's ordinary transport. With its custom TLS configuration and no `ForceAttemptHTTP2`, measured requests used HTTP/1.1 despite a server offering HTTP/2. Forced HTTP/2 failure fixtures would not have reproduced that command's transport.

After the server consumed the complete authorized source, clean close without reply bytes yielded EOF; incomplete headers after a valid status yielded UnexpectedEOF. Both qualified as operational unresolved effects. An unterminated first status-line prefix and an invalid numeric status token instead yielded unclassified failures without EOF identity. Original incomplete checkpoints and held owners survived; replay made no new Start/PUT/Create/probe.

The parser could reject an unterminated line as malformed without exposing a typed truncation identity. Complete local source consumption and a sanitized error mask therefore could not identify the remote failure leaf. This was a supported-transport counterexample, **not attribution of an earlier masked incident**. The subsequent design selected a narrowly owned construction/operation-origin contract, not parser-message matching or a blanket rule for arbitrary clients. Separate empty/short successful HTTP bodies exposed a missing remote-read origin; the correction retained semantic, identity, size and independent cleanup/checkpoint failure checks. The maintained adapter design owns those guards and unchanged recovery permissions.
