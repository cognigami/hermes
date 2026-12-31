# Documentation review and refactoring proposal

**Status: proposal only.** This review changes no operating procedure, capability, qualification claim or execution authority. Implement the selected documentation work separately; do not treat this file as another current contract or operational handoff.

## Recommendation

Keep the existing separation of audiences, but adopt standard entry points: a useful root README, short Getting Started and dedicated Installation guide. Many recent changes **have** reached the existing guides: native clock omission, full-ledger admission, managed handoff, retained-spool recovery, collection scheduling, terminal/failure/memory views, standing interrupted retry, archive retrieval and controller HTTP/client boundaries.

The problem is not wholesale neglect. It is accumulated layers: current contracts mixed with original proposals, repeated release/handoff narratives, incomplete first-use references, and dense paragraphs that make important distinctions difficult to retrieve. Fix concrete contradictions and missing interfaces first; then reorganize without changing behavior.

Recommended scope:

1. Resolve status/retention contradictions and clarify the common workflow acceptance barrier.
2. Add a supported command/configuration reference, complete the application interface reference, and give procedural guides small, coherent synthetic examples that link to those references.
3. Extract the detailed Kaggle adapter design into **one** subsystem-design document linked from `design.md`; retain the adapter overview and shared contracts in design, and the existing operator/Kaggle guides.
4. Separate installation and Getting Started, put tested/not-tested coverage in the root README, retire tracked engineering-status/handoff documents and completed change designs, retain only Hermes-specific project history, and check links and examples.

Do not introduce a documentation site, generator framework, new evidence ledger or release process. The agreed project-history addendum below is a bounded Hermes retrospective, not another current specification or routine change ledger.

## Agreed decisions

### Current design and archived Hermes project history

`docs/design.md` will describe the current architecture and behavioral contracts, not design history. Remove superseded proposals, implementation narratives and explanations of how the design evolved from its current-contract sections. Keep known implementation gaps explicit rather than presenting aspirations as delivered behavior or weakening contracts to match defects; tested/not-tested capability coverage belongs in the root README, separate from the design.

Create a separate Hermes project-history addendum under **`docs/archive/`**, provisionally `docs/archive/project-history.md`, containing:

- the original design, to the extent it can be readily reconstructed from the existing documents;
- a concise list of significant design changes made along the way, with rationale where the existing material supports it.

Use the current checkout's Hermes design/proposal/discovery material; do not dig through source-control history to reconstruct an exact original or exhaustive chronology. Label the result as a partial retrospective reconstruction, distinguish supported facts from uncertain ordering or missing rationale, and do not invent dates or decisions. Retain or link detailed Hermes investigations only where they add significant evidence. This is the home for Hermes design evolution and significant project history, not a second normative design or an ongoing commit-by-commit changelog.

**Perry history is out of scope for this repository, including its archive.** Remove `docs/wp05d-distributed-compute-lessons.md` from the current checkout rather than archive or summarize its incident history here. For mixed material such as distributed-execution discovery, retain only Hermes-specific decisions, trials and evidence; omit Perry incident narratives, study chronology, operational receipts and historical sibling-document dependencies. State any necessary general Hermes requirement directly, without importing the originating application's history. This does not authorize editing sibling repositories or rewriting source-control history.

### Dedicated Kaggle adapter design

Create a Kaggle adapter design document, provisionally **`docs/kaggle-adapter-design.md`**, linked from `docs/design.md`. This is a subsystem-design split, not a separate category of non-design documentation or a new generic managed-execution framework.

- `design.md` retains the adapter's role, architectural relationships and shared execution/ownership/acceptance contracts.
- The adapter design owns Kaggle-specific lifecycle, state transitions, provider interactions and recovery rules, linking to shared contracts rather than redefining them.
- `kaggle.md` remains the operator-facing configuration and procedures guide; the root README owns the concise tested/not-tested capability table.

### Current project docs, working designs and repetition

Keep maintained project guides in `docs/`; `design.md` and the Kaggle adapter design are project documents. Use tracked `docs/archive/` selectively for Hermes-only history and significant evidence. Add ignored `docs/design/` for working proposals, implementation designs and review notes, not required project knowledge. Ignoring a path does not untrack existing files or make it an archive.

Absorb enduring contracts from completed change designs into their subject guides, summarize significant Hermes decisions in project history, then retire the standalone change documents instead of moving every document into permanent storage. This applies to the controller-boundary proposal/extraction documents and handoff. Retiring their engineering-status prose does not lift any actual operator-owned build or lifecycle restriction; preserve operational coordination outside tracked project documentation. Do not preserve redirect stubs merely to keep completed change documents in the everyday reading path.

Each subject has one complete normative home. Other guides may repeat short reader-specific summaries and essential warnings; readers should not need to follow a link for every important distinction.

### Standard entry points, tested coverage and no tracked engineering status

- **Root `README.md`:** project overview, capabilities, entry links and a concise table of what has and has not been tested. Use capability/environment rows with explicit test scope and important limits; distinguish source/synthetic checks, compilation and actual target trials. Limited or unknown evidence must not become a blanket tested claim. No release narrative, gate counts or live activation status.
- **`docs/getting-started.md`:** a short single-machine, foreground walkthrough using the supplied **Python/NumPy study** in `examples/python-study`: start a controller and agent, submit the small calculation, observe execution and inspect its independently validated result. State Python/NumPy and Hermes setup prerequisites and the example's fixture-specific validation assumptions. No service installation, multiple hosts, live study or provider credentials in the first walkthrough. Link to continuation, recovery and Kaggle rather than reproduce every setup/backend procedure.
- **`docs/installation.md`:** installation prerequisites, supported package paths, credentials/service setup and lifecycle/uninstallation procedures. Getting Started links here where installation is needed; contributor builds remain in development. Preserve actual lifecycle and quiescence constraints when reorganizing these instructions.
- **Engineering status does not belong in the tracked repository.** Retire `docs/implementation-plan.md` and standalone status/handoff documents, including their active build/review/gate narratives. Do not move that status into README, project history, another tracked plan or agent instructions. Use operator coordination and local/ignored working notes as needed; removing prose does not release actual operational holds.

Split the useful content of `docs/deployment.md` into Installation, the README coverage table, existing operational procedures and selective Hermes trial evidence, then retire the mixed deployment guide. Update the docs index, `AGENTS.md` and coordination guidance so they no longer require a tracked status ledger. This requested refactoring proposal is temporary discussion material, not an exception permitting an ongoing engineering-status document; remove it when its selected work is integrated.

### Precise reference guide backed by small examples

Add **`docs/reference.md`**, organized by supported command and configuration object. It owns command syntax and flags; configuration field types, required/optional status, defaults, allowed values and bounds; units and path requirements; applicable execution modes; restart requirements and effects on already-issued work; operator request formats/replay semantics; and supported command response formats. For outputs, document field meanings, omission/null/unknown semantics, completeness/truncation and relevant compatibility distinctions, including values needed to construct subsequent requests. For example, `unit-status` documents `inspection_token`, the full outstanding `owners` set versus legacy representative `owner`, and candidate count/truncation fields (`internal/contracts/unit_ops.go:9-38`). Operations retains task interpretation and safe procedures. Document the actual supported command contract rather than infer missing defaults or permissions; output records do not make private controller APIs supported interfaces.

Getting Started is a small runnable native introduction; operations and Kaggle are task-oriented procedures with coherent examples, essential warnings and links to the precise reference. They do not maintain competing exhaustive parameter lists. `docs/application-contracts.md` remains the reference for the versioned records and executable/validator/adapter protocols application authors actually produce or consume, with complete examples and concise field tables. Do not duplicate that wire reference in the command/configuration guide.

Examples must distinguish reusable integration patterns from fixture-only IDs, data and validation assumptions. Keep the first walkthrough independent of Kaggle credentials or live studies; link continuation, recovery and managed execution rather than require them all upfront. Document supported external interfaces, not every internal Go type, private controller operation or library API. Start with a manually maintained scoped guide, not a new documentation generator or framework; maintain it alongside interface changes.

The other recommendations below remain proposals unless explicitly marked agreed.

## Review scope and evidence

Reviewed the root README and agent instructions, all 15 existing files in `docs/`, both example READMEs, and relevant command, contract, workflow, transport and configuration source. Historical documents were reviewed for status framing, navigation and preservation, not as instructions to repeat their experiments. Source comparisons concentrated on interfaces a reader must actually configure or implement.

The pre-proposal inventory is about **65,855 whitespace-delimited words in `docs/`**. `design.md` alone contains 24,082 words across 1,464 lines; discovery contains 16,707 words across 1,279 lines. Long single-line paragraphs make line counts understate reading cost. These measurements identify concentration, not a target word budget.

A lightweight static check found **no missing repository-relative Markdown destinations or heading anchors** among 195 in-repository relative links across the 19 existing Markdown files. Another 22 relative links lead outside Hermes to optional Perry references; those destinations were not opened or verified. The check handled inline links and GitHub-style heading slugs, not every possible Markdown construct or rendered-site behavior.

This was a source/document review only. No project tests, builds, installed commands, services, provider calls, credentials, retained operational roots or research data were used. No current binary activation or account qualification was established. Source citations below use pre-proposal line numbers and are review pointers, not permanent API identifiers.

## What should remain

- Preserve task-based navigation in `docs/README.md`; strengthen the root README with the project overview, capability showcase links and concise tested coverage.
- Keep operations, Kaggle configuration/recovery, application integration and development as distinct guides. Replace the mixed deployment guide with standard Installation and Getting Started documents plus the README coverage table.
- The distinction between acceptance, delivery, FINAL, quiescence and provider terminal state is valuable. Improve its presentation; do not erase it as repetition.
- Safety constraints around original identities, unknown effects, exact-owned recovery, resource/attempt accounting and protected capability URLs are substantive contracts.
- `Justfile`, the documented Go 1.25.5 pin, SQLite dependency and main package map agree with the inspected source. No broad command rename or obsolete-package-map problem was established.
- Significant Hermes observations, failed trials, limitations and provenance should survive selective history consolidation. Perry's WP05-D retrospective does not belong in this repository, even in the archive.
- Enduring contracts from completed controller-boundary work remain in the current guides; standalone change designs and completed handoffs can retire once their relevant content is absorbed.

## Findings and proposed corrections

Priorities are documentation priorities: **P1** risks a wrong operational/integration interpretation; **P2** materially obstructs understanding or setup; **P3** is maintenance/navigation cleanup. They are not claims of a live incident.

### P1 — Current versus proposed behavior is not consistently identified

**Evidence.** `docs/README.md:31-40` makes design the home of current contracts, and `design.md:1206-1311` describes implemented HTTP/client/operation seams. But `design.md:1-3` calls itself a first-release design and explicitly says it specifies intended behavior, “not implemented capabilities.” Sections 4 and 16 still direct implementers to select the SQLite driver/toolchain (`design.md:112,1420-1431`), although `go.mod:3,16` and `development.md:7,118` already pin them. The scheduler discusses GPU placement (`design.md:251-253`) while GPU execution is explicitly deferred later.

The discovery opening still calls design a proposal “for review” (`distributed-execution-discovery.md:5`), despite later implementation and qualification material. Deployment also mixes feature readiness at different checkpoints: `deployment.md:103-119` describes observation/collection changes as awaiting activation, while `:123-129` records a subsequent canonical native build for the assembled source. These may describe different generations, but the reader must reconstruct that distinction.

**Consequence.** Readers cannot reliably tell whether a paragraph is a requirement, current source behavior, an installed-image statement or a future capability. Blanket replacement with “implemented” would be equally misleading.

**Agreed direction.** Reframe design as the current architecture/behavioral contract, without design history. Replace completed selection instructions with settled decisions and source pointers; preserve the readily reconstructable original design and significant evolution in the separate `docs/archive/` addendum described above. Put tested/not-tested capability coverage in the root README. Keep engineering status and actual build/handoff coordination outside tracked documentation; do not replace the implementation plan with another tracked status home. Review maturity claims paragraph by paragraph; neither source review nor a passing build becomes live qualification. Historical openings should link to current subjects without rewriting what was known at each trial.

### P1 — Binary/evidence retention guidance conflicts

**Evidence.** `deployment.md:72` says historical packages/staged trials are immutable evidence snapshots and commands “Preserve them.” In contrast, `development.md:57-82` records approved removal of old package/trial/check exports, and `design.md:1385-1392` permits explicitly scoped retirement of unused outputs without retaining duplicate binaries. Discovery already clarifies that historical bundle paths do not impose ongoing binary retention (`distributed-execution-discovery.md:1064-1071`).

**Consequence.** A conscientious reader can infer either mandatory retention of removed exports or permission to overwrite historical evidence. Neither is the intended distinction.

**Proposal.** Keep development as the home of generated-output roles and approved cleanup boundaries. The new Installation guide should link there and distinguish:

- immutable **issued artifact identities** and live/recoverable dependencies, which remain protected;
- retained qualification observations/state, which must not be rewritten;
- unused local exports, removable only under explicit scoped approval.

Do not infer disuse from age, filenames or ignored status. Do not recreate deleted exports, delete state, or create frozen binary copies as part of this documentation refactor.

### P1 — Ordinary workflow continuation omits its common all-unit barrier

**Evidence.** `application-contracts.md:135-147` describes the ordinary designated-decision interface, then introduces “after every current-stage unit is accepted” in the reference/carry subsection. `examples/staged-workflow/README.md:7-12` likewise focuses on the decision file. However, `workflowSnapshotFor` counts **all** unaccepted stage units before constructing either adapter input (`internal/controller/workflow.go:205-217`).

**Consequence.** An integrator may expect an accepted stop/continue decision to invoke the adapter while another stage member is still unaccepted. The ordinary mode does not provide that early decision path.

**Proposal.** State the shared barrier before either mode: every current-stage unit needs canonical acceptance; then the adapter receives the designated decision and/or accepted references. Explain that execution quiescence is a separate boundary. Explicitly label the staged executable as a designated-decision example, not a reference/carry implementation. This corrects expectations without changing workflow behavior.

### P2 — Initial operator configuration still requires reading Go types

**Evidence.** The start sequence requires policy and submission files (`operations.md:21-45`) but does not show a complete first-use shape. Policy startup decodes a bare `ResourcePolicy` (`cmd/hermes-controller/main.go:97-105`), whereas `hermes resource-policy FILE` decodes a `PolicyRequest` (`cmd/hermes/unit_ops.go:80-99`). The two structures differ (`internal/contracts/resources.go:64-75,157-162`). Repair has an example, but validation retry has only a prose summary (`operations.md:105-143`); its exact fields and 0-or-1 grant bound are in `internal/contracts/unit_ops.go:83-99,128-134`.

**Agreed direction.** Put exact command/configuration/operator-request definitions in `docs/reference.md`, including paired bare startup-policy and revision-checked policy-update envelopes, the complete `validation-retry` shape and its separate validator-attempt meaning, and control/lost-spool request and replay rules. Keep a complete minimal submission in the application interface reference. Operations retains coherent task examples, observation/result meaning and essential recovery preconditions, linking to these references rather than duplicating exhaustive parameter tables.

Reuse supplied synthetic identities and actual parser rules. Mark non-runnable placeholders and illustrative budgets explicitly; do not invent production allowances. Separate setup, observation and authorized mutation instead of presenting them as one executable script.

### P2 — Kaggle configuration is detailed but not a complete configuration reference

**Evidence.** `kaggle.md:27-35` names `contracts.KaggleCPUProfile` without enumerating its nested object or exact supported target. The source requires `goarch:"amd64"`, `isa_baseline:"v1"`, revision, 4000 milliCPU and positive memory/spool (`internal/contracts/kaggle_cpu.go:13-21,58-66`). The service example explicitly omits required bootstrap (`kaggle.md:159-200`), leaving readers to assemble several distant sections. `cpuServiceRead` requires absolute service/CA/authorization paths (`cmd/hermes-controller/cpu_managed.go:118-124,154-155,189-199,283-294`), but the reference does not state that requirement together. Diagnostics refers to a producer flag without spelling it (`kaggle.md:321-327`); it is `finite-run --memory-diagnostics-version 1` (`cmd/hermes-agent/finite.go:50`).

**Agreed direction.** Put the complete planning/profile/service field reference in `docs/reference.md`, grouping defaults, required omissions, absolute paths, bounds and exact target restrictions beside their fields. Keep a coherent service skeleton and standing-templating example in `kaggle.md`, linked to that reference. Its compact mode-selection explanation should distinguish owner/request/standing, supplied/automatic input, recovery-only, bounded/omitted clocks and diagnostics without duplicating every field definition.

Keep secrets as placeholders and artifact values explicitly operator-supplied. An internally consistent synthetic example is not a valid live configuration or account approval. Preserve all exact-source, recovery-only and no-replay constraints.

### P2 — Application contracts explain meaning better than wire shape

**Evidence.** `application-contracts.md:18-47` describes core records and protocol sequencing, but has no complete unit/package/candidate/message transcript. The actual wire fields are in `internal/contracts/contracts.go:118-141,203-243,269-305`. Reference/carry is described in more detail than the baseline adapter envelope: settings “retain their meanings” (`application-contracts.md:149-152`) without a preceding complete ordinary adapter input/output reference. Those records are defined in `internal/contracts/workflow.go:77-92,190-207`.

**Agreed direction.** Complete the supported application interface reference in this guide, separate from the command/configuration reference, with:

- field tables for application-authored records and the assignment fields applications consume;
- one exact NDJSON ready/execute/result/published/finish exchange;
- candidate and validator-verdict examples, including trusted assignment context;
- ordinary adapter input, prescribed-stop output and successor output before reference/carry extensions;
- omission/null/empty-array rules, bounds and identity/digest guidance next to examples.

Keep Go declarations and validators as the executable source of truth, but do not require a Python/C++ author to infer the public interface from them. Explain that `Digest` is concrete Go JSON hashing, not cross-language canonical JSON. Do not expand supported integration into embedding internal controller APIs.

### P2 — Architecture, procedures and qualification repeatedly share the same paragraphs

**Evidence.** Detailed native clock rules appear in design §§7/11, operations and application contracts. Managed handoff appears in design §12, Kaggle, operations and deployment. Memory/retry material appears in design §§7/12, Kaggle, application contracts and deployment. The design's §12 spans roughly `design.md:592-1172`, including protocol origins, private checkpoints, operational commands, qualification narratives and provider details. The PUT error-origin material alone occupies a substantial block (`design.md:957-1068`), with related detail in Kaggle and deployment.

**Consequence.** The same change requires multiple narrative updates. Important invariants are buried in implementation/error-tree prose, and operators encounter design internals before they can choose the correct recovery path.

**Proposal.** Assign one full normative home per subject; other guides retain short audience-specific consequences and links. Extract the detailed Kaggle adapter design as agreed below. Within operator procedures use ordered steps and explicit preconditions, result meaning, replay behavior and failure/unknown outcomes. Preserve local warnings where misuse has a concrete consequence; do not remove every repeated safety sentence mechanically.

### P2 — Qualification and contributor guides contain expiring handoff detail

**Evidence.** `deployment.md:18-62` records package counts, output-hash counts, source-gate sequences, owner-reported activation and an outstanding diagnostic build. `development.md:57-82` describes a completed cleanup inventory; `:103-116,239-246` supplies unusually detailed regression-specific assertions. `implementation-plan.md:19-28` and `boundaries-implementation.md:3-6,18-29` separately preserve the boundary source stopping point and normal-output hold.

**Agreed direction.** Replace the mixed deployment guide with dedicated Installation instructions and a compact tested/not-tested capability table in the root README. Preserve evidence scope and uncertainty in that table; do not collapse synthetic, compile-only and actual target trials into a blanket “passed.” Significant Hermes trial observations may have a selective archive home, but current activation/build/review status and routine gate counts do not belong in project docs or history. Retire the implementation plan and separate handoffs rather than moving their current engineering status into another tracked file. Development retains reproducible workflows, output-role rules and important fixture conventions, not a timeless claim about which ignored files currently exist. Operational restrictions remain real even when their temporary coordination is no longer documented in the repo.

### P3 — Examples need clearer scope and an end-to-end entry point

**Evidence.** The Python README correctly limits qualification, but wrapper-specific IDs and the fixture validator's dependency on its sibling `input.csv` remain in source (`examples/python-study/agent_adapter.py:31-47`; `agent_validator.py:10-32`). The staged example describes approval but supplies no build/configuration walkthrough (`examples/staged-workflow/README.md:20-24`); the normal build covers `./cmd/...`, not that example (`Justfile:4-6`). The Python workflow requires `uv` (`Justfile:43-45`); the development introduction names Go/just, with `uv` only implicit in the later recipe description.

**Proposal.** Keep both examples small. State fixture-only IDs/dependencies and designated-decision limitations, link to the authoritative wire reference, and document the staged example's separate build/approval/registration path through the supported development workflow. Include `uv` as an optional prerequisite for the Python check and Darwin-specific integration limits. Do not imply that the local example is a complete Kaggle launcher, arbitrary application validator or reference/carry tutorial.

**Separate source follow-up, not a prose-only fix:** the Python README promises input/output cannot be the same file (`:71-75`), but `study.py:60-64` compares resolved pathnames. Distinct hard links can name the same file and pass that check. This is a static edge-case finding, not a reproduced failure. If that guarantee is retained, select a small source/test correction separately; do not silently certify it by rewriting documentation.

The staged example's “inherits no controller credentials” claim was checked through `runClaimedLeaf`: `internal/controller/claimed_leaf.go:19-28` replaces the environment with an allowlist and thread hints. No environment-inheritance defect was established.

### P3 — Historical framing/navigation and temporary boundary pages can be simpler

**Evidence.** Discovery's title/opening describe a Dask baseline, but the document now includes Dagu trials, Kaggle qualifications and December transport investigations. “Evaluate Dagu directly” and “tomorrow” survive in dated proposals (`distributed-execution-discovery.md:262-282`); §23 records slot recycling as unsupported at that checkpoint (`:1178-1183`), while standing logical turnover is now implemented; real-account successive-session turnover remains unqualified. Neither historical guide has a local contents map. The retrospective sometimes calls dated Perry behavior “current” (`wp05d-distributed-compute-lessons.md:95-106`).

Two boundary proposal/design files are already redirect-like summaries, while a third handoff and the main plan carry the remaining hold. The docs index still gives that completed refactor a dedicated start-here row (`docs/README.md:16-18`).

**Agreed direction.** Remove the WP05-D retrospective from the current checkout, not into `docs/archive/`. Condense Hermes-specific discovery and design evolution into project history; selectively retain detailed Hermes evidence under the archive only where useful. Preserve the dates, failed observations, limitations, licensing cautions and disclosed authorization overrun of retained Hermes trials; do not rewrite old trials to match current behavior. Do not carry Perry incident narratives or historical sibling links into the result, and do not fetch private originals to reconstruct them.

Absorb enduring contracts, then retire completed boundary change documents, the implementation plan and standalone handoffs rather than retaining them as day-to-day redirects or tracked status. Keep any actual build restriction with its operational owner outside tracked project docs; removing a handoff does not authorize replacement. Update inbound links and agent documentation-ownership instructions in the same slice. Required project knowledge must not be relegated to ignored storage.

## Proposed documentation ownership

Keep maintained subject guides in `docs/`, with standard Getting Started and Installation entry points. Use tracked `docs/archive/` selectively for Hermes-only project history and ignore `docs/design/` as a working-design area. The root README owns tested coverage; no tracked guide owns current engineering status. The requested review file is temporary proposal material.

| Home | Owns | Should link out rather than repeat |
|---|---|---|
| Root `README.md` | Project overview, capabilities, entry links and concise tested/not-tested capability/environment table | Qualification narratives; current activation/build status; gate counts; task history |
| `docs/README.md` | Audience/task routes to current guides | Duplicated capability table; release narratives; completed refactors |
| **Agreed** `docs/getting-started.md` | Short single-machine foreground Python-study showcase and first independently validated result | Service installation; multiple hosts; provider setup; every backend; general wire reference |
| **Agreed** `docs/installation.md` | Installation prerequisites, packages, credentials/service setup and lifecycle/uninstallation | Engineering handoffs; qualification narratives; duplicated contributor builds |
| **Agreed** `docs/reference.md` | Supported command syntax/flags, configuration parameters, mode/restart/issued-work effects, operator requests and command output fields/omission/unknown/truncation/compatibility semantics | Task interpretation/walkthroughs; application wire-protocol reference; private Go/controller APIs |
| `docs/design.md` | Current core architecture, common invariants, storage/ownership, scheduling, execution, acceptance, continuation, internal boundaries and Kaggle adapter overview/relationships | Design history; detailed Kaggle adapter design; command/config recipes; qualification history |
| **Agreed archive location; provisional filename** `docs/archive/project-history.md` | Partial reconstruction of Hermes's original design, significant subsequent changes and project history, using readily available existing material | Perry history; current contracts; duplicated investigation records; routine change history |
| **Agreed split; provisional filename** `docs/kaggle-adapter-design.md` | Kaggle adapter lifecycle, state transitions, provider interactions, detailed recovery and failure-origin rules | Shared core contracts; everyday command syntax; budgets/config examples; live qualification |
| `docs/operations.md` | Common/native task procedures, coherent examples, observation and bounded recovery | Exhaustive parameter definitions; application wire schemas; managed protocol internals |
| `docs/kaggle.md` | Managed setup/configuration examples, observation and recovery procedures | Exhaustive parameter definitions; full normative implementation contracts; trial narratives |
| `docs/application-contracts.md` | Versioned application records, executable/validator/adapter integration and examples | Controller internals, operational incident analysis |
| `docs/development.md` | Contributor setup, repository/test map, canonical workflows and output-role/preservation rules | Current live inventory and completed gate transcripts |
| **Retire** `docs/deployment.md` | Split installation into Installation, tested coverage into root README, and significant Hermes trial evidence selectively into the archive | No mixed replacement deployment/status narrative |
| **Retire** `docs/implementation-plan.md` and standalone status/handoff documents | No tracked replacement; preserve required contracts in current guides and operational coordination outside tracked docs | Engineering queues, blockers, build holds, review progress and gate/activation status |
| `docs/why-hermes.md` | Selection rationale | Renewed platform survey or mutable capability ranking |
| Selectively retained `docs/archive/` evidence | Significant Hermes investigations and observations not adequately captured by the project-history summary | Perry history; current operating instructions; blanket retention of completed task documents |
| Ignored `docs/design/` | Working proposals, implementation designs and review notes | Required contracts, unique durable project evidence or a substitute archive |
| `AGENTS.md`, `docs/COORDINATION.md` | Durable agent and coordination rules | Feature task progress |
| Example READMEs | Example-specific setup and limitations | Another general integration specification |

### Bound the Kaggle adapter design extraction

Move the Kaggle-specific portion of design §12, plus its Kaggle-specific retry/overlap/clock details from §§7/9/11, to the agreed adapter design document. Keep the adapter overview and architectural relationships, shared finite exchange, native lifetimes, first-valid acceptance and general ownership invariants in design. Shared managed-lifecycle mechanisms remain in design where they are not provider-specific. The adapter document should organize **existing** behavior around:

1. identities and independent state dimensions: managed owner, logical execution slot, member ownership, delivery and acceptance;
2. seal/stage/submit/observe/collect/close transitions, including ambiguous effects;
3. input checkpoints/readiness and immutable prepared-source binding;
4. collection progress, scheduling and exact terminal/refusal/pre-submit release;
5. retry/overlap branches and their separate proof/allowance requirements;
6. handoff/administration fences, diagnostics/log/archive boundaries and error-origin rules.

Use a state/evidence table to distinguish slot release, member release, attempt refund and acceptance. It must not imply a single linear state machine settles all four.

Move normative text, do not copy it. Link the adapter design from the architectural overview in `design.md` and link back to shared contracts from the adapter document. Keep old heavily linked headings as short navigation anchors when needed, and update links to point directly to the new home. Update `AGENTS.md` and the index in the same slice so the new ownership is explicit. Resolve mixed passages by separating the shared rule from its Kaggle-specific application, not by duplicating the common contracts.

## Implementation sequence

This is proposed sequencing, not permission to operate Hermes. Each slice should be reviewable independently and leave one authoritative home per subject.

### 1. Correct interpretation hazards

**Scope:** design/discovery maturity framing, retention wording, common workflow barrier, unambiguous evidence limits for the README coverage table, and the agreed Hermes project-history addendum under `docs/archive/`. Separate design history from current contracts without a source-control-history investigation; exclude Perry history and defer the broader contract extraction to slice 3.

**Acceptance:** `design.md` describes current contracts without design history; the addendum clearly labels its partial reconstruction and significant changes, with gaps left explicit. Current versus deferred behavior is explicit; no guidance demands recreation of removed exports; both adapter modes describe the actual all-unit barrier; source/synthetic/build/activation/target evidence remain distinct. Review against the cited source and existing preservation contracts.

### 2. Complete first-use references

**Scope:** short native foreground Python-study Getting Started showcase, dedicated Installation guide, new command/configuration/operator-request reference, complete application record/protocol/adapter reference, and coherent operations/Kaggle examples with prerequisites and limits. Move existing installation/lifecycle content rather than duplicate it; link procedural examples to their precise reference homes.

**Acceptance:** a reader can identify every required file, field and omission, including supported output fields needed for subsequent requests, without mining Go structs. Distinguish three checks: record/protocol validation with the real strict decoders/validators where possible; static review of the exact command sequence; and an actually executed isolated CLI walkthrough only if separately selected. Static sequence review must trace certificates, identities, artifact publication, policy, runtime/validator arguments and result inspection consistently across commands. The Python integration fixture is library/agent/mTLS evidence, not CLI-sequence evidence: it constructs the controller with `Open` and runs `agent.Run` (`internal/controller/python_study_integration_test.go`). If the new CLI walkthrough is not executed, report it as unexecuted; record validation and static review cannot establish its end-to-end success. Any selected execution uses supplied-synthetic inputs, fresh isolated roots/test credentials and owned processes, not live roots, installed services, provider access or shared normal-output replacement. File-backed loader checks likewise use isolated fixtures. Content/JSON syntax checks alone are not semantic validation. Any helper/test addition uses documented workflows and needs its own explicit scope; do not invent operational commands or create a tracked validation-status ledger.

### 3. Extract and simplify current contracts

**Dependency:** slices 1–2 establish meaning and reference ownership before moving text.

**Scope:** the agreed Kaggle adapter design extraction and architectural cross-links, local contents/navigation, redundant full-contract paragraphs, concise tested/not-tested table in the root README and contributor-guide cleanup. Preserve common design invariants and evidence distinctions without retaining engineering-status narratives.

**Acceptance:** every moved substantive rule has one named destination; original clock forms, pins, unknown-effect handling, refund/accounting and first-valid semantics are unchanged. Reader-facing links go directly to owners. Have one read-only reviewer check these cross-document invariants rather than assembling a panel for formatting.

### 4. Consolidate temporary material and check reader journeys

**Scope:** retire the implementation plan, mixed deployment guide, standalone status/handoff documents and completed change designs after redistributing enduring project content; add the ignored working-design directory; consolidate selective Hermes history; update the index, agent instructions and coordination rules. Remove the WP05-D retrospective and Perry-specific historical material from the current checkout, not into the archive or ignored storage.

**Acceptance:** no tracked current engineering-status ledger, source queue, build/review/activation narrative or standalone completed change designs; enduring Hermes contracts and significant evidence have an explicit home. Retained history is Hermes-specific, with no Perry incident chronology or required historical sibling-document links. Update links after retirement, rather than preserving references to removed documents. Instructions must no longer require a tracked implementation plan or status table. Adding the ignore rule must not silently untrack required project docs, and documentation retirement must not imply permission to lift operational holds. Remove this proposal after selected work is integrated rather than maintaining it as a parallel design or status ledger.

## Verification and completion criteria

Use proportional documentation validation, not a new deployment exercise:

- Recheck all in-repository Markdown links and heading anchors after moves/removals, including links in root instructions and example READMEs. Update links to retired change documents and the removed WP05-D retrospective; do not retain empty historical stubs solely for link compatibility. Remaining legitimate current integration references must be distinguished from out-of-scope sibling-project history and never presented as verified or required historical context.
- Compare command spelling, flag placement, defaults, mode restrictions and configuration tables to the actual CLI/parser source. Check supported response fields, unknown/omission semantics, completeness/truncation and compatibility distinctions against command output contracts; preserve exact request replay behavior.
- Validate complete synthetic JSON/protocol examples against current types and validators; label fragments as fragments. Report this as record/protocol validation, not an executed walkthrough. Do not insert secrets, real capability paths, private checkpoints or live account configuration.
- Statically review the Getting Started command sequence, tracing certificates, identities, artifact publication, policy, runtime/validator arguments and result inspection. Separately review the reading paths for contributor build/test, installation/first native setup, application/validator integration, managed standing setup/observation and exact-original recovery/planned controller handoff. These are static/documentation checks, not instructions to execute their mutations.
- Distinguish any separately selected, actually executed isolated CLI walkthrough from both static sequence review and record/protocol checks. Existing Python library/agent integration evidence does not exercise the proposed command sequence. If CLI execution is not selected or not completed, explicitly report that limit rather than claim end-to-end success; no live roots, services or provider access are implied.
- Check the README tested-coverage table against existing evidence, with explicit scope and limits; do not replace it with release or engineering-status narration. Preserve owner-reported versus independently checked evidence where relevant and do not invent historical causality. No new real-account/host/LAN/enforcement qualification is part of this change.
- Check that status, FINAL, acceptance, process exit, provider terminal, capacity release and attempt refund remain distinct. Neither logs nor advisory action markers may become authority.
- Do not run build/lint/test merely to approve prose or replace normal binaries. If an example/source correction is separately selected, run its documented source gates within the authorized development scope; source tests still do not qualify installed images.

Completion means readers can find the right procedure/reference, construct supported synthetic inputs, understand the actual evidence boundary, and identify the authoritative contract without reconciling several near-duplicates. It does **not** require a smaller file count, a target word count, a new site, or renewed operational access.
