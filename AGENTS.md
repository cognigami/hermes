# Hermes project instructions

## Workflow and documentation

- Start with `docs/README.md`. Use `docs/getting-started.md` for the first foreground Python example, `docs/installation.md` for separately authorized installation/lifecycle work, `docs/operations.md` for common procedures, `docs/kaggle.md` for managed CPU sessions, and `docs/development.md` for contributor workflows.
- `docs/design.md` owns shared architecture and behavioral contracts; `docs/kaggle-adapter-design.md` owns Kaggle-specific contracts. `docs/reference.md` owns supported command/configuration inputs and outputs; `docs/application-contracts.md` owns public application records and executable interfaces. The root README owns concise tested coverage; the docs index owns navigation.
- Update the authoritative subject guide with the change. Keep temporary proposals, implementation plans and review notes in ignored `docs/design/`; no tracked engineering-status ledger is required. Required contracts and unique durable evidence must not live only in ignored notes. Source control owns ordinary change history. Keep significant Hermes design evolution and trial evidence selectively in `docs/archive/`; do not import another application's incident history.
- Before coordinating implementation or launching workers/reviewers, read `docs/COORDINATION.md`. Delegate substantial independent work with disjoint write scopes; retain context, decisions, interfaces and integration in the coordinator. Reviewers are read-only by default.
- Use documented workflows through provided development/VC tools. Optional reuse is not an adoption requirement; preserve licensing obligations if incorporating third-party code/tests.
- `dist/local` is the normal operator-configured command path. Coordinate canonical in-place replacement with the operational owner; do not move/copy it or `dist/checks` into retained/frozen binary copies or invent a parallel release process. Keep old issued scientific/agent artifact digests immutable; source tests/vet do not require replacing operational binaries.

## Authority and evidence

- The operator's current request controls authority. Plans, historical permissions, documentation approval and successful tests are not standing grants for deployment, provider requests, sibling-agent contact, research-data access or Kaggle submissions. A later read-only restriction overrides earlier execution permission. Never use a running study as a fixture.
- For operational work, establish the exact operation, host/account, application inputs, original requests and explicit approved resources/time limits. Do not invent assignment deadlines, long substitute horizons or watchdogs for control-only execution. Keep short test bounds in fixtures; preserve original bounded rights and independent scientific guards.
- Report the actual check and its limits. Local synthetic tests, compilation, source review, upstream transport diagnostics and installed/live qualification are different evidence. Raw receipt, logs and process completion are not scientific acceptance.
- Respect sandbox denials; report exact denied access without alternate-tool/path workarounds.

## Operational invariants

- Use normal authenticated operator commands, not SQL/manual state edits. Preserve original roots, identities, request IDs, frozen configuration, clocks, source pins, candidates, ACKs and recovery history. Never clear SQLite, extend old cutoffs, mint replacement IDs or replay Start/PUT/Create/Save to bypass unknown effects/capacity.
- For an authorized planned managed controller change, use `managed-preparation-handoff` before stopping; verify the same-root replacement remains closed before explicit resume. Follow `docs/kaggle.md#live-managed-preparation-drain-and-exact-owner-recovery`. Raw stop or zero new-generation operations is not old-operation drain proof.
- Read application `status` separately from `managed-status`. Acceptance/quiescence is not notebook termination. Execution-slot release uses only implemented exact-owned logical-terminal, clean-refusal or positively proven pre-submit policies; member/result reconciliation stays separate. Do not demand physical VM erasure or infer guaranteed next admission. Running-notebook refill is unsupported.
- Unknown/incomplete input effects remain unprobed. Only an original validated complete-upload/create-intent checkpoint permits existing exact-namespace read-only readiness recovery; retain a lost create ACK as false. Positive input identity without persisted readiness, or nil execution references in submitting/legacy-unresolved state, proves nothing. Follow the exact live/offline retirement proof gates; no generic uncertainty clearing.
- Overlap is accounted duplicate computation, not retirement. Preserve old owners/charges and original allowance; require the implemented demand or explicit terminal-finite consent path. First validated result wins. Cancel only redundant work, never a shared notebook with needed members. Human cancellation markers are advisory; never substitute kernel/version IDs for an unknown cancellation-session ID.

## Secrets, failures and preservation

- Credentials stay in protected files. Full signed URLs are credentials, including capability-bearing paths without query strings. Raw redirect captures stay coordinator-only; reviews/reports receive only safe origin/status/query-key projections, never paths/values or private staging checkpoints.
- Report safe operation/status, local progress and uncertainty. Source bytes consumed do not prove network delivery/commitment. Never unwrap URL-bearing causes for logging or infer timeout from a generic unresolved error.
- Preserve live/recoverable state, credentials, original binaries, historical service evidence, shared caches and unrelated files. Cleanup covers only explicitly authorized retired isolated resources after nonsecret evidence retention; it neither restores execution authority nor proves physical deletion/capacity. Never delete retained state to make recovery pass.
