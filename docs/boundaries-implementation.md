# Boundary refactoring: implementation handoff

**Stopping point: A, all B slices and H source implementation are complete.** Source gates and
independent correctness/integrated engineering review are accepted. No further source slice is queued.
The operator explicitly deferred normal-output compilation/replacement: `dist/local` remains
untouched, and that build gate is not satisfied by source tests or fixture compilation.

Current contracts have one authoritative home in
[design §14](design.md#14-repository-and-implementation-boundaries), including
[inbound transport](design.md#inbound-http-transport),
[the shared client](design.md#shared-controller-client) and
[controller operations](design.md#controller-operation-boundaries). The
[development guide](development.md#repository-map) owns package placement, pinned source workflows
and the [test-only scenario bridge](development.md#http-test-scenarios). Completed sequencing,
implementation/review instructions and ordinary check history belong in source control, not a
continuing execution queue.

## Deferred normal-output gate

Only a separately approved safe operational handoff can permit the normal build to replace
`dist/local` command paths. Follow the existing owner's exact lifecycle and preservation procedure;
this source refactor grants no service stop/drain, deployment, provider execution, research-data
access, operational cleanup or artifact republication authority. Do not create retained/frozen
binary copies, refresh unrelated cross-target outputs or replace bytes behind old artifact digests
to bypass the hold.

Local supplied-synthetic tests and source compilation do not qualify installed/live images,
arbitrary applications, target hosts or scientific results. A future operational build/handoff
must report its own evidence and limits rather than reusing this source acceptance as permission.
