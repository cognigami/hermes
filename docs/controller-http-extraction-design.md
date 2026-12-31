# Inbound HTTP boundary

Inbound transport now lives in `internal/controllerhttp`, depending on the concrete controller
operations. Current architecture, constructor modes, authority/streaming ownership and failure-stage
contracts have one home in [design §14](design.md#inbound-http-transport). The
[development guide](development.md#http-test-scenarios) owns the test-only scenario bridge and
contributor workflows. The [implementation handoff](boundaries-implementation.md) owns the
operator's deferred normal-output build, not a second architecture or check-history ledger.

The package boundary enforces local reasoning: HTTP cannot reach private SQL/replay/storage or
original owner/source bindings. It does not create a second authority, backend framework, service,
router, protocol or execution policy, and no performance improvement is claimed. Domain models,
background observation, exact source bindings and the shared deadline-origin classifier stay with
the controller. TLS/server/service lifetime composition stays in the command.

The representative mixed wire/private-fault bridge and complete transitive fixture migration use
explicit per-invocation constructors, preserving original test/subprocess names without global
factories, production test hooks, database accessors or reverse imports. Source control retains the
original conditional design and its assessment; they are not another current contract or standing
operational authorization. Source checks do not qualify installed binaries or permit deployment,
provider execution or research-data access.
