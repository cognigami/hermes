# Controller/client boundary proposal: implemented scope

The shared-client move and controller-local operation boundaries are implemented. Their current
contracts have one authoritative home in [design §14](design.md#14-repository-and-implementation-boundaries),
including [the client](design.md#shared-controller-client) and
[controller operations](design.md#controller-operation-boundaries). The
[development guide](development.md#repository-map) owns package/test placement and workflows.

This was an internal ownership refactor, not a protocol/schema/policy change, new service/store,
backend abstraction, graph engine or demonstrated performance improvement. SQL remains beside its
owning operations; first acceptance, original ownership/accounting and lifecycle contracts remain
unchanged. Commands intentionally retain some execution/ID and controller-response dependencies.

The separately selected [inbound HTTP boundary](controller-http-extraction-design.md) enforces
those operation seams with a complete test-only scenario migration. The
[implementation handoff](boundaries-implementation.md) records the source stopping point and
operator's `dist/local` build hold. Source tests and review do not qualify installed commands or
authorize deployment, provider execution or research-data access. Source control retains the original
proposal and ordinary implementation history.
