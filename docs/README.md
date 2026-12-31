# Hermes

Hermes executes application-defined computations across native macOS workers and finite Kaggle CPU sessions. A Go controller owns scheduling and durable acceptance; independent agents run application executables and retain results through controller outages. Applications own numerical runtimes, unit meaning, validation and phase decisions.

## Start here

| I want to… | Read |
|---|---|
| Start, observe, drain or recover work | [Operations](operations.md) |
| Configure managed Kaggle CPU sessions | [Kaggle](kaggle.md), after the common operator workflow |
| Integrate an application or continuation adapter | [Application contracts](application-contracts.md) and the [Python example](../examples/python-study/README.md) |
| Build, test or change Hermes | [Development](development.md) |
| Install services or assess target readiness | [Deployment and qualification](deployment.md) |
| Understand why we built rather than adopted | [Why Hermes?](why-hermes.md) |
| Understand architecture and behavioral guarantees | [Design](design.md) |
| Review proposed controller/client refactoring | [Boundary proposal](controller-boundaries-proposal.md) — not implemented |
| Review the separate inbound-HTTP extraction | [HTTP extraction design](controller-http-extraction-design.md) — conditional, not implemented |
| Coordinate proposed boundary refactoring | [Boundary implementation plan](boundaries-implementaion.md) — planning only |
| Pick up current work | [Implementation plan](implementation-plan.md) |

Use the installed commands and supported application interfaces for integration; controller-test overlays and embedded Hermes internals are not application qualification interfaces. A Linux finite worker does not require a Linux controller.

## Capability and qualification

Connected execution, per-unit validation/acceptance, resource admission, retained-result recovery, finite exchange and automatic application continuation are implemented. Managed Kaggle CPU execution includes automatic input staging, submission and exact-version collection; standing approval supports successive finite batches, not refill of a running notebook.

The bounded Intel-Mac service trial and supplied-synthetic Python/Kaggle example passed. Other hosts/LAN, arm64 execution, reboot/login, arbitrary applications, hard containment and real-account successive-session recovery remain outside those qualifications. See [deployment](deployment.md) for the precise evidence boundary. Windows/WSL execution and GPU execution are deferred; live notebook refill is unsupported.

Documentation and successful tests do not authorize deployment, account access, data movement or cloud execution.

## Documentation ownership

Each subject has one current home: design owns contracts; operations and Kaggle own command/configuration usage; application contracts own the integration reference; development owns contributor workflows; deployment owns lifecycle and qualification; the plan owns only proposed work and temporary progress.

- [Project instructions](../AGENTS.md): durable agent rules and safety constraints.
- [Coordination](COORDINATION.md): task delegation, placement, review and integration.
- [Distributed-execution discovery](distributed-execution-discovery.md): historical investigations, trials and design provenance.
- [WP05-D compute lessons](wp05d-distributed-compute-lessons.md): historical application failure analysis.

Historical observations are not current operating instructions. Ordinary change and test history belongs in source control, not in the index or task ledger.
