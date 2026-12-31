# Hermes

Hermes runs application-defined computations on native macOS workers and finite Kaggle CPU sessions. A Go controller schedules work and durably accepts independently validated results. Agents keep results through controller outages. Applications own the calculation, unit identities, validation, and continuation decisions.

Start with the [Python/NumPy Getting Started](docs/getting-started.md): one controller, one agent, and one calculation on one machine. The [documentation index](docs/README.md) routes other tasks.

- [Install Hermes](docs/installation.md)
- [Operate and recover work](docs/operations.md)
- [Configure Kaggle CPU sessions](docs/kaggle.md)
- [Look up commands and configuration](docs/reference.md)
- [Integrate an application](docs/application-contracts.md)
- [Build and test](docs/development.md)
- [Understand the architecture](docs/design.md) and [selection rationale](docs/why-hermes.md)

## Capabilities and evidence

Hermes supports connected execution, finite exchange, resource admission, retained-result recovery, independent per-unit acceptance, and automatic application continuation. Managed Kaggle execution adds input staging, exact-version submission and collection, and standing approval for successive finite batches. It does not refill a running notebook.

| Capability or environment | Evidence scope | Important limits |
|---|---|---|
| Native Intel macOS | Synthetic loopback mTLS/CLI and finite exchange; operator-reported bounded installed-service lifecycle trial | No other-host/LAN, reboot/login, actual agent-service crash, arbitrary-descendant, or hard-quota qualification |
| Darwin/arm64 | Cross-compilation and package inspection | No target execution or service trial |
| Linux worker | Cross-compilation and synthetic platform/parser checks; deployed finite agent in the scoped Kaggle trials below | No general Linux connected-worker/controller, persistent-service, or hard-containment qualification |
| Supplied Go and Python/NumPy Kaggle examples | Exact-version output and independent native acceptance; automatic-input Python trial used normal controller/operator commands without manual result import | Not arbitrary-application, universal attachment/version, or installed-controller cloud qualification |
| Standing turnover, recovery, omitted clocks, preparation handoff, diagnostics, logging, and archives | Local source/synthetic checks; upstream live-log transport observed separately | No real-account successive-session recovery/overlap or integrated live logging/archive qualification; no physical VM deletion or next-admission guarantee |
| Foreground Python Getting Started | Source-backed static command sequence | CLI walkthrough not executed; existing Python integration exercises controller/agent APIs, not that shell sequence. Native CLI exposes acceptance metadata, not accepted numerical-file retrieval. |

Windows/WSL and GPU execution are deferred. Observed memory and process exit do not establish hard resource enforcement or scientific acceptance. Earlier intermittent command-shutdown failures have no proven root cause; later passing checks do not diagnose them.

[Project history](docs/archive/project-history.md) preserves significant Hermes trials and their limits. Documentation and successful checks do not authorize installation, host/account access, data movement, or cloud execution.
