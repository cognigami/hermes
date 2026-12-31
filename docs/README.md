# Hermes documentation

## Choose a task

| I want to… | Read |
|---|---|
| Run the first Python calculation on one machine | [Getting Started](getting-started.md) |
| Install packages, provision credentials, or manage services | [Installation](installation.md) |
| Start, observe, drain, or recover work | [Operations](operations.md) |
| Configure managed Kaggle CPU sessions | [Kaggle](kaggle.md), after the common operator workflow |
| Look up commands, flags, configuration, requests, or responses | [Reference](reference.md) |
| Integrate an application, validator, or continuation adapter | [Application contracts](application-contracts.md) and the [Python example](../examples/python-study/README.md) |
| Build, test, or change Hermes | [Development](development.md) |
| Understand architecture and shared behavioral guarantees | [Design](design.md) |
| Understand Kaggle lifecycle and recovery contracts | [Kaggle adapter design](kaggle-adapter-design.md) |
| Understand why Hermes was selected | [Why Hermes?](why-hermes.md) |
| Check tested environments and evidence limits | [Project README](../README.md#capabilities-and-evidence) |
| Read significant Hermes decisions and trial observations | [Project history](archive/project-history.md) |

Use supported commands and application interfaces for integration. Controller-test overlays and embedded Hermes internals are not application qualification interfaces. A Linux finite worker does not require a Linux controller.

## Documentation ownership

Each subject has one complete normative home. Design owns shared architecture and contracts; the adapter design owns Kaggle-specific behavior. Reference owns command/configuration inputs and outputs; Application Contracts owns application-authored records and executable protocols. Installation, Operations, and Kaggle own their respective procedures. Development owns contributor workflows. The root README owns the concise tested-coverage table.

[Project instructions](../AGENTS.md) and [Coordination](COORDINATION.md) govern agent work. Keep temporary proposals, plans, and review notes in ignored `docs/design/`, not in a tracked engineering-status ledger. Required contracts and unique durable evidence belong in maintained guides or the selective archive. Source control owns ordinary change history.

Historical observations are not current operating instructions. Neither documentation nor passing checks grants operational authority.
