# Hermes

Hermes is a standalone Go-implemented execution system for application-defined computations across native macOS LAN workers and finite Kaggle CPU sessions. Applications own their numerical runtimes, units, validation and phase decisions. Perry is the first intended consumer, not the owner of Hermes.

The first-release design covers one macOS coordinator, independently supervised agents, durable per-unit acceptance/recovery, automatic resource rescheduling and managed Kaggle staging/submission/collection. Applications submit fixed graphs and continue authorized phases automatically. Windows and GPU execution are outside the first release.

**Status:** connected execution, durable acceptance, leaf recovery, resource admission, native finite
exchange and local workflow continuation are implemented and reviewed within supplied-input scope.
Fixed-profile CPU planning, compact publication, notebook-source/HTTP components and explicit local
managed CPU integration and opt-in fixed-owner or finite-preapproved-plan service entries are
implemented. Explicit planning callers and automatic input staging have local HTTPS/restart/fault
evidence; live automatic-staging readiness and mount semantics remain unqualified.
An ordinary NumPy study passes native local execution and real Kaggle finite execution. One
supplied-input session also passed automatic managed-library submission, exact-version correlation,
collection and independent numerical acceptance, including recovery with original source/execution.
The normal compiled controller/operator commands separately passed planning, service-only restart,
automatic acceptance, graceful stop and offline local-quiescence inspection.
The current Kaggle path retains the Go agent and uses Kaggle's own Python; it deploys a small
application code archive, not an interpreter installation. The bounded installed-service trial now
passes on this Intel Mac, including controller restart, stop/start and safe uninstall/reinstall.
Reboot/login startup, agent crash, other Macs/LAN and arbitrary application/Perry support remain
unqualified.
No general process-tree or hard resource enforcement is claimed. Qualification remains
supplied-input/synthetic; it does not authorize Perry or study-data access. See the task ledger for
current release scope, [the Python/managed trial summary](distributed-execution-discovery.md#18-ordinary-python-study-on-kaggle--november-29)
and [normal-command qualification](distributed-execution-discovery.md#19-normal-controller-and-operator-cli-qualification)
for demonstrated paths and limits.

## Working documents

| Document | Purpose |
|---|---|
| [Design](design.md) | Authoritative architecture and behavioral contracts |
| [Implementation plan](implementation-plan.md) | Ordered delivery slices, dependencies, task progress and coordinator start brief |
| [Coordination](COORDINATION.md) | Delegation, agent placement, review and integration workflow |
| [Local development](development.md) | Supported build/lint/test workflows, implemented executable contracts and synthetic fixtures |
| [Native deployment](deployment.md) | Darwin package/lifecycle instructions and explicit host-qualification limitations |
| [Project instructions](../AGENTS.md) | Durable repository rules and documentation ownership |

## Background references

| Document | Purpose |
|---|---|
| [Distributed-execution discovery](distributed-execution-discovery.md) | Historical requirements exploration, platform trials, optional Dagu reuse assessment and design provenance |
| [WP05-D compute lessons](wp05d-distributed-compute-lessons.md) | Historical failure analysis informing the contracts |

Background observations are not current operating instructions or readiness claims. Optional links into `../../perry/root/docs/` require a sibling Perry checkout. Implementation and deployment follow the operator's actual release; these documents do not authorize remote execution, research-data movement or Kaggle submissions.
