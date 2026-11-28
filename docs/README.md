# Hermes

Hermes is a standalone Go-implemented execution system for application-defined computations across native macOS LAN workers and finite Kaggle CPU sessions. Applications own their numerical runtimes, units, validation and phase decisions. Perry is the first intended consumer, not the owner of Hermes.

The first-release design covers one macOS coordinator, independently supervised agents, durable per-unit acceptance/recovery, automatic resource rescheduling and managed Kaggle staging/submission/collection. Applications submit fixed graphs and continue authorized phases automatically. Windows and GPU execution are outside the first release.

**Status:** connected execution, durable acceptance, leaf recovery, resource admission, native finite
exchange and local workflow continuation are implemented and reviewed within supplied-input scope.
Fixed-profile CPU planning, compact publication, notebook-source/HTTP components and explicit local
managed CPU integration and opt-in activation for one supplied-input session are implemented.
One operator-mediated synthetic Kaggle CPU computation ran through the Go agent/application;
ordinary finite import and native application validation accepted its result. Automatic managed-service
execution, Kaggle/Perry application support and physical-Mac qualification remain unproven.
An ordinary NumPy study also passes local native connected-agent execution and independent numerical
validation through the opt-in Python example check; this does not qualify Python on Kaggle.
No general process-tree or hard resource enforcement is claimed. Local development has resumed;
the Kaggle runner choice remains unresolved and further live execution is unreleased. See the task ledger for scope and
[the trial summary](distributed-execution-discovery.md#17-first-real-finite-synthetic-kaggle-computation--november-28)
for the demonstrated path and its limits.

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
