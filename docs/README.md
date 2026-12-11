# Hermes

Hermes is a standalone Go-implemented execution system for application-defined computations across native macOS LAN workers and finite Kaggle CPU sessions. Applications own their numerical runtimes, units, validation and phase decisions.

**Application integrators:** use the installed Hermes commands and
[supported application/operator interfaces](development.md#operator-start-status-stop-and-recovery).
Build instructions and internal controller tests are for Hermes development—not
application qualification. Do not embed Hermes internals or controller-test
overlays in an application's qualification harness. A Linux worker does not
require a Linux controller.

The first-release design covers one macOS coordinator, independently supervised agents, durable per-unit acceptance/recovery, automatic resource rescheduling and managed Kaggle staging/submission/collection. Applications submit fixed graphs and continue authorized phases automatically. Windows, GPU execution and live refill of running Kaggle notebooks are outside this release. Autonomous successive finite notebooks within standing approved limits are required.

**Status:** connected execution, durable acceptance, leaf recovery, resource admission, finite
exchange, local application continuation and explicit finite managed CPU planning are implemented
and reviewed. The normal compiled commands have completed automatic input upload, private dataset
creation, unchanged Python/NumPy execution on Kaggle, exact-version collection and independent
numerical acceptance. No manual download/import was needed. The path retains the Go finite agent
and uses image Python, deploying application code rather than an interpreter.

The bounded installed-service trial passes on this Intel Mac. Other Macs/LAN, arm64 execution,
reboot/login, agent crash, arbitrary applications and general hard containment remain
unqualified. Recovery fixes and standing successive-finite-session operation pass local synthetic
integration, scoped independent review and assembled checks. Demand-blocked recovery now supports accounted overlapping attempts, first-valid-result cancellation of redundant native work, and operator download/cancellation requests. Positive pre-submit-intent expiry recovery preserves input uncertainty and original history. Real-account successive turnover/overlap and direct Kaggle cancellation remain unqualified. Live notebook refill remains unsupported. Progress and scoped acceptance
are in the task ledger. Qualification remains supplied-synthetic, not permission to access study data or deploy. See [the current qualification boundaries](deployment.md)
and [historical automatic-input evidence](distributed-execution-discovery.md#23-automatic-input-normal-command-qualification--december-1).

Customer-job observability joins bounded native application stderr and scheduled exact-owned Kaggle
output to the protected controller log; this is best-effort progress, separate from validated results.
See [application logs](development.md#customer-job-logs-and-progress) for configuration and limits.
Future fixed-Kaggle batches support explicitly approved execution-clock omission while preserving
all originally bounded work and trusted per-candidate validator assignment context. Ordinary connected
native work now omits implicit framework execution expiry under its separate authenticated native
attestation and registered admission; normal operator drain and independent scientific guards remain.
These have local synthetic qualification only; see [native execution](development.md#future-native-assignment-lifetimes)
and [fixed-Kaggle clock forms](development.md#fixed-kaggle-execution-clock-forms).

## Start here

- **Human operators:** follow the ordered workflow and command/configuration reference in
  [development.md](development.md), then use [deployment.md](deployment.md) for separately
  authorized installation/lifecycle operations.
- **AI assistants:** read [AGENTS.md's operating instructions](../AGENTS.md#ai-operating-instructions),
  the same human workflow, and the current task authority before taking action. A plan or previous
  test is not execution permission.

## Working documents

| Document | Purpose |
|---|---|
| [Design](design.md) | Authoritative architecture and behavioral contracts |
| [Implementation plan](implementation-plan.md) | Ordered delivery slices, dependencies, task progress and coordinator start brief |
| [Coordination](COORDINATION.md) | Delegation, agent placement, review and integration workflow |
| [Operation and development](development.md) | Human workflow, command/configuration reference, build/lint/test and synthetic examples |
| [Deployment and qualification](deployment.md) | Darwin package/lifecycle instructions and native/Kaggle qualification boundaries |
| [Project instructions](../AGENTS.md) | Durable repository rules and documentation ownership |

## Background references

| Document | Purpose |
|---|---|
| [Distributed-execution discovery](distributed-execution-discovery.md) | Historical requirements exploration, platform trials, optional Dagu reuse assessment and design provenance |
| [WP05-D compute lessons](wp05d-distributed-compute-lessons.md) | Historical failure analysis informing the contracts |

Background observations are not current operating instructions or readiness claims. Implementation and deployment follow the operator's actual release; these documents do not authorize remote execution, research-data movement or Kaggle submissions.
