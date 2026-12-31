# Why Hermes?

A job can outgrow its memory allocation. Running it alone may succeed; retrying it beside the same ordinary jobs may fail again. A controller can restart while workers still have useful work to finish. A finite notebook can return results without ever joining a live worker pool.

Scheduling is only part of the job.

We needed a native macOS coordinator, without a Linux VM; host-wide resource admission, including exclusive retries; workers that retain issued work through controller outages; and independently durable, application-validated results. Connected machines and finite Kaggle sessions needed the same work and result identities, without pretending they offered the same controls. Restarting meant recovering small scheduling records, not reopening every large input.

## Dask

Dask offers dependency scheduling, distributed execution, and data locality. Those were useful capabilities, but not the missing contract.

Its [documented scheduler-failure behavior](https://distributed.dask.org/en/stable/resilience.html) did not recover scheduler state or records of ongoing computation. Worker retirement addressed data movement, not our application's completion boundary. Durable acceptance, resource-aware recovery, and finite-session exchange would still have needed another layer. We would have built much of Hermes beneath Dask.

## Apache Airflow

Airflow offered workflow scheduling, remote executors, and operational visibility. But its [deployment requirements](https://airflow.apache.org/docs/apache-airflow/stable/installation/prerequisites.html) limited supported production operation to Linux. macOS development support did not meet our requirement for a native Mac coordinator.

A Linux VM was not part of the deployment.

## Prefect

Prefect had a credible native-Mac path and could invoke application executables. It was not disqualified by an inability to run code outside Python.

Its [worker model](https://docs.prefect.io/v3/concepts/workers) put Python environments and flow definitions into the infrastructure we would maintain. Our review did not establish the host-wide admission, coordinator-independent execution, and disconnected finite-session behavior we needed without substantial integration. We chose not to build that execution layer around a Python-centered workflow platform.

## Dagu

Dagu came closest: a native binary, distributed workers, declarative workflows, and little deployment machinery. A bounded macOS trial of [v2.27.0](https://github.com/dagucloud/dagu/tree/v2.27.0) showed parallel execution and retained application processes through a brief coordinator restart.

The harder cases changed the decision. Separate normal and high-memory queues allowed jobs to overlap on the same machine; queue limits did not provide host-wide exclusive admission. In the tested configuration, a longer coordinator outage canceled issued work after its ownership timeout. Validation, first-valid result commitment, and reuse in our trial came from the application fixture, not Dagu's run artifacts.

A Kaggle adapter alone would have been reasonable glue. Adding another admission and execution-lifecycle layer meant maintaining the difficult part inside somebody else's model. Source or test reuse is a separate choice: the evaluated Dagu version carries GPL-3.0-or-later obligations. Optional reuse is not a Hermes dependency.

## The choice

Hermes owns execution, resource admission, recovery, and durable acceptance. Applications own calculations, validation, and phase decisions. That boundary lets an application change its work without bringing its numerical environment into the runner.

Building Hermes was not the cheap option. It made us responsible for the behavior we needed, including the failure paths. We accepted that work rather than split those responsibilities across two runners.

This records a selection decision, not a ranking or a claim about later releases. Dask, Airflow, and Prefect received documentary review; Dagu also received a bounded local trial. [Project history](archive/project-history.md) preserves significant observations and limits. The [design](design.md) defines current contracts; the [project README](../README.md#capabilities-and-evidence) states tested coverage.
