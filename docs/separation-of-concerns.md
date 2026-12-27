# Separation of concerns: assessment and proposed improvements

This note captures a bounded source/documentation assessment and possible incremental
refactoring. It is not a comprehensive architecture audit, an implementation commitment
or a new behavioral contract. [Design](design.md) remains authoritative for architecture
and guarantees; [development](development.md) owns the current repository map and
contributor guidance.

## Assessment

Hermes has clear responsibility boundaries, but only partial code-level separation
between compute, graph/orchestration and API/tooling. It is a modular controller/worker
architecture, not three independently isolated layers.

| Concern | Existing boundary | Remaining overlap |
|---|---|---|
| Compute and machine operations | `internal/agent/` owns execution and local spooling; `internal/platform/` owns platform/process facilities; `internal/controller/kaggle/` contains provider transport and staging. | Managed-session lifecycle, resource accounting and execution authority also live in `internal/controller/`. |
| Graph and orchestration | The controller owns dependencies, readiness, acceptance and workflow progression. Applications own calculations and scientific branching. | There is no standalone graph core isolated from execution management and persistence. |
| API and tooling | The operator CLI is largely a replaceable API client. | HTTP handlers share `internal/controller/` with orchestration and SQL. The CLI reuses the client housed in `internal/agent/`. |

The main convergence point is `internal/controller/`: graph state, scheduling,
machine-resource authority, managed execution, persistence and HTTP exposure share
one package. Separate files help navigation, but do not enforce dependency boundaries
within that package.

This is not inherently a design defect. Ownership, reservations and acceptance can
require coordinated transactional changes. One durable authority is appropriate;
it does not require every concern to share one implementation package.

## Proposed improvements

Preserve the existing architecture and strengthen internal boundaries incrementally,
when relevant changes or demonstrated maintenance problems justify the work.

### 1. Separate HTTP transport from controller operations

The first candidate is a clearer boundary between authentication, request decoding,
response formatting and explicit controller operations. Transport handlers should
adapt requests to those operations rather than own scheduling or persistence rules.

The intended benefit is to make API changes less likely to disturb execution logic
and to let operation tests avoid HTTP setup. Operations must still enforce their
applicable authorization and invariant checks; moving handlers must not weaken them.
An extraction should preserve existing routes, contracts and transactional behavior.

### 2. Clarify graph versus execution responsibilities

Make dependency readiness and acceptance distinguishable from placement, reservations
and provider lifecycle inside the controller. Begin with clearer responsibilities and
call boundaries, rather than assuming a new package hierarchy or generic graph engine
is necessary.

Preserve transactions spanning these concerns where correctness requires them. Do not
split durable authority, duplicate state or weaken ownership and acceptance guarantees
to obtain a visually cleaner dependency diagram. Application-specific calculations and
phase selection must remain application-owned.

### 3. Give the shared API client a neutral home

The CLI's use of a client housed in `internal/agent/` is a small structural mismatch.
A neutral client package could better express reuse by agents and operator tooling.
Treat this as a modest dependency cleanup, not a reason to introduce another API model
or framework.

## When refactoring is worthwhile

Use concrete maintenance evidence rather than package size alone:

- Changes routinely touch unrelated concerns.
- Testing an operation requires excessive transport or provider setup.
- Invariants are difficult to locate or have acquired duplicated enforcement.
- Provider or API changes leak into otherwise unrelated graph behavior.

A useful extraction should reduce those costs while preserving existing correctness
coverage. Merely moving files is not sufficient evidence of improvement.

## Recommendation and limits

Hermes is reasonably structured. Targeted separation could meaningfully improve
maintainability, but this inspection does not establish a need for wholesale
restructuring. Do not introduce separate services, a second scheduler, a generic
backend framework or a second persistence authority for this purpose.

If proposals are implemented, update the authoritative design and development guides
with the resulting structure rather than treating this assessment as documentation of
implemented behavior. Concrete sequencing belongs in the implementation plan.
