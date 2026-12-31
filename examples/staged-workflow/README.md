# Designated-decision continuation example

An accepted `{"continue":false}` decision stops this synthetic workflow. An accepted `{"continue":true}` selects the successor graph already prescribed in immutable settings. The executable does not submit work or choose new scientific rules.

This is the **ordinary designated-decision** example. It does not implement reference/carry continuation, metadata-only decision omission, catalogue replacement, scientific unavailable results, or platform-session rollover. See [application contracts](../../docs/application-contracts.md#continuation-adapters) for the full interface and [reference/carry](../../docs/application-contracts.md#referencecarry-adapter-contract) for that separate mode.

## Inputs and acceptance barrier

**Every current-stage unit must have canonical acceptance before the controller invokes this adapter.** An accepted decision file alone does not permit early continuation while another member is unaccepted. This barrier does not prove execution quiescence; original owners/finalization remain separately accounted.

The executable consumes one `WorkflowAdapterInput` JSON object on stdin and emits one bounded `WorkflowAdapterOutput` on stdout. The controller stages the designated canonical accepted file as `decision_file` and immutable settings as `settings_file`, in a private working directory. Other accepted payloads are not automatically staged. Stderr is bounded operational logging.

The decision is application JSON with an explicit non-null boolean:

```json
{"continue":false}
```

Settings may be the empty object for that stop case:

```json
{}
```

The complete output is:

```json
{"schema_version":1,"stop_reason":"synthetic decision prescribed stop"}
```

For `continue:true`, settings must contain `next`, a complete `WorkflowNext`: the successor submission and the next stage's designated decision unit/path. The [complete successor example](../../docs/application-contracts.md#prescribed-stop-and-successor) shows that record. The settings envelope is `{"next": <that WorkflowNext>}`—a shape illustration, not literal JSON. A true decision without a valid next graph fails operationally; it is not a prescribed stop. Missing/null decision booleans, malformed files, and invalid records also fail operationally.

Settings own the successor's numerical meaning and immutable identities. Reuse accepted artifacts through successor unit inputs or package preparation. Do not include earlier completed units in the next graph or reconstruct a second scheduler around the adapter.

## Separate build, approval, and registration

This source is the Go package `./examples/staged-workflow`. The normal `just build` targets `./cmd/...` and **does not produce this executable**. A separate contributor build is required; the repository has no dedicated Justfile recipe for it. Agree its output path and build with the development owner rather than replacing an operational command or assuming a binary exists. See [development workflows](../../docs/development.md#build-lint-and-test).

After a separately authorized build:

1. Retain the executable's actual SHA256 and an absolute executable path. Protect the source executable and controller root against external mutation.
2. Configure controller-local approval for the contract, exact executable digest, literal absolute argv, timeout, metadata bound, and log bound. The controller verifies and runs a protected private copy. [Application/adapter configuration](../../docs/reference.md#application-and-validator-configuration) owns the exact approval shape; submissions cannot choose argv.
3. Publish immutable settings and initial graph inputs with `artifact-put`; retain the returned artifact records.
4. Register a workflow with the approved contract/digest, settings artifact, complete initial submission, and the initial designated decision unit/path. Keep request IDs stable on exact replay. Do not set `application_state` for this example.
5. Observe `workflow-status` and linked run status. The controller waits for the all-unit acceptance barrier, invokes the adapter, persists the exact output intent, and submits any authorized successor. It retries committed intent without rerunning the adapter when publication/submission is interrupted or capacity-blocked.

These steps describe the integration path, not permission to build, install, submit, or operate a study. [Workflow procedures](../../docs/operations.md#workflow-continuation) and [operator request fields](../../docs/reference.md#operator-requests) define the supported commands and replay rules.

The adapter is a pure leaf process. It inherits no controller credentials, launches no children, and performs no external effects. It receives staged files, not controller authority.

## Limits and controls

`max_submitted_units`, when configured, counts initial and successor graph units once. Original workflow creation time and stage links survive restart. There is no implicit elapsed-time deadline. Platform usage approval and session rollover remain separate from this decision example.

Workflow stop drains linked runs and stops continuation. Resume permits future continuation; it does not clear existing run drains. Neither a prescribed stop nor an adapter process exit establishes provider termination, acceptance of missing results, or released capacity.
