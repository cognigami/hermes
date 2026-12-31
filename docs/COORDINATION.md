# Coordinating Hermes implementation

Guidance for coordinating changes to Hermes. [Project instructions](../AGENTS.md) and the operator's current request remain authoritative; a plan is not permission for deployment, cloud submissions, or application/data changes.

## 1. Delegate execution; retain context and decisions

The coordinator owns context, sequencing, interfaces, integration, review
assignments and decisions returned to the operator. Delegate as much substantial
independent implementation, investigation and review as can proceed while the
coordinator advances other work; keep trivial or tightly coupled tasks local.
Agree shared interfaces first and use exclusive write scopes or serialize changes.
The coordinator normally owns launches, shared contracts and authoritative docs;
delegation does not transfer responsibility for completion or correctness.

Keep temporary plans and status in ignored `docs/design/` notes or operator
coordination. Put durable behavior and decisions in the authoritative subject
guide. No tracked engineering-status ledger is required.

## 2. Pi launch and Herdr placement

The operator launches the coordinator in Herdr. Use the provided Herdr tool with
`HERDR_ENV=1`. Resolve the coordinator's own workspace from inherited caller
context, including `HERDR_WORKSPACE_ID` when available. If unresolved, use
`herdr pane current --current` and read `result.pane.workspace_id`; ask the
operator only if the target or required capability remains unavailable. Never
substitute the UI-focused workspace or another session's ID.

Every launched Pi agent, including reviewers and descendants, must receive the
literal option `--presets:preset eng`. Put its role in the assignment; the
coordinator normally owns launches. Create background **tabs in that resolved
workspace**, with the assigned repository as cwd and `--no-focus`, not splits.
Start Pi in the returned `result.root_pane.pane_id`. Convenience launchers are
acceptable only if they preserve the same workspace, tab, cwd and preset.

Consult installed `herdr --skill` and relevant `--help` when needed; never run
bare `herdr` for discovery or probe a mutating command by omitting arguments.
This guide grants no launch authority. Example CLI shapes:

```text
herdr tab create --workspace <own-workspace-id> --cwd <repository-root> --label <unique-task> --no-focus
herdr agent start <unique-task> --kind pi --pane <returned-root-pane-id> -- --presets:preset eng
herdr agent prompt <unique-task> "<self-contained assignment and coordinator Pi session ID>"
```

In tool calls, omit the executable and replace placeholders with actual values;
the tool does not expand shell variables. Authorized sibling-project assignments
also include that repository's local instructions.

Use Herdr for launch/placement and Pi session tools for assignments and reports. Find the live target with `session_list`, then use `session_send_message` with `report_back: true` when a response is needed, and `false` otherwise. Brief workers to send a completion report to the coordinator's session ID. Reports must distinguish completed work, failed checks, uncertainty and actual blockers.

Continue useful work after sending. If the next dependency is the reply and nothing independent remains, end the turn and resume when it arrives; do not sleep, poll or use Herdr wait commands as the normal coordination loop. For a blocked/stalled/timed-out launch or prompt, inspect the existing agent before resubmitting: timeout does not prove nondelivery. Do not answer approval dialogs, close unrelated tabs or stop the Herdr server for the operator.

## 3. Review purposes and triggers

| Review | Trigger | Focus | Not its job |
|---|---|---|---|
| Correctness | A meaningful completed slice will become a downstream dependency | Contract fidelity, state transitions, identity/durability, failures, concurrency, tests and integration assumptions | Redesigning Hermes or inventing generic defensive machinery |
| Engineering | Major work is integrated, or a cross-module change needs an architectural check | Simplicity, comprehensibility, ownership, unnecessary dependencies/abstractions and duplicated mechanisms | Requiring architecture for hypothetical needs or reviewing every small metadata edit |
| Application/domain | An integration changes an application's calculation/result boundary or claims compatibility | Application-owned identities, validation, initialization, dependency/freeze semantics and retained results | Giving infrastructure authority to change scientific rules or access data |

Correctness review should prevent defects compounding without becoming a panel for every edit. One fresh reviewer may cover a small assembled slice; reuse that reviewer for focused follow-up. Distinct review purposes do not require permanently running agents. Core infrastructure work does not need an application-domain review merely because a domain-specific application consumes it.

Reviewers are read-only by default, including no mutating lint commands. Supply the exact design/task, changed files, checks, result and execution restrictions. Prefer independent reasoning or an independently checked result over repeating a worker's claims. Findings must identify a concrete defect, consequence and minimum correction.

Evaluate recommendations as evidence, not new requirements. Fix confirmed defects and request focused re-review. Engineering review examines integrated code, not just isolated patches. Domain review belongs with the application owner when actually needed; no reviewer gains source-data access, remote execution or study authority by assignment.

## Cross-project contact

Ask the operator before contacting an agent in another project unless that communication is explicitly authorized. An integration task does not authorize directing another project's coordinators, inspecting running studies, or changing their jobs. Raise genuine cross-project dependencies without creating routine operator gates for local engineering decisions.

## 4. Assignment and integration minimum

Every task brief states:

- Objective, authoritative specification and expected result.
- Exact cwd and allowed write scope, or **read-only**.
- Established dependencies/interfaces and other agents' ownership.
- Execution/data authority, relevant checks and bounded effort.
- Required completion report, review role and genuine escalation conditions.

Workers, reviewers and integration use the provided build/lint/test/dependency and VC tools with the [supported workflows](development.md#build-lint-and-test). Documentation-only checks need not rebuild operational binaries.

The coordinator retains context and decisions by updating authoritative subject documentation alongside changes and including necessary decisions in subsequent briefs. Keep temporary progress in ignored notes or operator coordination, not a tracked status table. Preserve unit identities, first-valid acceptance, automatic recovery and unattended continuation through all handoffs. Resolve routine implementation choices directly; escalate only actual scope/contract changes, licensing choices with project consequences, unavailable required access or unresolved application semantics.

Do not silently turn tests into deployment authority. No production run is a smoke-test fixture. Another application's procedures are integration references, not permission to operate its machines, datasets, or Kaggle account.

## 5. Working plans and durable documentation

When a task needs a plan, keep it in ignored `docs/design/` and use the task-brief fields above: scope/exclusions, owners/dependencies, affected modules, acceptance/review checkpoints, blockers, and a coordinator start brief. Link authoritative guides instead of repeating contracts or evidence tables. A plan is working material, not a required tracked project document. Source control owns ordinary task history; the selective archive owns significant Hermes evolution and trial observations. Retiring a task note does not release an operational hold.

Revise a slice if a real prerequisite is unresolved. Do not stop unrelated useful work or request approval for every routine engineering decision. Before handing a slice to the next owner, integrate its contracts/docs and report what was actually verified.
