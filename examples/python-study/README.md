# Ordinary Python study: local synthetic fixture

`study.py` is an ordinary Python/NumPy calculation, not a Hermes-aware study,
Kaggle backend or Perry application. NumPy is required; the study contains no
fallback, installer or interpreter bootstrap. Its optional native Hermes wrappers
and local integration check are described below.

Run the supported calculation, validator and native integration checks with
`just check-python-study`; [development.md](../../docs/development.md#ordinary-python-study-example)
owns that workflow. The check uses an isolated NumPy environment and keeps it
alive until the native Hermes test finishes.

To run the ordinary study directly from the repository root, with NumPy available:

```sh
python examples/python-study/study.py --input examples/python-study/input.csv --output result.json
```

`fit_regression(data)` also accepts an ordered numeric N-by-3 table directly,
so either notebook code or an application wrapper could call it. No Hermes
imports, worker protocol, runner choice or Go-agent requirement is involved.
Optional `agent_adapter.py` wraps the unchanged function for the existing native
connected-agent protocol. `agent_validator.py` independently checks the known
fixture using only the standard library, not the NumPy solver. A local Go
integration fixture exercises these wrappers over real loopback mTLS when
`HERMES_TEST_PYTHON_STUDY_INTERPRETER` supplies an explicit NumPy-environment
interpreter; otherwise it skips. The interpreter stays in place, including its
venv symlink spelling; no copying, discovery or environment construction occurs.
This is **not** a Kaggle launcher or backend selection, finite-runtime approval,
physical-host/service qualification, or Perry compatibility claim.

The eight synthetic observations fit `y = intercept + beta1*x1 + beta2*x2`.
They equal `1.5 + 2*x1 - 0.5*x2 + x1*x2/4`. The final interaction term is
orthogonal to all three design columns, giving independently known coefficients
`[1.5, 2, -0.5]`, residual sum of squares `1.25`, RMSE `sqrt(5/32)`, and
`sum((row_index+1)*prediction) = 108`. That last value is a numerical check,
not a cryptographic checksum. Tests use both absolute and relative tolerances
of `1e-10`; floating-point output is not required to be bit-identical.

## Adapting a real application without rebuilding its old coordinator

Keep the ordinary numerical function separate, as this example does. Do not wrap a whole legacy
resume driver as one Hermes unit: that preserves its historical scans, barriers and manual phase
forwarding rather than gaining per-result acceptance and independent recovery.

- Publish authorized immutable inputs/preparation once, retain their returned digest/size records,
  and expose independently useful atomic units with stable scientific identities. Runtime/profile
  and execution-attempt changes are not new scientific work.
- Submit bounded fixed graphs (currently at most 1024 units), using deterministic application
  continuation for later graphs. A larger study must choose real graph/barrier boundaries; do not
  blindly truncate it or construct one giant graph that exceeds the contract.
- Define the runtime binding, application-owned domain validator and explicit compatible resource
  requirements. This small example is qualified; arbitrary dependencies, real memory failure
  detection and another application's validator duration are not inferred from it. The current
  validator child limit is five seconds and operational attempts are bounded; a long collection
  phase is not evidence that the validator itself exceeds that limit.
- Routine producer/continuation lookups should consume retained accepted/terminal metadata and
  pinned decision artifacts. Do not reconstruct completed contexts, enumerate historical output
  trees or rehash accepted payloads just to decide what to schedule. Read actual dependency data
  when computation needs it, with ordinary immutable-boundary verification and storage admission.
- A failed notebook or unit is not a study stop. Keep independent eligible work progressing and
  distinguish recoverable operational waits from unit/dependency blockers. Only the application's
  declared policy or operator controls decide a study-level stop; never invent a scientific
  unavailable result from missing output or infrastructure failure.

[The design](../../docs/design.md) owns these scheduling/identity/acceptance contracts;
[the operating guide](../../docs/operations.md) owns supported commands and recovery procedures;
[application contracts](../../docs/application-contracts.md) describes the executable and validator interfaces.
Application integration must preserve those properties rather than reintroduce another scheduler.

Input must have exactly the CSV header `x1,x2,y`, at least four finite numeric
rows and a full-rank design. Missing values, wrong columns, NaN/infinity and
rank-deficient predictors fail rather than produce default results. The CLI
writes plain UTF-8 JSON to the explicit output file only after calculation;
its parent directory must exist. Input/output cannot be the same file.
