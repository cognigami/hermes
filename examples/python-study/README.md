# Python/NumPy regression example

The eight rows in `input.csv` fit `y = intercept + beta1*x1 + beta2*x2`. The known coefficients are `[1.5, 2, -0.5]`. `study.py` performs the calculation; optional Hermes wrappers execute and independently validate this one supplied fixture.

Use [Getting Started](../../docs/getting-started.md) for the single-machine foreground sequence. The [application reference](../../docs/application-contracts.md) defines the wire protocol; this page explains the example's identities and limits.

## Run the ordinary calculation

With Python and NumPy available, run from the repository root:

```sh
python examples/python-study/study.py --input examples/python-study/input.csv --output result.json
```

The output parent directory must exist. Use a fresh output path distinct from every input, including hard-link aliases. The current CLI checks resolved pathname equality; it does **not** detect distinct hard links to the same file. Do not rely on it to protect an aliased input.

`fit_regression(data)` accepts an ordered numeric N-by-3 table. `load_csv` requires exactly the header `x1,x2,y`. At least four finite numeric rows and a full-rank design are required. Wrong columns, missing values, NaN/infinity, and rank-deficient predictors fail rather than produce defaults. The CLI writes UTF-8 JSON only after calculation.

The ordinary study imports no Hermes code. It does not bootstrap an interpreter, install NumPy, choose a backend, or coordinate work.

## Native Hermes wrappers

`agent_adapter.py` loads verified inputs during preparation, emits `ready`, and runs one granted unit at a time. It closes a result and candidate manifest, waits for the agent's `published`, and finishes through the standard protocol. It does not create grants or submit work.

`agent_validator.py` uses only the Python standard library. It reads the **sibling `input.csv` beside its own source**, binds the pinned unit to that exact fixture, verifies result bytes/identity, and checks analytic expected values. It does not import the NumPy solver or accept arbitrary regression studies.

### Runtime, argv, and identities

The runtime and validator arguments below are templates, not literal paths. Replace `PYTHON` with an explicit absolute NumPy-environment interpreter and `REPO` with the absolute checkout path. Preserve an interpreter's venv symlink spelling; resolving it may discard the environment context.

| Binding | Exact value or argv |
|---|---|
| Runtime | `python-study-v1` |
| Validator | `python-study-v1` |
| Operation | `least-squares-v1` |
| Agent runtime argv | `["PYTHON", "-B", "REPO/examples/python-study/agent_adapter.py"]` |
| Controller validator argv | `["PYTHON", "-B", "REPO/examples/python-study/agent_validator.py"]` |

Hermes appends `--manifest PATH --output DIR` to the runtime, and `--manifest PATH --root DIR --unit PATH` to the validator. Do not omit the interpreter or `-B`, discover an ambient interpreter on the worker, or copy the executable away from its environment. Keep the validator's sibling CSV available. Approval/configuration is controller- and agent-local; see [application configuration](../../docs/reference.md#application-and-validator-configuration).

The native integration fixture uses these additional names. They are fixture choices, not universal requirements:

| Identity | Fixture value |
|---|---|
| Unit | `python-regression` |
| Submission request | `python-study-submit` |
| Run | `python-study-run` |
| Package | `python-study-package` |
| Resource profile | `synthetic-local` |
| Worker and physical host binding | `worker` |
| Agent session | `python-study-session` |

### Input publication and spec identity

1. Publish the exact supplied `input.csv` through `hermes artifact-put`, using operator authentication. Retain its returned `Artifact` object; the public CLI labels it `application/octet-stream`.
2. Use that object as the unit's sole input. The Go integration fixture declares `text/csv` instead; neither wrapper requires that media type. Do not replace the returned digest or size with illustrative values.
3. Compute `spec_digest` as SHA256 of the UTF-8 bytes of the literal string `python-study-v1:` followed by the input's lowercase digest, with **no newline**.
4. Build one unit with that spec, input, operation, runtime, and validator. Use consistent collection representations for immutable replays. Put its exact unit/spec reference in one package, then submit the bounded sealed graph with a stable request ID.

This recipe is fixture-specific. The wrapper rejects a different runtime, operation, input count, or spec recipe. The validator additionally requires the exact supplied CSV digest and byte size and the validator ID `python-study-v1`. The numerical function is reusable; these wrappers are not a general application contract.

### Result and independent expectations

The wrapper writes `SHA256(UTF8(unit_id)) + ".json"` under its private output directory; the candidate manifest adds `.manifest.json` to that filename. The payload is `{unit_id, spec_digest, study}`, where `study` contains:

| Field | Expected value for the supplied fixture |
|---|---|
| `rows` | `8` |
| `coefficients.intercept` | `1.5` |
| `coefficients.x1` | `2` |
| `coefficients.x2` | `-0.5` |
| `residual_sum_squares` | `1.25` |
| `rmse` | `sqrt(5/32)` |
| `weighted_prediction_sum` | `108` |

The observations equal `1.5 + 2*x1 - 0.5*x2 + x1*x2/4`. The interaction term is orthogonal to the three design columns, giving those independent expected values. `weighted_prediction_sum` is `sum((row_index+1)*prediction)`, a numerical check, not a cryptographic checksum. Absolute and relative tolerances are both `1e-10`; bit-identical floating-point output is not required.

The candidate declares outcome `complete`, the original unit/spec, and the original assignment ID as both assignment and attempt ID. It declares exactly one result file with its byte digest/size. A well-formed numerical mismatch returns `valid:false` and exits zero; malformed identity, files, or protocol fail operationally.

`published` proves agent-local durability, not receipt or acceptance. Inspect canonical acceptance through `status` and `unit-status`; read quiescence separately. [Getting Started](../../docs/getting-started.md) describes what the public commands expose and the result-retrieval boundary.

## What the local check covers

The supported contributor workflow is `just check-python-study`; see [development](../../docs/development.md#ordinary-python-study-example) for prerequisites. It uses `uv`, pinned NumPy, ordinary calculation/validator checks, and an opt-in native integration test. Its temporary interpreter environment remains alive until the Go child finishes.

The integration fixture exercises real loopback mTLS with controller `Open` and `agent.Run`. It requires the explicit `HERMES_TEST_PYTHON_STUDY_INTERPRETER` interpreter or skips. It is **not** execution of the foreground CLI walkthrough, installed-service or physical-host qualification, Kaggle/finite-runtime approval, or compatibility evidence for another application. See the [coverage table](../../README.md) for project-wide evidence limits.

## Adapt a real application

Keep the numerical function separate. Publish approved immutable inputs once, retain returned artifact identities, and expose independently useful atomic units. Runtime/profile/attempt changes are not new scientific work.

Choose real sealed-graph barriers—at most 1024 units per graph—and a deterministic application adapter for later stages. Both continuation modes wait for canonical acceptance of **every** current-stage unit, not only a decision file. Do not wrap an old resume coordinator as one large unit or recreate historical directory scans and manual phase forwarding.

Provide a domain validator, explicit dependency/runtime bindings, and compatible resource requirements. This fixture does not qualify arbitrary dependencies, memory-failure detection, or another validator's duration. The current validator process limit is five seconds; collection time is not validator runtime.

Use retained accepted/terminal metadata and pinned artifacts for continuation decisions. Read actual dependency payloads when calculation needs them, with normal immutable-boundary checks. Infrastructure failure must not manufacture a scientific unavailable result or stop independent eligible work. The application policy or explicit operator control decides study stop; [operations](../../docs/operations.md) owns recovery procedures.
