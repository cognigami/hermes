# First Python calculation

Fit eight supplied rows to `y = intercept + beta1*x1 + beta2*x2`. The known coefficients are `1.5`, `2`, and `-0.5`. NumPy computes the fit; a separate standard-library validator checks the result against analytic expectations.

This walkthrough uses one Darwin host, one foreground controller, and one foreground native agent. It uses only `examples/python-study/input.csv`, no services or providers. The wrappers validate this fixture, not arbitrary regression studies.

**Result-inspection limit:** supported commands expose canonical acceptance and quiescence, but cannot export the accepted native result manifest or payload. Use the sequence below to inspect that metadata. The numerical values shown are validator expectations, not fetched output.

## Prerequisites

Before running commands, obtain separate approval for this isolated local example and provision:

- Matching native Darwin `hermes`, `hermes-controller`, and `hermes-agent` executables at `dist/local/`. Follow [Development](development.md#build-lint-and-test) if approved binaries are unavailable; do not replace operational binaries for this walkthrough. See the [tested-coverage limits](../README.md#capabilities-and-evidence).
- A checkout containing the supplied Python example and an **absolute Python executable path** in a persistent environment with NumPy installed. Preserve a venv interpreter's symlink spelling; resolving it can lose the environment context. Keep `study.py`, both wrappers, and the validator's sibling `input.csv` available and unchanged.
- A fresh private example directory, separate from every live or recoverable root, and approval for the complete [synthetic startup policy](operations.md#resource-policy-example). Its `synthetic-host` is the physical host shared by controller and worker `synthetic-local`; the profile is also `synthetic-local`. The example budgets require actual approval and sufficient observed capacity. `allow_synthetic_backend` remains `false`: this is a native run with synthetic data, not simulated infrastructure.
- Externally provisioned test-PKI files as described in [Credentials and trust](installation.md#credentials-and-trust). Hermes has no certificate-generation command. The commands below expect `ca.pem`, `server-cert.pem`, `server-key.pem`, `operator-cert.pem`, `operator-key.pem`, `worker-cert.pem`, and `worker-key.pem` in a protected trust directory. The server certificate needs DNS SAN `localhost` and server authentication; client certificates need client authentication and exact CNs `operator` and `worker:synthetic-local`.

No CA or credential is supplied by this guide. Complete [foreground setup](installation.md#foreground-setup) before proceeding. Do not borrow credentials or roots from a running deployment.

## 1. Choose paths

Open three terminals: controller, agent, and operator. In **each**, set these same absolute paths, replacing the placeholders. `EXAMPLE` must name a new directory; `TRUST` names the already provisioned trust directory. Reserve the otherwise unused local port `8443` for this run.

```sh
REPO=/absolute/path/to/hermes
PYTHON=/absolute/path/to/numpy-environment/bin/python
EXAMPLE=/absolute/path/to/new-hermes-python-example
TRUST=/absolute/path/to/protected-test-pki
umask 077
```

In the operator terminal only, create the directory:

```sh
mkdir -m 700 "$EXAMPLE"
```

Save the **complete bare startup policy** from [Resource policy example](operations.md#resource-policy-example) as `$EXAMPLE/resource-policy.json`. Use its first JSON object, not the revision-update request. Do not change the host/worker/profile bindings or turn illustrative limits into unapproved grants.

The controller will create `$EXAMPLE/controller`; the agent will create `$EXAMPLE/agent`. Keep both roots after the run.

## 2. Start the controller

In the controller terminal:

```sh
"$REPO/dist/local/hermes-controller" \
  --root "$EXAMPLE/controller" --listen 127.0.0.1:8443 \
  --ca "$TRUST/ca.pem" --cert "$TRUST/server-cert.pem" --key "$TRUST/server-key.pem" \
  --workers synthetic-local --resource-policy "$EXAMPLE/resource-policy.json" \
  --runtime-id python-study-v1 --validator-id python-study-v1 --profile-id synthetic-local \
  --validator "$PYTHON" --validator-arg=-B \
  --validator-arg="$REPO/examples/python-study/agent_validator.py" \
  --max-artifact-bytes 1048576
```

Leave it in the foreground. If startup fails, resolve that failure before submitting anything. The validator argv is literal; Hermes adds its manifest/root/unit arguments. No workflow, finite-runtime, or Kaggle configuration is needed.

## 3. Start the agent

In the agent terminal:

```sh
"$REPO/dist/local/hermes-agent" \
  --root "$EXAMPLE/agent" --worker synthetic-local \
  --host-id synthetic-host --session python-study-session \
  --url https://localhost:8443 \
  --ca "$TRUST/ca.pem" --cert "$TRUST/worker-cert.pem" --key "$TRUST/worker-key.pem" \
  --runtime-id python-study-v1 --profile-id synthetic-local \
  --runtime "$PYTHON" --runtime-arg=-B \
  --runtime-arg="$REPO/examples/python-study/agent_adapter.py" \
  --max-artifact-bytes 1048576
```

Leave it in the foreground. Keep the interpreter and script path as separate argv elements. Do not add a synthetic-backend flag or launch another agent for this physical host.

## 4. Publish the supplied input and submit

In the operator terminal, define a shell convenience function. It places all TLS flags **before** the command:

```sh
hermes() {
  "$REPO/dist/local/hermes" --url https://localhost:8443 \
    --ca "$TRUST/ca.pem" --cert "$TRUST/operator-cert.pem" --key "$TRUST/operator-key.pem" "$@"
}

hermes artifact-put "$REPO/examples/python-study/input.csv" > "$EXAMPLE/input-artifact.json"
```

Proceed only after a successful exit. The saved response is the actual input `Artifact`: digest, byte size, and `media_type: "application/octet-stream"`. Retain it unchanged. The wrappers do not require `text/csv`.

Build the one-unit submission from that response. This local Python snippet only writes metadata; it does not run the calculation. It binds `spec_digest` to the UTF-8 bytes of `python-study-v1:` followed by the returned lowercase input digest, **without a newline**.

```sh
"$PYTHON" -B - "$EXAMPLE" <<'PY'
import hashlib
import json
from pathlib import Path
import sys

root = Path(sys.argv[1])
artifact = json.loads((root / "input-artifact.json").read_text(encoding="utf-8"))
spec = hashlib.sha256(("python-study-v1:" + artifact["digest"]).encode("utf-8")).hexdigest()
unit = {
    "schema_version": 1,
    "unit_id": "python-regression",
    "spec_digest": spec,
    "inputs": [artifact],
    "operation": "least-squares-v1",
    "runtime": "python-study-v1",
    "validator": "python-study-v1",
    "dependencies": [],
    "required_capabilities": [],
}
submission = {
    "schema_version": 1,
    "request_id": "python-study-submit",
    "run_id": "python-study-run",
    "units": [unit],
    "packages": [{
        "schema_version": 1,
        "package_id": "python-study-package",
        "units": [{"unit_id": unit["unit_id"], "spec_digest": spec}],
        "preparation": [],
    }],
}
with (root / "submission.json").open("x", encoding="utf-8") as output:
    json.dump(submission, output, indent=2)
    output.write("\n")
PY
```

If metadata creation succeeds, submit it:

```sh
hermes submit "$EXAMPLE/submission.json"
```

Submission acknowledgment is receipt, not acceptance. If the submit response is lost, retain and replay the **same file and request ID**; do not regenerate work with replacement identities. The complete [submission contract](application-contracts.md#submission-records) explains the records.

## 5. Observe acceptance and quiescence

In the operator terminal:

```sh
hermes status python-study-run
hermes unit-status python-study-run python-regression
```

Repeat these observations while work proceeds. For this one-unit run, look for `units: 1`, `accepted: 1`, and separately `quiescent: true` in run status. Unit status supplies the original spec, `accepted_candidate`, candidate validation state/attempts, and all outstanding `owners`. Read [response meanings](reference.md#command-responses) if work stalls; do not reset a root or mint new IDs to force progress.

`accepted_candidate` identifies the canonical independently validated candidate. Raw publication, logs, process completion, and quiescence do not establish acceptance.

### What the validator checks

These are **expected values for the supplied fixture**, not output retrieved by the commands above:

| Result field | Independent expectation |
|---|---|
| `rows` | `8` |
| `coefficients.intercept` | `1.5` |
| `coefficients.x1` | `2` |
| `coefficients.x2` | `-0.5` |
| `residual_sum_squares` | `1.25` |
| `rmse` | `sqrt(5/32)` |
| `weighted_prediction_sum` | `108` |

The validator reads its sibling CSV, verifies input/result identities and declared bytes, and checks the numerical values with absolute and relative tolerances of `1e-10`. It imports neither NumPy nor the solver. See the [fixture derivation and limits](../examples/python-study/README.md#result-and-independent-expectations).

### Native result retrieval is missing

`unit-status` returns a candidate digest and bounded validation summaries, **not** the accepted Candidate manifest, its `files`, or artifact references. No supported native CLI command exports that manifest or downloads its result bytes. Managed archive commands do not fill this gap. Do not read private SQLite/root layouts or invent an HTTP route to complete the walkthrough.

Full numerical payload inspection therefore stops here. A future supported interface would need a bounded canonical accepted-manifest export and retrieval that verifies each declared artifact's digest and size. This guide supplies no such command.

## 6. Stop only your foreground processes

After observing both acceptance and run quiescence, press **Ctrl-C in the agent terminal** and wait for that command to return. Then press **Ctrl-C in the controller terminal** and wait for it to return. These terminals own the two processes; do not discover or signal other processes.

With both stopped, use the operator terminal to inspect their retained roots:

```sh
"$REPO/dist/local/hermes-agent" check-quiescence --root "$EXAMPLE/agent"
"$REPO/dist/local/hermes-controller" check-quiescence --root "$EXAMPLE/controller"
```

Only a successful `state: "quiescent"` establishes each local stopped-root check. These checks do not retrieve results or authorize deletion. If work fails or you interrupt it early, retain both roots, trust files, input identity, submission, and observations; an exited parent does not prove its children stopped. Use [native drain and recovery](operations.md#drain-and-native-recovery), not a new root or replacement IDs.

## Next steps

- [Application integration](application-contracts.md): replace fixture wrappers with an application and independent validator.
- [Workflow continuation](operations.md#workflow-continuation): start later stages after all current-stage units have canonical acceptance.
- [Operations](operations.md): inspect scheduling, drain, and recover original work.
- [Kaggle](kaggle.md): separately approved managed CPU execution; not required for this example.
