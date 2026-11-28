"""Independent stdlib validator for this one synthetic native-agent fixture."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import stat
import sys

HERE = Path(__file__).resolve().parent
TOLERANCE = 1e-10


def read_json(path):
    with Path(path).open("rb") as source:
        body = source.read((1 << 20) + 1)
    if len(body) > 1 << 20:
        raise ValueError("fixture metadata too large")
    return json.loads(body)


def validate(candidate, unit, root):
    csv_bytes = (HERE / "input.csv").read_bytes()
    csv_digest = hashlib.sha256(csv_bytes).hexdigest()
    spec = hashlib.sha256(("python-study-v1:" + csv_digest).encode()).hexdigest()
    if (type(unit.get("schema_version")) is not int or unit["schema_version"] != 1
            or unit["runtime"] != "python-study-v1" or unit["validator"] != "python-study-v1"
            or unit["operation"] != "least-squares-v1" or not isinstance(unit["unit_id"], str) or not unit["unit_id"]
            or unit["spec_digest"] != spec or len(unit["inputs"]) != 1
            or unit["inputs"][0]["digest"] != csv_digest
            or unit["inputs"][0]["size"] != len(csv_bytes)):
        raise ValueError("pinned unit does not identify the known CSV fixture")
    if (type(candidate.get("schema_version")) is not int or candidate["schema_version"] != 1
            or candidate["unit_id"] != unit["unit_id"] or candidate["spec_digest"] != spec
            or len(candidate["files"]) != 1
            or not isinstance(candidate["assignment_id"], str) or not candidate["assignment_id"]
            or not isinstance(candidate["attempt_id"], str) or not candidate["attempt_id"]
            or not isinstance(candidate["outcome"], str) or not candidate["outcome"]):
        raise ValueError("candidate unit/spec identity mismatch")
    file = candidate["files"][0]
    expected_name = hashlib.sha256(unit["unit_id"].encode()).hexdigest() + ".json"
    if file["path"] != expected_name:
        raise ValueError("unexpected fixture result path")
    path = Path(root) / expected_name
    if path.is_symlink() or not stat.S_ISREG(path.stat().st_mode):
        raise ValueError("result is not a regular fixture file")
    with path.open("rb") as source:
        body = source.read((1 << 20) + 1)
    if (len(body) > 1 << 20 or len(body) != file["artifact"]["size"]
            or hashlib.sha256(body).hexdigest() != file["artifact"]["digest"]):
        raise ValueError("result artifact digest/size mismatch")
    result = json.loads(body)
    if result["unit_id"] != unit["unit_id"] or result["spec_digest"] != spec:
        raise ValueError("result identity mismatch")
    study = result["study"]
    if (set(study) != {"rows", "coefficients", "residual_sum_squares", "rmse", "weighted_prediction_sum"}
            or set(study["coefficients"]) != {"intercept", "x1", "x2"}
            or type(study["rows"]) is not int):
        raise ValueError("malformed numeric study result")
    expected = [(study["coefficients"]["intercept"], 1.5),
                (study["coefficients"]["x1"], 2.0),
                (study["coefficients"]["x2"], -0.5),
                (study["residual_sum_squares"], 1.25),
                (study["rmse"], math.sqrt(5 / 32)),
                (study["weighted_prediction_sum"], 108.0)]
    for value, _target in expected:
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError("malformed/non-finite numeric result")
    # Independent analytic expected values: no NumPy solver or study import.
    return (candidate["outcome"] == "complete" and study["rows"] == 8
            and all(math.isclose(value, target, abs_tol=TOLERANCE, rel_tol=TOLERANCE)
                    for value, target in expected))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--root", required=True)
    parser.add_argument("--unit", required=True)
    args = parser.parse_args()
    valid = validate(read_json(args.manifest), read_json(args.unit), args.root)
    print(json.dumps({"schema_version": 1, "valid": valid,
                      "reason": "known synthetic regression matches" if valid
                      else "well-formed numeric result differs from known fixture"}))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Python study validator failed: {error}", file=sys.stderr)
        raise SystemExit(1)
