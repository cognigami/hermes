import hashlib
import json
import math
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import numpy as np

from study import fit_regression, load_csv
from agent_validator import validate

HERE = Path(__file__).resolve().parent
ATOL = RTOL = 1e-10


class StudyTests(unittest.TestCase):
    def assert_known_result(self, result):
        # Independent analytic fixture: noise = x1*x2/4 is orthogonal to
        # intercept, x1 and x2. Predictions are [-2,-3,0,-1,4,3,6,5].
        self.assertEqual(result["rows"], 8)
        self.assertEqual(set(result["coefficients"]), {"intercept", "x1", "x2"})
        np.testing.assert_allclose(
            [result["coefficients"][key] for key in ("intercept", "x1", "x2")],
            [1.5, 2.0, -0.5], atol=ATOL, rtol=RTOL,
        )
        for key, expected in {"residual_sum_squares": 1.25,
                              "rmse": math.sqrt(5 / 32),
                              "weighted_prediction_sum": 108.0}.items():
            self.assertTrue(math.isclose(result[key], expected, abs_tol=ATOL, rel_tol=RTOL), key)

    def test_known_numeric_result(self):
        data = load_csv(HERE / "input.csv")
        before = data.copy()
        self.assert_known_result(fit_regression(data))
        np.testing.assert_array_equal(data, before)

    def test_invalid_shapes_rank_and_nonfinite_values(self):
        for data in ([], [[1, 2]], np.zeros((3, 3)), np.zeros((4, 4)),
                     [[0, 0, 0], [1, 1, 1], [2, 2, 2], [3, 3, 3]]):
            with self.subTest(data=str(data)), self.assertRaises(ValueError):
                fit_regression(data)
        for value in (np.nan, np.inf, -np.inf):
            data = load_csv(HERE / "input.csv")
            data[0, 0] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                fit_regression(data)

    def test_cli_writes_plain_json(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "result.json"
            child = subprocess.run(
                [sys.executable, str(HERE / "study.py"), "--input", str(HERE / "input.csv"),
                 "--output", str(output)], capture_output=True, text=True, timeout=15,
            )
            self.assertEqual(child.returncode, 0, child.stderr)
            self.assertIn("8 rows", child.stdout)
            self.assert_known_result(json.loads(output.read_text(encoding="utf-8")))

    def test_bad_csv_cli_fails_without_creating_result(self):
        for body in ("wrong,columns,here\n1,2,3\n", "x1,x2,y\n1,2\n",
                     "x1,x2,y\none,2,3\n", "x1,x2,y\n0,0,nan\n1,0,1\n0,1,2\n1,1,3\n"):
            with self.subTest(body=body), tempfile.TemporaryDirectory() as directory:
                source, output = Path(directory) / "input.csv", Path(directory) / "result.json"
                source.write_text(body, encoding="utf-8")
                child = subprocess.run(
                    [sys.executable, str(HERE / "study.py"), "--input", str(source),
                     "--output", str(output)], capture_output=True, text=True, timeout=15,
                )
                self.assertNotEqual(child.returncode, 0)
                self.assertFalse(output.exists())


class ValidatorTests(unittest.TestCase):
    def fixture(self, directory, wrong=False):
        csv_bytes = (HERE / "input.csv").read_bytes()
        digest = hashlib.sha256(csv_bytes).hexdigest()
        spec = hashlib.sha256(("python-study-v1:" + digest).encode()).hexdigest()
        unit = {"schema_version": 1, "unit_id": "regression", "spec_digest": spec,
                "operation": "least-squares-v1", "runtime": "python-study-v1", "validator": "python-study-v1",
                "inputs": [{"digest": digest, "size": len(csv_bytes)}]}
        # No call to the solver under test: these are independent known values.
        result = {"unit_id": unit["unit_id"], "spec_digest": spec,
                  "study": {"rows": 8, "coefficients": {"intercept": 9.0 if wrong else 1.5,
                            "x1": 2.0, "x2": -0.5}, "residual_sum_squares": 1.25,
                            "rmse": math.sqrt(5 / 32), "weighted_prediction_sum": 108.0}}
        body = json.dumps(result).encode()
        name = hashlib.sha256(unit["unit_id"].encode()).hexdigest() + ".json"
        (Path(directory) / name).write_bytes(body)
        candidate = {"schema_version": 1, "unit_id": unit["unit_id"], "spec_digest": spec,
                     "assignment_id": "assignment", "attempt_id": "assignment", "outcome": "complete",
                     "files": [{"path": name, "artifact": {"digest": hashlib.sha256(body).hexdigest(),
                               "size": len(body), "media_type": "application/json"}}]}
        return candidate, unit

    def test_known_correct_and_well_formed_wrong_science(self):
        for wrong in (False, True):
            with self.subTest(wrong=wrong), tempfile.TemporaryDirectory() as directory:
                candidate, unit = self.fixture(directory, wrong)
                self.assertEqual(validate(candidate, unit, directory), not wrong)

    def test_identity_and_artifact_corruption_are_operational_failures(self):
        for corruption in ("unit", "artifact"):
            with self.subTest(corruption=corruption), tempfile.TemporaryDirectory() as directory:
                candidate, unit = self.fixture(directory)
                if corruption == "unit":
                    candidate["spec_digest"] = "0" * 64
                else:
                    candidate["files"][0]["artifact"]["digest"] = "0" * 64
                with self.assertRaises(ValueError):
                    validate(candidate, unit, directory)


if __name__ == "__main__":
    unittest.main()
