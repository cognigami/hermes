"""A normal NumPy least-squares study, independent of any execution runner."""
import argparse
import csv
import json
from pathlib import Path

import numpy as np


def load_csv(path):
    """Read the explicit x1,x2,y synthetic data format; never fill missing data."""
    with Path(path).open(encoding="utf-8", newline="") as source:
        reader = csv.reader(source)
        if next(reader, None) != ["x1", "x2", "y"]:
            raise ValueError("CSV header must be x1,x2,y")
        rows = []
        for number, row in enumerate(reader, start=2):
            if len(row) != 3:
                raise ValueError(f"CSV row {number} must contain three numbers")
            try:
                rows.append([float(value) for value in row])
            except ValueError as error:
                raise ValueError(f"CSV row {number} is not numeric") from error
    return np.asarray(rows, dtype=np.float64)


def fit_regression(data):
    """Fit y = intercept + beta1*x1 + beta2*x2 to an ordered N-by-3 table."""
    table = np.asarray(data, dtype=np.float64)
    if table.ndim != 2 or table.shape[1] != 3 or table.shape[0] < 4:
        raise ValueError("study requires at least four rows and exactly three columns")
    if not np.isfinite(table).all():
        raise ValueError("study inputs must be finite")
    design = np.column_stack((np.ones(table.shape[0]), table[:, :2]))
    coefficients, _, rank, _ = np.linalg.lstsq(design, table[:, 2], rcond=None)
    if rank != 3:
        raise ValueError("study requires independent predictors and intercept")
    with np.errstate(over="raise", invalid="raise"):
        predicted = design @ coefficients
        residual = table[:, 2] - predicted
        squared_error = float(residual @ residual)
        checksum = float(np.arange(1, len(table) + 1) @ predicted)
    if not np.isfinite(coefficients).all() or not np.isfinite([squared_error, checksum]).all():
        raise ValueError("study produced a non-finite numerical result")
    return {
        "rows": len(table),
        "coefficients": dict(zip(("intercept", "x1", "x2"), coefficients.tolist())),
        "residual_sum_squares": squared_error,
        "rmse": float(np.sqrt(squared_error / len(table))),
        "weighted_prediction_sum": checksum,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        if args.input.resolve() == args.output.resolve():
            raise ValueError("input and output must be different files")
        result = fit_regression(load_csv(args.input))
        body = json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2) + "\n"
        args.output.write_text(body, encoding="utf-8")
    except (OSError, ValueError, FloatingPointError, np.linalg.LinAlgError) as error:
        parser.error(str(error))
    print(f"wrote regression result for {result['rows']} rows")


if __name__ == "__main__":
    main()
