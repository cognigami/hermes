"""Optional native-agent fixture wrapper; the ordinary study stays independent."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

from study import fit_regression, load_csv


def send(kind, **fields):
    print(json.dumps({"schema_version": 1, "type": kind, **fields}), flush=True)


def run():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    assignment = manifest["assignment"]
    units = {unit["unit_id"]: unit for unit in manifest["units"]}
    if type(manifest["schema_version"]) is not int or manifest["schema_version"] != 1 or len(units) != len(manifest["units"]):
        raise ValueError("invalid package manifest")
    if [(unit["unit_id"], unit["spec_digest"]) for unit in manifest["units"]] != [
            (ref["unit_id"], ref["spec_digest"]) for ref in assignment["units"]]:
        raise ValueError("package does not match assignment")
    # Preparation loads each input once, before declaring ready. No grants are
    # manufactured here; scheduling, journaling and publication belong to agent.
    prepared = {}
    for unit in units.values():
        if (unit["runtime"] != "python-study-v1" or unit["operation"] != "least-squares-v1"
                or len(unit["inputs"]) != 1):
            raise ValueError("fixture requires one approved CSV input")
        artifact = unit["inputs"][0]
        digest = artifact["digest"]
        if len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
            raise ValueError("invalid CSV artifact identity")
        expected_spec = hashlib.sha256(("python-study-v1:" + digest).encode()).hexdigest()
        if unit["spec_digest"] != expected_spec:
            raise ValueError("unit spec does not bind the input CSV")
        if digest not in prepared:
            path = args.manifest.parent / "inputs" / digest
            body = path.read_bytes()
            if len(body) != artifact["size"] or hashlib.sha256(body).hexdigest() != digest:
                raise ValueError("CSV artifact mismatch")
            prepared[digest] = load_csv(path)
    pending, done = None, set()
    send("ready")
    while True:
        line = sys.stdin.readline(65537)
        if not line or len(line.encode("utf-8")) > 65536 or not line.endswith("\n"):
            raise ValueError("missing or oversized agent message")
        message = json.loads(line)
        if type(message.get("schema_version")) is not int or message["schema_version"] != 1:
            raise ValueError("invalid agent protocol version")
        kind, unit_id = message.get("type"), message.get("unit_id")
        if kind == "finish" and set(message) == {"schema_version", "type"}:
            if pending is not None:
                raise ValueError("finish before publication")
            send("finished")
            return
        if set(message) != {"schema_version", "type", "unit_id"}:
            raise ValueError("unexpected agent message fields")
        if kind == "published":
            if pending is None or unit_id != pending:
                raise ValueError("unexpected publication acknowledgment")
            done.add(pending)
            pending = None
        elif kind == "execute_unit":
            if pending is not None or unit_id in done or unit_id not in units:
                raise ValueError("unexpected or duplicate unit grant")
            unit = units[unit_id]
            result = {"unit_id": unit_id, "spec_digest": unit["spec_digest"],
                      "study": fit_regression(prepared[unit["inputs"][0]["digest"]])}
            body = (json.dumps(result, allow_nan=False, sort_keys=True) + "\n").encode("utf-8")
            name = hashlib.sha256(unit_id.encode()).hexdigest() + ".json"
            (args.output / name).write_bytes(body)
            candidate = {"schema_version": 1, "unit_id": unit_id,
                         "spec_digest": unit["spec_digest"],
                         "assignment_id": assignment["assignment_id"],
                         "attempt_id": assignment["assignment_id"], "outcome": "complete",
                         "files": [{"path": name, "artifact": {"digest": hashlib.sha256(body).hexdigest(),
                                    "size": len(body), "media_type": "application/json"}}]}
            candidate_name = name + ".manifest.json"
            (args.output / candidate_name).write_text(json.dumps(candidate), encoding="utf-8")
            pending = unit_id
            send("unit_result", unit_id=unit_id, manifest_path=candidate_name)
        else:
            raise ValueError("unexpected agent message")


if __name__ == "__main__":
    try:
        run()
    except Exception as error:
        print(f"Python study adapter failed: {error}", file=sys.stderr)
        raise SystemExit(1)
