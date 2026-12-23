#!/usr/bin/env python3
"""Transport nextest JUnit and check that every selected test has a result."""
import base64
import json
from pathlib import Path
import sys
import xml.etree.ElementTree as ET

MARKER = "PREFRONTAL_E2E_JUNIT="
LIST_MARKER = "PREFRONTAL_E2E_LIST="


def report(path):
    root = ET.parse(path).getroot()
    cases = root.findall(".//testcase")
    if not cases:
        raise ValueError("empty e2e JUnit report")
    rows = []
    for case in cases:
        rows.append({"binary": case.get("classname"), "test": case.attrib["name"],
                     "seconds": float(case.attrib["time"]),
                     "passed": not any(case.find(tag) is not None for tag in ("failure", "error", "skipped"))})
    names = {(row["binary"], row["test"]) for row in rows}
    if len(names) != len(rows):
        raise ValueError("duplicate test results in e2e JUnit")
    path.with_suffix(".json").write_text(json.dumps(rows, indent=2) + "\n")
    print(f"e2e per-test timings: {path} ({len(rows)} tests, {sum(r['passed'] for r in rows)} passed)")
    for row in sorted(rows, key=lambda row: row["seconds"], reverse=True)[:20]:
        print(f"  {row['seconds']:9.3f}s {row['binary']}::{row['test']}")
    return rows


def main():
    mode, source = sys.argv[1:3]
    if mode == "emit":
        path = Path(source)
        report(path)
        print(MARKER + base64.b64encode(path.read_bytes()).decode("ascii"))
        print(LIST_MARKER + base64.b64encode(Path(sys.argv[3]).read_bytes()).decode("ascii"))
    elif mode == "collect":
        lines = Path(source).read_text(errors="replace").splitlines()
        blobs = [line[len(MARKER):] for line in lines if line.startswith(MARKER)]
        if len(blobs) != 1:
            raise ValueError(f"expected one complete JUnit artifact, got {len(blobs)}")
        path = Path(sys.argv[3])
        path.write_bytes(base64.b64decode(blobs[0], validate=True))
        lists = [line[len(LIST_MARKER):] for line in lines if line.startswith(LIST_MARKER)]
        if len(lists) != 1:
            raise ValueError("missing complete e2e selection manifest")
        listing = path.with_suffix(".list.json")
        listing.write_bytes(base64.b64decode(lists[0], validate=True))
        account(path, listing)
    elif mode == "account":
        account(Path(source), Path(sys.argv[3]))
    else:
        raise ValueError(f"unknown mode: {mode}")


def account(path, manifest):
    rows = report(path)
    listing = json.loads(manifest.read_text())
    selected = {(binary, name) for binary, suite in listing["rust-suites"].items()
                for name, test in suite["testcases"].items()
                if test["filter-match"]["status"] == "matches"}
    actual = {(row["binary"], row["test"]) for row in rows}
    if selected != actual:
        raise ValueError(f"e2e accounting mismatch: missing={selected - actual}, extra={actual - selected}")
    print(f"e2e accounting: {len(selected)} selected, every test accounted for")


if __name__ == "__main__":
    main()
