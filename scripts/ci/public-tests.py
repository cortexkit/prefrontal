#!/usr/bin/env python3
"""Select the public nextest lane and account for every completed test."""

import argparse
import json
import re
from pathlib import Path


HERE = Path(__file__).resolve().parent


def exclusions(path):
    result = set()
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if not line or line.startswith("#"):
            continue
        test_id, tab, reason = line.partition("\t")
        binary, sep, name = test_id.partition(" ")
        if not (tab and reason.strip() and sep and all(
            re.fullmatch(r"[\w:/.-]+", value) for value in (binary, name)
        )):
            raise ValueError(f"invalid exclusion at {path.name}:{number}")
        if test_id in result:
            raise ValueError(f"duplicate exclusion: {test_id}")
        result.add(test_id)
    return result


def test_filter(excluded, only):
    terms = []
    for test_id in sorted(excluded):
        binary, name = test_id.split(" ", 1)
        terms.append(f"(binary_id(={binary}) and test(={name}))")
    if not terms:
        return "none()" if only else "all()"
    joined = " or ".join(terms)
    return joined if only else f"not ({joined})"


def inventory(listing):
    eligible = set()
    for binary, suite in listing["rust-suites"].items():
        if binary != suite["binary-id"]:
            raise ValueError(f"mismatched nextest binary ID: {binary}")
        for name, case in suite.get("testcases", {}).items():
            if not case["ignored"] and case["filter-match"]["status"] == "matches":
                eligible.add(f"{binary} {name}")
    return eligible


def selection(eligible_list, public_list, excluded, baseline):
    eligible = inventory(eligible_list)
    public = inventory(public_list)
    missing = eligible - public
    if not public <= eligible or missing != excluded:
        raise ValueError(
            f"public filter differs from reviewed exclusions: unexpected additions: {sorted(public - eligible)}; "
            f"unexpected exclusions: {sorted(missing - excluded)}; missing exclusions: {sorted(excluded - missing)}"
        )
    if not public or len(public) < baseline:
        raise ValueError(f"public count {len(public)} is empty or below the reviewed baseline {baseline}")
    return public


def completed_ids(path):
    # libtest-json-plus names each success as a suite key, '$', and the full test name.
    completed = set()
    for line in path.read_text().splitlines():
        event = json.loads(line)
        if event["type"] != "test" or event["event"] == "started" or event["event"] == "ignored":
            continue
        if event["event"] != "ok" or "$" not in event["name"]:
            raise ValueError(f"nonpassing or malformed completion in {path.name}")
        name = event["name"]
        if name in completed:
            raise ValueError(f"duplicate nextest completion: {name}")
        completed.add(name)
    return completed


def verify_shards(expected, directory, partitions):
    reports = {f"public-partition-{n}": f"partition-{n}.jsonl" for n in range(1, partitions + 1)}
    artifacts = {path.name for path in directory.glob("public-partition-*")}
    if artifacts != reports.keys():
        raise ValueError(f"missing or unexpected partition: {sorted(artifacts ^ reports.keys())}")
    union = set()
    for artifact, name in reports.items():
        folder = directory / artifact
        if {path.name for path in folder.iterdir()} != {name}:
            raise ValueError(f"expected exactly one completion report in {artifact}: {name}")
        completed = completed_ids(folder / name)
        if not completed or union & completed:
            raise ValueError(f"empty partition or duplicate nextest completion across partitions: {name}")
        union.update(completed)
    if union != expected:
        raise ValueError(
            f"shards did not complete the public selection: missing {sorted(expected - union)}; "
            f"unexpected {sorted(union - expected)}"
        )
    return len(union)


def completion_names(listing, public):
    names = set()
    for test_id in public:
        binary, name = test_id.split(" ", 1)
        suite = listing["rust-suites"][binary]
        # Nextest prefixes libtest event names with package and target, not its
        # list-format binary ID (which omits the target for library suites).
        package = suite["package-name"]
        event_name = f"{package}::{suite['binary-name']}${name}"
        if event_name in names:
            raise ValueError(f"ambiguous nextest test event: {event_name}")
        names.add(event_name)
    return names


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    filter_command = commands.add_parser("filter")
    filter_command.add_argument("--only", action="store_true")
    commands.add_parser("exclusion-count")
    select = commands.add_parser("select")
    select.add_argument("eligible", type=Path)
    select.add_argument("public", type=Path)
    select.add_argument("receipt", type=Path)
    verify = commands.add_parser("verify")
    verify.add_argument("receipt", type=Path)
    verify.add_argument("reports", type=Path)
    verify.add_argument("--partitions", type=int, required=True)
    args = parser.parse_args()
    try:
        if args.command == "verify":
            expected = set(json.loads(args.receipt.read_text()))
            count = verify_shards(expected, args.reports, args.partitions)
            print(f"Public nextest tests completed: {count}")
            return
        excluded = exclusions(HERE / "public-test-exclusions.txt")
        if args.command == "filter":
            print(test_filter(excluded, args.only))
        elif args.command == "exclusion-count":
            print(len(excluded))
        else:
            baseline = int((HERE / "public-test-baseline.txt").read_text())
            if baseline < 1:
                raise ValueError("the public test baseline must be positive")
            eligible_list = json.loads(args.eligible.read_text())
            public_list = json.loads(args.public.read_text())
            public = selection(eligible_list, public_list, excluded, baseline)
            args.receipt.write_text(json.dumps(sorted(completion_names(public_list, public))))
            print(f"Eligible default nextest tests: {len(inventory(eligible_list))}")
            print(f"Selected public nextest tests: {len(public)} (baseline: {baseline})")
    except (KeyError, OSError, ValueError) as error:
        parser.exit(1, f"public nextest accounting: {error}\n")


if __name__ == "__main__":
    main()
