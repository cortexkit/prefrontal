#!/usr/bin/env python3
"""Write Cargo's target runner, preserving spaces in paths."""
import json
from pathlib import Path
import re
import sys


def write_config(script, target, output):
    script = Path(script).resolve(strict=True)
    if not script.is_file():
        raise ValueError(f"runner script is not a file: {script}")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", target):
        raise ValueError(f"invalid target triple: {target}")
    # Cargo cannot merge a string runner with an array runner. The repository's
    # .cargo/config.toml sets a string runner for macOS targets, so a path
    # without whitespace is written as a string (Cargo splits it on spaces, which
    # is safe here). Only a path containing whitespace needs the argument array,
    # whose quotes delimit TOML strings and are not part of either argument.
    if re.search(r"\s", str(script)):
        runner = json.dumps(["bash", str(script)])
    else:
        runner = json.dumps(f"bash {script}")
    Path(output).write_text(f"[target.{target}]\nrunner = {runner}\n")


if __name__ == "__main__":
    write_config(*sys.argv[1:])
