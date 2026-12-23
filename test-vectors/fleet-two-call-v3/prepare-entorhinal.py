#!/usr/bin/env python3
"""Prepare a disposable source copy without modifying the supplied snapshot checkout."""
import argparse
import hashlib
from pathlib import Path
import shutil

parser = argparse.ArgumentParser()
parser.add_argument("snapshot", type=Path)
args = parser.parse_args()
root = Path(__file__).resolve().parents[2]
dest = root / ".vector-scratch" / "entorhinal"
if dest.exists():
    raise SystemExit(f"refusing to overwrite existing source copy: {dest}")
dest.mkdir(parents=True)
for name in ("Cargo.toml", "Cargo.lock", "crates", ".cargo"):
    source = args.snapshot / name
    if source.is_dir():
        shutil.copytree(source, dest / name)
    elif source.is_file():
        shutil.copy2(source, dest / name)
path = dest / "crates/entorhinal-module/src/agent_reads.rs"
original = path.read_text()
print("source agent_reads.rs sha256:", hashlib.sha256(path.read_bytes()).hexdigest())
insert = original.rfind("\n}")
if insert < 0:
    raise SystemExit("agent_reads.rs has no test module closing brace")
snippet = (Path(__file__).parent / "entorhinal-export.rs.txt").read_text()
path.write_text(original[:insert] + "\n" + snippet + original[insert:])
print("prepared:", dest.relative_to(root))
