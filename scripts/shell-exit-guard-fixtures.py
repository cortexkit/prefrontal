"""Hermetic shell-handler probes; no deployment, Docker or gate work runs."""

import importlib.util
import re
import shlex
import subprocess
import sys
from pathlib import Path

root, scratch = map(Path, sys.argv[1:3])
spec = importlib.util.spec_from_file_location("exit_guard", root / "scripts/shell-exit-guard.py")
if spec is None or spec.loader is None:
    raise RuntimeError("could not load scripts/shell-exit-guard.py")
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)
baseline = sys.argv[4] if sys.argv[3:4] == ["--baseline-ref"] else None
shell_major = int(subprocess.check_output(["/bin/bash", "-c", 'printf %s "${BASH_VERSINFO[0]}"'], text=True))


def require(condition, message):
    if not condition:
        raise SystemExit(f"FAIL: {message}")


def handler(source, action):
    words = shlex.split(action)
    body = words[0] if len(words) == 1 else action
    name = body.split()[0]
    if not re.fullmatch(r"\w+", name):
        return ""
    match = re.search(r"^([ \t]*)" + name + r"\(\) \{\n.*?^\1\}", source, re.M | re.S)
    require(match is not None or not re.fullmatch(r"\w+", body), f"could not extract EXIT handler {name}")
    return match[0] if match else ""


def probe(source, action, operation):
    definition = handler(source, action)
    variables = set(re.findall(r"\$\{?([A-Za-z_]\w*)", definition + action))
    setup = "\n".join(f"{name}=''" for name in sorted(variables))
    # Only the EXIT handler is copied from the script. Neutralize its external
    # cleanup dependencies, and record that cleanup ran without touching a host.
    stubs = """
mark_cleanup() { printf 'cleaned\\n' >> "$PROBE_CLEANUP"; }
rm() { mark_cleanup; }
chmod() { :; }
python3() { mark_cleanup; }
stop_claim_gate() { :; }
stop_holder() { :; }
stop_background_sides() { :; }
join_background_sides_at_exit() { :; }
background_side_failed() { return 1; }
print_side_summary() { :; }
print_gate_summary() { :; }
release_gate_lock() { mark_cleanup; }
"""
    marker = scratch / "cleaned"
    marker.unlink(missing_ok=True)
    script = (
        "set -euo pipefail\n" + setup + "\n" + stubs + "\n" + definition + "\n"
        + f"PROBE_CLEANUP={shlex.quote(str(marker))}\n"
        + "installed=0; accepted=0; existed=0; gate_interrupted=0; CLEANUP_STAGE=0; IMAGE_BUILT=0\n"
        + "RUN_OUTPUT_DIRS=(); leftover_outputs=(); finished=0\n"
        + "MUTATION_OUTPUT=probe-output\n"
        + f"lane_tmpdir={shlex.quote(str(scratch))}\n"
        + "unset shell_exit_guard_unbound\n"
        + f"trap {action} EXIT\n" + operation + "\n"
    )
    result = subprocess.run(["/bin/bash", "-c", script], text=True, capture_output=True)
    require(marker.exists(), f"cleanup did not run: {action}: {result.stderr}")
    return result


failures = []
count = 0
files = 0
for path in guard.scripts(root):
    relative = path.relative_to(root).as_posix()
    if baseline:
        original = subprocess.run(["git", "show", f"{baseline}:{relative}"], cwd=root, text=True, capture_output=True)
        if original.returncode:
            continue
        source = original.stdout
    else:
        source = path.read_text()
    shell = guard.shell_source(source)
    if not guard.needs_guard(shell):
        continue
    files += 1
    for action in guard.exit_traps(shell):
        statuses = []
        cases = [
            ("scalar nounset", ': "$shell_exit_guard_unbound"', 1),
            ("unfinished zero", "exit 0", 1),
            ("explicit failure", "exit 23", 23),
            ("finished success", "finished=1; printf success; exit 0", 0),
        ]
        if shell_major == 3:
            cases.insert(1, ("empty array nounset", 'a=(); : "${a[@]}"', 1))
        for name, operation, expected in cases:
            result = probe(source, action, operation)
            count += 1
            statuses.append(f"{name}={result.returncode}")
            if name.endswith("nounset"):
                require("unbound variable" in result.stderr, f"{relative}: injection not reached: {result.stderr}")
            if result.returncode != expected:
                failures.append(f"{relative}: {name}: expected {expected}, got {result.returncode}")
            if name == "finished success":
                require(result.stdout == "success", f"{relative}: successful output changed: {result.stdout!r}")
        print(f"{relative} [{action}]: " + ", ".join(statuses))

# A floor catches a scan that silently stops finding scripts. It is the
# repository's current count of scripts with EXIT guards.
require(files >= 7, f"inventory unexpectedly small: {files} scripts")
print(f"handler probes: {count} checks across {files} scripts")
if failures:
    raise SystemExit("FAIL: fail-closed EXIT handlers\n" + "\n".join(failures))

result = subprocess.run([sys.executable, str(root / "scripts/shell-exit-guard.py")], text=True, capture_output=True)
require(result.returncode == 0 and "nounset/EXIT scripts checked" in result.stdout, f"repository guard check failed: {result.stdout} {result.stderr}")
print(result.stdout.strip())

fixture = scratch / "fixture"
(fixture / "script").mkdir(parents=True)
bad = fixture / "script/unguarded.sh"
for options in ("-u", "-eu", "-euo pipefail", "-e -u", "-o nounset"):
    bad.write_text(f"set {options}; trap 'true' EXIT; :\n")
    result = subprocess.run([sys.executable, str(root / "scripts/shell-exit-guard.py"), str(fixture)], text=True, capture_output=True)
    require(result.returncode == 1 and "script/unguarded.sh" in result.stderr, f"checker accepted {options}: {result.stdout} {result.stderr}")
bad.write_text("set -eu\ntrap -- 'true;\ntrue' INT EXIT\n")
result = subprocess.run([sys.executable, str(root / "scripts/shell-exit-guard.py"), str(fixture)], text=True, capture_output=True)
require(result.returncode == 1 and "script/unguarded.sh" in result.stderr, f"checker missed a multiline EXIT action: {result.stdout} {result.stderr}")
bad.write_text("# set -eu\n# trap true EXIT\ncat <<'SH'\nset -eu\ntrap true EXIT\nSH\n")
result = subprocess.run([sys.executable, str(root / "scripts/shell-exit-guard.py"), str(fixture)], text=True, capture_output=True)
require(result.returncode == 0, f"checker treated comments or a heredoc as shell: {result.stderr}")
bad.unlink()
# Shell outside the script folders is checked too; scanner fixtures are not.
for relative, expected in (("crates/tool/run.sh", 1), (".cargo/hook.sh", 1), ("crates/tool/tests/fixtures/input.sh", 0)):
    path = fixture / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("set -eu; trap 'true' EXIT; :\n")
    result = subprocess.run([sys.executable, str(root / "scripts/shell-exit-guard.py"), str(fixture)], text=True, capture_output=True)
    require(result.returncode == expected, f"checker scope wrong for {relative}: {result.stdout} {result.stderr}")
    path.unlink()
print("ok: hygiene check rejects 5 unguarded nounset forms and multiline traps; ignores comments and heredocs; covers crates and .cargo, skips fixtures")
print("shell EXIT guard fixtures passed")
