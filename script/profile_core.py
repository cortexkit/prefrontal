"""On-demand core CPU reports. Uses only the Python standard library."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time

CORE = "ck-prefrontal"
HERE = Path(__file__).resolve().parent
WAIT = re.compile(r"(?:psynch_cvwait|psynch_mutexwait|ulock_wait|semaphore_(?:timed)?wait|"
                  r"mach_msg.*trap|mach_msg2_trap|kevent|epoll_wait|futex|"
                  r"pthread_cond_wait|__semwait_signal|__workq_kernreturn|wait4|nanosleep|"
                  r"^read$|^poll$|^select$|^\[waiting:)", re.I)
PREFRONTAL_CRATE = r"prefrontal_[a-z_]+|ck_prefrontal(?:_core)?"
PREFRONTAL_FRAME = re.compile(rf"^<?(?:{PREFRONTAL_CRATE})::")
PREFRONTAL_MODULE = re.compile(rf"\b({PREFRONTAL_CRATE})::([a-z_][a-z_0-9]*)::")
RUST = re.compile(r"\b_+(?:R[A-Za-z0-9_]+|ZN[A-Za-z0-9_$]+E)\b")


def run(args, **kwargs):
    return subprocess.run(args, text=True, capture_output=True, check=True,
                          timeout=kwargs.pop("timeout", 30), **kwargs).stdout


def find_core():
    """Prefer supervisor identity; older supervisors do not expose a PID."""
    try:
        status = json.loads(run(["ck", "module", "status", "prefrontal", "--json"]))
        module = status.get("module", status)
        for obj in (module, module.get("process", {})):
            if isinstance(obj, dict) and isinstance(obj.get("pid"), int) and obj["pid"] > 0:
                return obj["pid"], "supervisor"
    except (OSError, subprocess.SubprocessError, ValueError):
        pass
    # Match the executable, never a command-line substring or the first pgrep hit.
    rows = run(["ps", "-axo", "pid=,comm="]).splitlines()
    pids = [int(row.split(None, 1)[0]) for row in rows
            if len(row.split(None, 1)) == 2
            and Path(row.split(None, 1)[1]).name == CORE]
    if len(pids) != 1:
        raise RuntimeError(f"expected one {CORE} process, found {len(pids)}; cannot safely select a PID")
    return pids[0], "exact executable (supervisor did not expose PID)"


def demangle(text):
    symbols = sorted(set(RUST.findall(text)))
    if not symbols:
        return text
    rustfilt = shutil.which("rustfilt")
    if rustfilt:
        command = [rustfilt]
    else:
        # The helper compiles for the profiling host, not the remote build server.
        command = ["cargo", "run", "--quiet", "--locked", "--manifest-path",
                   str(HERE / "profile-core-demangle/Cargo.toml")]
    try:
        names = run(command, input="\n".join(symbols) + "\n", timeout=180).splitlines()
    except (OSError, subprocess.SubprocessError) as error:
        raise RuntimeError("Rust demangling failed: install rustfilt or Rust/Cargo for the tiny helper") from error
    if len(names) != len(symbols):
        raise RuntimeError("demangler returned an incomplete symbol list")
    mapping = dict(zip(symbols, names))
    return RUST.sub(lambda match: mapping[match.group()], text)


def symbol_name(frame):
    return re.split(r"\s+\(in |\s+\+ 0x|\s+\+ \d+|\s+\[0x", frame)[0].strip()


def parse_sample(raw):
    threads, current, stack = [], None, []
    graph = False
    for line in raw.splitlines():
        if line.strip() == "Call graph:":
            graph = True
            continue
        if not graph:
            continue
        if line.strip().startswith(("Binary Images:", "Total number")):
            break
        header = re.match(r"\s*(\d+) Thread_(\w+):?\s*(.*)", line)
        if header:
            current = {"id": header[2], "name": header[3] or "Thread_" + header[2],
                       "total_samples": int(header[1]), "nodes": []}
            threads.append(current)
            stack = []
            continue
        frame = re.match(r"[ +!|:]*?(\d+)\s+(.+)", line)
        if not frame or current is None:
            continue
        # Count-column depth is stable even where sample draws !, | or : branches.
        depth = frame.start(1)
        while stack and stack[-1][0] >= depth:
            stack.pop()
        nodes = current["nodes"]
        parent = stack[-1][1] if stack else None
        nodes.append({"count": int(frame[1]), "frame": frame[2], "parent": parent})
        stack.append((depth, len(nodes) - 1))
    if not threads:
        raise ValueError("no threads found in sample call graph")
    return threads


def parse_perf(raw):
    threads, current = {}, None
    # perf script -F comm,pid,tid,time,event,ip,sym,dso emits leaf-first callchains.
    for block in re.split(r"\n\s*\n", raw):
        lines = block.splitlines()
        if not lines:
            continue
        header = re.match(r"\s*(.*?)\s+(\d+)\s*/\s*(\d+)\s+\d+\.\d+:\s+", lines[0])
        if not header:
            continue
        tid = header[3]
        current = threads.setdefault(tid, {"id": tid, "name": header[1],
                                           "total_samples": 0, "nodes": []})
        current["total_samples"] += 1
        frames = []
        for line in lines[1:]:
            match = re.match(r"\s*[0-9a-f]+\s+(.+?)\s+\((.*)\)\s*$", line)
            if match:
                frames.append(match[1])
        if not frames:
            # Without a callchain the sampled IP/symbol still supplies a leaf.
            match = re.search(r":\s+\S+:?\s+[0-9a-f]+\s+(.+?)\s+\(.*\)", lines[0])
            frames = [match[1] if match else "[unknown sampled IP]"]
        parent = None
        for frame in reversed(frames):
            nodes = current["nodes"]
            nodes.append({"count": 1, "frame": frame, "parent": parent})
            parent = len(nodes) - 1
    if not threads:
        raise ValueError("no events found in perf script output")
    return list(threads.values())


def build_report(threads):
    symbols, modules, self_frames, reports = Counter(), Counter(), Counter(), []
    for thread in threads:
        nodes = thread["nodes"]
        children = Counter()
        for node in nodes:
            if node["parent"] is not None:
                children[node["parent"]] += node["count"]
        leaves = []
        inconsistent = False
        for index, node in enumerate(nodes):
            # Preserve a parent's own samples if its children do not cover it.
            count = node["count"] - children[index]
            inconsistent |= count < 0
            if count <= 0:
                continue
            path, cursor = [], index
            while cursor is not None:
                path.append(symbol_name(nodes[cursor]["frame"]))
                cursor = nodes[cursor]["parent"]
            leaves.append((count, path))
        leaf_samples = sum(count for count, _ in leaves)
        inconsistent |= leaf_samples != thread["total_samples"]
        running = sum(count for count, path in leaves if not WAIT.search(path[0]))
        reports.append({k: thread[k] for k in ("id", "name", "total_samples")})
        reports[-1].update(running_samples=running, waiting_samples=leaf_samples - running,
                           parse_inconsistent=inconsistent)
        if inconsistent:
            continue
        for count, path in leaves:
            if WAIT.search(path[0]):
                continue
            # Paths are leaf-first: charge a running stack once to its deepest
            # prefrontal-owned frame, including time in external callees. A
            # generic runtime wrapper mentioning a prefrontal type is not an owner.
            owner = next((name for name in path if PREFRONTAL_FRAME.search(name)), None)
            if owner is not None:
                self_frames[owner] += count
            # Inclusive samples count each symbol/subsystem at most once per path.
            symbols.update({name: count for name in set(path)})
            paths = set()
            for name in path:
                for match in PREFRONTAL_MODULE.finditer(name):
                    paths.add(f"{match[1]}::{match[2]}::*")
            modules.update({name: count for name in paths})
    reports.sort(key=lambda row: (-row["running_samples"], -row["total_samples"], row["id"]))
    rank = lambda counter, key: [{key: name, "inclusive_samples": count}
                                for name, count in sorted(counter.items(), key=lambda item: (-item[1], item[0]))]
    return {"threads": reports[:5], "thread_count": len(reports),
            "inconsistent_threads": [row["id"] for row in reports if row["parse_inconsistent"]],
            "top_symbols": rank(symbols, "symbol")[:10], "module_rollup": rank(modules, "module"),
            "self_frames": [{"symbol": name, "self_samples": count}
                            for name, count in sorted(self_frames.items(), key=lambda item: (-item[1], item[0]))]}


def binary_id(path, system):
    try:
        if system == "Darwin":
            text = run(["dwarfdump", "--uuid", str(path)])
            match = re.search(r"UUID: ([0-9A-Fa-f-]+)", text)
        else:
            text = run(["readelf", "-n", str(path)])
            match = re.search(r"Build ID: ([0-9a-fA-F]+)", text)
        return match[1].replace("-", "").lower() if match else None
    except (OSError, subprocess.SubprocessError):
        return None


def image_path(pid, system):
    if system == "Linux":
        text = os.readlink(f"/proc/{pid}/exe").removesuffix(" (deleted)")
    else:
        text = run(["ps", "-p", str(pid), "-o", "comm="]).strip()
    if not text or Path(text).name != CORE:
        raise RuntimeError("supervisor PID no longer identifies the core executable")
    return Path(text)


def source_for(image):
    supplied = os.environ.get("PROFILE_CORE_SYMBOL_SOURCE")
    if supplied:
        return Path(supplied)
    dwarf = Path(str(image) + ".dSYM") / "Contents/Resources/DWARF" / image.name
    debug = Path(str(image) + ".debug")
    return dwarf if dwarf.exists() else debug if debug.exists() else image


def identity_report(running_id, source, system):
    source_id = binary_id(source, system)
    state = "unverified" if not running_id or not source_id else "match" if running_id == source_id else "mismatch"
    return {"status": state, "kind": "Mach-O UUID" if system == "Darwin" else "ELF build-id",
            "running_id": running_id, "source_id": source_id, "symbol_source": str(source)}


def symbolicate_sample(raw, image, source, identity):
    if identity["status"] != "match":
        return raw
    load = re.search(r"^Load Address:\s+(0x[0-9a-f]+)", raw, re.M)
    arch = re.search(r"^Code Type:\s+(\w+)", raw, re.M)
    addresses = sorted(set(re.findall(r"\?\?\?.*?\(in " + re.escape(image.name) + r"\).*?\[(0x[0-9a-f]+)\]", raw)))
    if not load or not arch or not addresses:
        return raw
    try:
        resolved = run(["atos", "-o", str(source), "-arch", arch[1].lower(), "-l", load[1]],
                       input="\n".join(addresses) + "\n").splitlines()
        mapping = dict(zip(addresses, resolved))
        def replace(match):
            name = mapping.get(match[2], "???")
            return name if not name.startswith("0x") else match[0]
        return re.sub(r"(\?\?\?.*?\(in " + re.escape(image.name) + r"\).*?\[(0x[0-9a-f]+)\])", replace, raw)
    except (OSError, subprocess.SubprocessError):
        print("warning: atos unavailable; unresolved addresses remain in report", file=sys.stderr)
        return raw


def proc_stacks(pid, seconds):
    threads, raw = {}, []
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        tasks = Path(f"/proc/{pid}/task")
        for task in sorted(tasks.iterdir()):
            try:
                name = (task / "comm").read_text().strip()
                status = (task / "status").read_text()
                state = re.search(r"^State:\s+(\w)", status, re.M)[1]
            except (OSError, TypeError):
                continue
            try:
                stack = (task / "stack").read_text().strip()
            except OSError as error:
                stack = f"[kernel stack unreadable: {error.strerror}]"
            raw.append(f"task {task.name} {name} State: {state}\n{stack}\n")
            thread = threads.setdefault(task.name, {"id": task.name, "name": name,
                                                   "total_samples": 0, "nodes": []})
            thread["total_samples"] += 1
            parent = None
            frames = list(reversed(stack.splitlines()))
            frames.append(f"[{'running' if state == 'R' else 'waiting'}: State {state}]")
            for frame in frames:
                nodes = thread["nodes"]
                nodes.append({"count": 1, "frame": frame, "parent": parent})
                parent = len(nodes) - 1
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    if not threads:
        raise RuntimeError("no readable /proc thread states")
    return "\n".join(raw), list(threads.values())


def capture(pid, seconds, system, directory, image):
    if system == "Darwin":
        path = directory / "sample.txt"
        run(["/usr/bin/sample", str(pid), str(seconds), "-file", str(path)], timeout=seconds + 60)
        raw = path.read_text()
        match = re.search(r"<([0-9a-fA-F-]+)>\s+.*?/" + re.escape(image.name) + r"\s*$", raw, re.M)
        return raw, "macos-sample", match[1].replace("-", "").lower() if match else None
    running_id = binary_id(Path(f"/proc/{pid}/exe"), system)
    if shutil.which("perf"):
        path = directory / "perf.data"
        try:
            run(["perf", "record", "-g", "-p", str(pid), "-o", str(path), "--", "sleep", str(seconds)], timeout=seconds + 30)
            raw = run(["perf", "script", "--demangle", "-i", str(path), "-F", "comm,pid,tid,time,event,ip,sym,dso"])
            return raw, "linux-perf", running_id
        except (OSError, subprocess.SubprocessError):
            pass
    raw, threads = proc_stacks(pid, seconds)
    return (raw, threads), "linux-proc-stacks (perf unavailable or denied; kernel stacks only)", running_id


def readable_report(report, self_view=False):
    lines = [f"core pid={report['pid']} ({report['pid_source']}); {report['sampler']}",
             f"Symbol source: {report['symbol_identity']['status']} — {json.dumps(report['symbol_identity'])}"]
    if report["inconsistent_threads"]:
        lines.append("WARNING: inconsistent sample trees excluded from totals: " + ", ".join(report["inconsistent_threads"]))
    lines.append("Top threads (running / waiting samples; stack-based classification):")
    for row in report["threads"]:
        lines.append(f"  {row['id']:>8} {row['running_samples']:>7} / {row['waiting_samples']:<7} {row['name']}")
    if self_view:
        lines.append("Deepest prefrontal frames (self running samples; idle waits excluded):")
        for row in report["self_frames"]:
            lines.append(f"  {row['self_samples']:>7} {row['symbol']}")
        if not report["self_frames"]:
            lines.append("  No running stacks with resolved prefrontal-owned frames.")
    else:
        lines.append("Top symbols (inclusive running samples):")
        for row in report["top_symbols"]:
            lines.append(f"  {row['inclusive_samples']:>7} {row['symbol']}")
        lines.append("Prefrontal modules (inclusive running samples, deduplicated per stack):")
        for row in report["module_rollup"]:
            lines.append(f"  {row['inclusive_samples']:>7} {row['module']}")
        if not report["module_rollup"]:
            lines.append("  No prefrontal module paths resolved (idle process or missing user-space symbols).")
    if "raw_sample" in report:
        lines.append("\n--- raw sampler text ---\n" + report["raw_sample"])
    return "\n".join(lines) + "\n"


def write_sibling_report(capture, text):
    path = capture.with_suffix(".report.txt")
    # Replace atomically with a private file, without following an existing
    # report symlink or leaving partial output beside the capture on failure.
    fd, temporary = tempfile.mkstemp(prefix=".profile-report-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as output:
            output.write(text)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description="Profile the running ck-prefrontal; Rust symbols are demangled.")
    parser.add_argument("--seconds", type=int, default=4)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--raw", action="store_true", help="include the original sampler text")
    parser.add_argument("--input", type=Path, help="report a recorded macOS sample instead of capturing")
    parser.add_argument("--self", dest="self_view", action="store_true",
                        help="rank deepest prefrontal frames by self samples; with --input write a sibling .report.txt")
    args = parser.parse_args(argv)
    if not 1 <= args.seconds <= 3600:
        parser.error("--seconds must be between 1 and 3600")
    system = platform.system()
    if args.input:
        raw = args.input.read_text()
        sampler, pid, origin = "recorded-macos-sample", None, "fixture"
        identity = {"status": "unverified", "reason": "offline report; no running image comparison"}
        threads = parse_sample(demangle(raw))
    else:
        if system not in ("Darwin", "Linux"):
            raise RuntimeError("profiling requires macOS sample or Linux perf/proc")
        pid, origin = find_core()
        image = image_path(pid, system)
        source = source_for(image)
        with tempfile.TemporaryDirectory(prefix="profile-core-") as directory:
            captured, sampler, running_id = capture(pid, args.seconds, system, Path(directory), image)
            identity = identity_report(running_id, source, system)
            if isinstance(captured, tuple):
                raw, threads = captured
            else:
                raw = captured
                text = symbolicate_sample(raw, image, source, identity) if system == "Darwin" else raw
                threads = parse_sample(demangle(text)) if system == "Darwin" else parse_perf(demangle(text))
    report = build_report(threads)
    report.update(pid=pid, pid_source=origin, sampler=sampler, symbol_identity=identity,
                  view="self" if args.self_view else "inclusive")
    if args.raw:
        report["raw_sample"] = raw
    text = readable_report(report, args.self_view)
    if args.input and args.self_view:
        report["report_path"] = str(write_sibling_report(args.input, text))
    if args.json:
        print(json.dumps(report, indent=2))
        return
    print(text, end="")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"profile-core: {error}", file=sys.stderr)
        sys.exit(1)
