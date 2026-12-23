#!/usr/bin/env python3
"""Run a test daemon only while its harness owns the stdin pipe.

The launcher must give this watcher a new process group and a piped stdin.
The daemon never inherits the pipe. EOF (including harness SIGKILL), a signal,
or daemon exit tears down descendants, including modules with their own groups.
"""
import os
import select
import signal
import subprocess
import sys


def descendants(root):
    try:
        rows = subprocess.check_output(["ps", "-axo", "pid=,ppid=,pgid="], text=True)
    except (OSError, subprocess.CalledProcessError):
        # Keep the daemon group discoverable when the sandbox blocks `ps`.
        try:
            return [(root, os.getpgid(root))]
        except ProcessLookupError:
            return []
    processes = [tuple(map(int, row.split())) for row in rows.splitlines()]
    owned = {root}
    while True:
        found = {pid for pid, parent, _ in processes if parent in owned}
        if found <= owned:
            break
        owned |= found
    return [(pid, group) for pid, _, group in processes if pid in owned]


def still_in_group(pid, group):
    try:
        return os.getpgid(pid) == group
    except ProcessLookupError:
        return False


def main():
    program = sys.argv[1]
    if os.path.basename(program).startswith("ck-"):
        raise SystemExit(f"test executable must be named ckdev-*: {program}")
    if os.getpgrp() != os.getpid():
        raise SystemExit("test daemon watcher requires its own process group")
    stopping = False

    def stop(_signal, _frame):
        nonlocal stopping
        stopping = True

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, stop)
    # A private group lets the watcher stop the daemon and its ordinary
    # children even when the sandbox prevents a process-table scan.
    prefix = "PREFRONTAL_TEST_DAEMON_ENV_"
    env = os.environ.copy()
    for key in tuple(env):
        if key.startswith(prefix):
            env[key[len(prefix):]] = env.pop(key)
    daemon = subprocess.Popen(sys.argv[1:], env=env, stdin=subprocess.DEVNULL, start_new_session=True)
    daemon_group = daemon.pid
    # Tests can observe the actual daemon, not mistake the watcher for it.
    if os.environ.get("PREFRONTAL_TEST_DAEMON_PID_FILE"):
        from pathlib import Path
        Path(os.environ["PREFRONTAL_TEST_DAEMON_PID_FILE"]).write_text(str(daemon.pid))
    # Retain descendants while the daemon is alive: a crashing daemon can
    # reparent its separately grouped modules before the next scan.
    owned = {}
    try:
        while not stopping:
            owned.update(descendants(daemon.pid))
            if daemon.poll() is not None:
                break
            ready, _, _ = select.select([sys.stdin.buffer], [], [], 0.1)
            if ready and not os.read(0, 4096):
                break
    finally:
        # Stop the daemon first so no module can be respawned during teardown.
        daemon_running = daemon.poll() is None
        if daemon_running:
            try:
                os.kill(daemon.pid, signal.SIGSTOP)
            except ProcessLookupError:
                daemon_running = False
        current = dict(descendants(daemon.pid))
        # Recheck group membership before signaling remembered PIDs; the
        # process table may be unavailable and the kernel can reuse a PID.
        current.update({pid: group for pid, group in owned.items() if still_in_group(pid, group)})
        groups = set(current.values())
        if daemon_running:
            current[daemon.pid] = daemon_group
            groups.add(daemon_group)
        for group in groups - {os.getpgrp()}:
            try:
                os.killpg(group, signal.SIGKILL)
            except ProcessLookupError:
                pass
        for pid in current:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        daemon.wait()
    return daemon.returncode if daemon.returncode >= 0 else 128 - daemon.returncode


if __name__ == "__main__":
    sys.exit(main())
