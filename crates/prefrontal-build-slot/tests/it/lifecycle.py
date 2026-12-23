"""Real process/lock tests, including descendants that keep compiler stdio open."""
import fcntl
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_budget import BuildBudgetTests


class LifecycleTests(BuildBudgetTests):
    def tearDown(self):
        # SIGKILL on the launcher leaves its compiler running because a killed
        # launcher cannot forward signals or reap children. Reap matching fake
        # compilers during teardown so they do not outlive this test.
        processes = subprocess.check_output(["ps", "-axo", "pid=,command="], text=True)
        prefix = f"{self.compiler} --emit=link {self.root}/"
        for line in processes.splitlines():
            pid, command = line.strip().split(None, 1)
            if command.startswith(prefix):
                try:
                    os.kill(int(pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
        super().tearDown()

    def test_background_descendant_cannot_pin_slot(self):
        (self.root / "limit").write_text("1")
        pidfile = self.root / "background.pid"
        child = subprocess.Popen(
            [str(self.wrapper), "/bin/sh", "-c",
             'sleep 60 & echo $! > "$1"; exit 0', "--emit=link", str(pidfile)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        self.children.append(child)
        try:
            # wait(), not communicate(): the background process deliberately
            # keeps both pipes open, just like a detached cache server can.
            self.assertEqual(child.wait(timeout=10), 0)
            background = int(pidfile.read_text())
            os.kill(background, 0)
            with open(self.root / "0.lock", "a+") as slot:
                try:
                    fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    self.fail("slot stayed pinned by background descendant after compiler exit")
            os.kill(background, 0)
        finally:
            if pidfile.exists():
                try:
                    os.kill(int(pidfile.read_text()), signal.SIGKILL)
                except ProcessLookupError:
                    pass
            if child.stdout is not None:
                child.stdout.close()
            if child.stderr is not None:
                child.stderr.close()

    def test_cache_path_trims_surrounding_whitespace(self):
        program = self.root / "cache"
        called = self.root / "cache.called"
        program.write_text(f'#!/bin/sh\necho called > "{called}"\nexec "$@"\n')
        program.chmod(0o700)
        cache = self.wrapper.with_suffix(".cache")
        cache.write_text(f" \t{program}\r\n ")
        result = subprocess.run(
            [str(self.wrapper), str(self.compiler), "-vV"],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(called.read_text().strip(), "called")
        self.assertEqual(result.stdout.strip(), "probe completed")
        # Whitespace alone is still an empty configuration, not a wrapper name.
        cache.write_text(" \t\r\n ")
        called.unlink()
        result = subprocess.run(
            [str(self.wrapper), str(self.compiler), "-vV"],
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "probe completed")
        self.assertFalse(called.exists())

    def test_signal_reaches_child_and_launcher_reaps_it(self):
        pidfile = self.root / "child.pid"
        reached = self.root / "signal.reached"
        child = subprocess.Popen([
            str(self.wrapper), "/bin/sh", "-c",
            'trap \'echo reached > "$2"; exit 42\' TERM; '
            'echo $$ > "$1"; while :; do sleep .05; done',
            "--emit=link", str(pidfile), str(reached),
        ])
        self.children.append(child)
        self.await_file("child.pid")
        compiler_pid = int(pidfile.read_text())
        try:
            child.terminate()
            self.assertEqual(child.wait(timeout=10), 42)
            self.assertEqual(reached.read_text().strip(), "reached")
            with self.assertRaises(ProcessLookupError):
                os.kill(compiler_pid, 0)
        finally:
            try:
                os.kill(compiler_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def test_ignored_signal_cannot_leave_child_running(self):
        pidfile = self.root / "child.pid"
        child = subprocess.Popen([
            str(self.wrapper), "/bin/sh", "-c",
            'trap "" TERM; echo $$ > "$1"; exec sleep 60',
            "--emit=link", str(pidfile),
        ])
        self.children.append(child)
        self.await_file("child.pid")
        compiler_pid = int(pidfile.read_text())
        try:
            child.terminate()
            self.assertEqual(child.wait(timeout=15), -signal.SIGKILL)
            with self.assertRaises(ProcessLookupError):
                os.kill(compiler_pid, 0)
        finally:
            try:
                os.kill(compiler_pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def test_read_only_pool_takes_and_releases_a_slot(self):
        # A sandboxed worker shell may read the pool but never write to it. Core creates
        # the lock files; the launcher must take and release a slot through read-only
        # descriptors and leave the pool untouched.
        (self.root / "limit").write_text("1")
        for name in ["0.lock", "queue.lock"]:
            (self.root / name).touch(mode=0o600)
        out = Path(self.tmp.name + "-out")
        out.mkdir()
        self.addCleanup(shutil.rmtree, out)
        entries = sorted(self.root.iterdir())
        modes = {path: path.stat().st_mode & 0o777 for path in [self.root, *entries]}
        for path, mode in modes.items():
            path.chmod(mode & 0o500)
        try:
            self.check_read_only_pool(out, entries)
        finally:
            for path, mode in modes.items():
                path.chmod(mode)
            # A launcher stopped by a failed assertion leaves its fake compiler looping;
            # tearDown only reaps compilers whose output lies in the pool directory.
            self.reap_compilers(out)

    def check_read_only_pool(self, out, entries):
        try:
            (self.root / "probe").touch()
            self.skipTest("file modes do not restrict this user")
        except PermissionError:
            pass

        def compile(name):
            child = subprocess.Popen([str(self.wrapper), str(self.compiler), "--emit=link",
                                      str(out / name)], stderr=subprocess.PIPE)
            self.children.append(child)
            return child

        def await_output(name, child):
            deadline = time.monotonic() + 5
            while not (out / name).exists():
                if child.poll() is not None:
                    self.fail(f"{name} exited {child.returncode}: {child.stderr.read()!r}")
                if time.monotonic() > deadline:
                    self.fail("compiler did not acquire a slot: " + name)
                time.sleep(.01)

        def slot_is_free():
            with open(self.root / "0.lock", "rb") as slot:
                try:
                    fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return True
                except BlockingIOError:
                    return False

        first = compile("first")
        await_output("first", first)
        self.assertFalse(slot_is_free(), "the running compile did not hold the slot")
        second = compile("second")
        time.sleep(.25)
        self.assertFalse((out / "second").exists(), "second compile bypassed the one-slot limit")
        # SIGTERM, not SIGKILL: the launcher forwards it to the compiler and reaps it,
        # so no fake compiler outlives the test.
        first.terminate()
        first.wait(timeout=10)
        await_output("second", second)
        second.terminate()
        second.wait(timeout=10)
        for child in (first, second):
            child.stderr.close()
        self.assertTrue(slot_is_free(), "the slot stayed held after the compiles ended")
        self.assertEqual(sorted(self.root.iterdir()), entries, "the launcher wrote into the pool")

    def reap_compilers(self, out):
        processes = subprocess.check_output(["ps", "-axo", "pid=,command="], text=True)
        prefix = f"{self.compiler} --emit=link {out}/"
        for line in processes.splitlines():
            pid, command = line.strip().split(None, 1)
            if command.startswith(prefix):
                try:
                    os.kill(int(pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass

    def test_waiter_reads_cache_after_acquiring_slot(self):
        (self.root / "limit").write_text("1")
        chosen = self.root / "chosen"
        for name in ["old", "new"]:
            program = self.root / name
            program.write_text(f'#!/bin/sh\necho {name} > "{chosen}"\nexec "$@"\n')
            program.chmod(0o700)
        cache = self.wrapper.with_suffix(".cache")
        cache.write_text(str(self.root / "old"))
        with open(self.root / "0.lock", "a+") as slot:
            fcntl.flock(slot, fcntl.LOCK_EX)
            with open(self.root / "waiter.stderr", "wb") as stderr:
                child = subprocess.Popen(
                    [str(self.wrapper), "/bin/sh", "-c", "exit 0", "--emit=link"],
                    stderr=stderr,
                    env=dict(os.environ, PREFRONTAL_BUILD_SLOT_NOTICE_AFTER_MS="20",
                             PREFRONTAL_BUILD_SLOT_NOTICE_EVERY_MS="60000"),
                )
            self.children.append(child)
            # A notice proves the launcher reached the occupied pool before
            # changing configuration, rather than relying on scheduling sleeps.
            self.await_stderr_lines("waiter", 1)
            cache.write_text(str(self.root / "new"))
            fcntl.flock(slot, fcntl.LOCK_UN)
        self.assertEqual(child.wait(timeout=10), 0)
        self.assertEqual(chosen.read_text().strip(), "new")


if __name__ == "__main__":
    if sys.argv[1:] == ["original"]:
        names = unittest.defaultTestLoader.getTestCaseNames(BuildBudgetTests)
        suite = unittest.TestSuite(LifecycleTests(name) for name in names)
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        sys.exit(not result.wasSuccessful())
    unittest.main(verbosity=2)
