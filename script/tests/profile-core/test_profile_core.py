"""Fixture and sampler-contract checks: python3 script/tests/profile-core/test_profile_core.py."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(SCRIPT))
import profile_core as profile

FIXTURE = Path(__file__).parent / "fixtures/core.sample.txt"


class ProfileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.raw = FIXTURE.read_text()
        cls.report = profile.build_report(profile.parse_sample(profile.demangle(cls.raw)))

    def test_synthetic_core_top_threads_symbols_and_modules(self):
        report = self.report
        self.assertEqual(report["thread_count"], 3)
        self.assertEqual(report["inconsistent_threads"], [])
        self.assertEqual([(t["id"], t["running_samples"], t["waiting_samples"]) for t in report["threads"]],
                         [("102", 8, 0), ("101", 7, 3), ("103", 0, 6)])
        self.assertEqual([s["inclusive_samples"] for s in report["top_symbols"]], [12, 12, 8, 7, 3])
        self.assertEqual([s["symbol"] for s in report["top_symbols"]], [
            "example_codec::compress",
            "prefrontal_example::store::write",
            "prefrontal_example::queue::poll",
            "prefrontal_example::main::run",
            "prefrontal_example::queue::dispatch",
        ])
        self.assertEqual([(r["module"], r["inclusive_samples"]) for r in report["module_rollup"]], [
            ("prefrontal_example::store::*", 12),
            ("prefrontal_example::queue::*", 8),
            ("prefrontal_example::main::*", 7),
        ])

    def test_json_raw_cli_preserves_original_fixture(self):
        output = subprocess.check_output([str(SCRIPT / "profile-core.sh"), "--input", str(FIXTURE),
                                          "--json", "--raw"], text=True)
        report = json.loads(output)
        self.assertEqual(report["raw_sample"], self.raw)
        self.assertEqual(report["symbol_identity"]["status"], "unverified")
        self.assertEqual(report["top_symbols"], self.report["top_symbols"])

    def test_synthetic_self_view_ranks_known_hot_frame_first(self):
        self.assertEqual(self.report["self_frames"][0], {
            "symbol": "prefrontal_example::store::write",
            "self_samples": 12,
        })
        self.assertFalse(any("psynch_cvwait" in row["symbol"] or "workq_kernreturn" in row["symbol"]
                             for row in self.report["self_frames"]))

    def test_self_view_excludes_idle_waits_and_generic_runtime_owners(self):
        waits = ["semaphore_timedwait_trap", "__psynch_cvwait", "kevent",
                 "__semwait_signal", "__workq_kernreturn", "mach_msg2_trap",
                 "read", "wait4", "nanosleep", "__ulock_wait"]
        raw = "Call graph:\n    1007 Thread_1: mixed\n"
        raw += "    + 1000 prefrontal_core_module::idle::park\n"
        for wait in waits:
            raw += f"    +   100 {wait}\n"
        raw += """    + 6 prefrontal_core_module::outer::call
    +   6 <prefrontal_core_module::worktree::Scanner>::scan
    +     6 sha2::compress
    + 1 tokio::spawn::<prefrontal_core_module::runtime_future::Future>
    +   1 allocator::allocate
Binary Images:
"""
        report = profile.build_report(profile.parse_sample(raw))
        self.assertEqual(report["self_frames"], [{
            "symbol": "<prefrontal_core_module::worktree::Scanner>::scan", "self_samples": 6}])
        self.assertEqual(report["threads"][0]["waiting_samples"], 1000)
        self.assertEqual(report["threads"][0]["running_samples"], 7)
        self.assertFalse(any("idle" in row["module"] for row in report["module_rollup"]))
        self.assertFalse(any(row["symbol"] in waits for row in report["top_symbols"]))

    def test_input_self_cli_writes_private_readable_sibling_without_changing_capture(self):
        with tempfile.TemporaryDirectory(prefix="profile-core-test-") as directory:
            capture = Path(directory) / "cpu-00000000000000000001-42.txt"
            capture.write_text(self.raw)
            output = subprocess.check_output([str(SCRIPT / "profile-core.sh"), "--input", str(capture),
                                              "--self", "--json"], text=True)
            report = json.loads(output)
            self.assertEqual(report["view"], "self")
            self.assertEqual(report["self_frames"][0]["self_samples"], 12)
            sibling = capture.with_suffix(".report.txt")
            self.assertEqual(report["report_path"], str(sibling))
            text = sibling.read_text()
            self.assertIn("Deepest prefrontal frames (self running samples; idle waits excluded)", text)
            self.assertIn("12 prefrontal_example::store::write", text)
            self.assertNotIn("Top symbols (inclusive", text)
            self.assertEqual(sibling.stat().st_mode & 0o777, 0o600)
            self.assertEqual(capture.read_text(), self.raw)
            output = subprocess.check_output([str(SCRIPT / "profile-core.sh"), "--input", str(capture),
                                              "--self"], text=True)
            self.assertEqual(output, sibling.read_text())

    def test_parent_residuals_and_recursive_inclusive_counts(self):
        raw = """Call graph:
    10 Thread_1: worktree
    + 10 prefrontal_core_module::worktree::scan (in ck-prefrontal)
    +   3 prefrontal_core_module::worktree::scan (in ck-prefrontal)
    +     3 sha2::compress (in ck-prefrontal)
    +   5 __psynch_cvwait (in libsystem_kernel.dylib)
Binary Images:
"""
        report = profile.build_report(profile.parse_sample(raw))
        self.assertEqual(report["threads"][0]["running_samples"], 5)
        self.assertEqual(report["threads"][0]["waiting_samples"], 5)
        self.assertEqual(report["top_symbols"], [
            {"symbol": "prefrontal_core_module::worktree::scan", "inclusive_samples": 5},
            {"symbol": "sha2::compress", "inclusive_samples": 3}])
        self.assertEqual(report["module_rollup"], [{"module": "prefrontal_core_module::worktree::*", "inclusive_samples": 5}])
        self.assertEqual(report["self_frames"], [{"symbol": "prefrontal_core_module::worktree::scan", "self_samples": 5}])

    def test_current_and_legacy_binary_frames_count_as_prefrontal(self):
        for crate in ("ck_prefrontal", "ck_prefrontal_core"):
            with self.subTest(crate=crate):
                raw = f"""Call graph:
    1 Thread_1: main
    + 1 {crate}::entrypoint::main (in ck-prefrontal)
    +   1 sha2::compress (in ck-prefrontal)
Binary Images:
"""
                report = profile.build_report(profile.parse_sample(raw))
                self.assertEqual(report["module_rollup"], [
                    {"module": f"{crate}::entrypoint::*", "inclusive_samples": 1}])
                self.assertEqual(report["self_frames"], [
                    {"symbol": f"{crate}::entrypoint::main", "self_samples": 1}])

    def test_inconsistent_sample_tree_cannot_pollute_inclusive_totals(self):
        raw = "Call graph:\n    2 Thread_1: bad\n    + 3 prefrontal_core_module::worktree::scan\nBinary Images:\n"
        report = profile.build_report(profile.parse_sample(raw))
        self.assertEqual(report["inconsistent_threads"], ["1"])
        self.assertEqual(report["top_symbols"], [])
        self.assertEqual(report["self_frames"], [])

    def test_linux_perf_leaf_first_and_proc_wait_states(self):
        raw = """core 42/43 123.000001: cycles:
        1234 sha2::compress (ck-prefrontal)
        1000 prefrontal_core_module::worktree::scan (ck-prefrontal)

core 42/43 123.000002: cycles:
        1234 futex (libc.so)
        1000 prefrontal_core_module::worktree::scan (ck-prefrontal)

"""
        report = profile.build_report(profile.parse_perf(raw))
        self.assertEqual(report["threads"][0]["running_samples"], 1)
        self.assertEqual(report["threads"][0]["waiting_samples"], 1)
        self.assertEqual(report["module_rollup"][0]["inclusive_samples"], 1)
        self.assertTrue(profile.WAIT.search("[waiting: State S]"))
        self.assertFalse(profile.WAIT.search("[running: State R]"))

    def test_rust_legacy_and_v0_demangling(self):
        text = "_ZN22prefrontal_core_module8worktree4scan17h0123456789abcdefE _RNvCs7qIBXlq9YBB_18ck_prefrontal_core4main"
        self.assertEqual(profile.demangle(text), "prefrontal_core_module::worktree::scan ck_prefrontal_core::main")

    def test_symbol_source_mismatch_and_missing_identity_are_explicit(self):
        with patch.object(profile, "binary_id", return_value="bbbb"):
            self.assertEqual(profile.identity_report("aaaa", Path("core.debug"), "Linux")["status"], "mismatch")
            self.assertEqual(profile.identity_report(None, Path("core.debug"), "Linux")["status"], "unverified")
        with patch.object(profile, "run") as command:
            raw = "??? (in ck-prefrontal) [0x1234]"
            result = profile.symbolicate_sample(raw, Path("ck-prefrontal"), Path("wrong.dSYM"), {"status": "mismatch"})
            self.assertEqual(result, raw)
            command.assert_not_called()

    def test_pid_discovery_prefers_supervisor_and_rejects_ambiguity(self):
        with patch.object(profile, "run", return_value='{"module":{"pid":42}}'):
            self.assertEqual(profile.find_core(), (42, "supervisor"))
        with patch.object(profile, "run", side_effect=['{"module":{"live":true}}',
                                                      "42 /bin/ck-prefrontal\n43 /bin/ck-prefrontal\n"]):
            with self.assertRaisesRegex(RuntimeError, "found 2"):
                profile.find_core()


if __name__ == "__main__":
    unittest.main(verbosity=2)
